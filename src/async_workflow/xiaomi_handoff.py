"""Return verified cloud downloads from the Mac to the original Windows inputs."""
from __future__ import annotations

import argparse
import hashlib
import json
import ntpath
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.request import ProxyHandler, build_opener


_SSH_OPTIONS = (
    'BatchMode=yes', 'StrictHostKeyChecking=yes', 'ForwardAgent=no',
    'ConnectTimeout=10', 'ServerAliveInterval=10', 'ServerAliveCountMax=2',
    'ControlMaster=no', 'ControlPath=none',
)


def ssh_options():
    return [arg for option in _SSH_OPTIONS for arg in ('-o', option)]


def json_file(path):
    return json.loads(path.read_text(encoding='utf-8'))


def save_json(path, value):
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                     suffix='.tmp', delete=False) as f:
        temp = Path(f.name)
        try:
            json.dump(value, f, ensure_ascii=False, separators=(',', ':'))
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            f.close()
            temp.unlink()
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def completed_rows(config, detail_id=None):
    database = Path(config['database'])
    # WAL read access may create shared-memory files, but this connection is query-only.
    with sqlite3.connect(database.as_uri() + '?mode=rw', uri=True, timeout=5) as c:
        c.row_factory = sqlite3.Row
        c.execute('PRAGMA query_only=1')
        sql = '''
            SELECT d.id, h.crontab_id AS job, d.asset_id, d.file_path, a.sha1, a.size
            FROM crontab_history_detail d
            JOIN crontab_history h ON h.id=d.crontab_history_id
            JOIN asset a ON a.id=d.asset_id
            WHERE d.id>? AND h.fetched_all_assets=1
                AND d.download_completed=1 AND d.sha1_verified=1
                AND d.exif_filled=1 AND d.fs_time_updated=1
        '''
        args = [config['baseline_detail_id']]
        if detail_id is not None:
            sql += ' AND d.id=?'
            args.append(detail_id)
        return [dict(row) for row in c.execute(sql + ' ORDER BY d.id', args)
                if str(row['job']) in config['roots']]


def source_receipt(config, row):
    root = Path(config['roots'][str(row['job'])]).resolve(strict=True)
    path = Path(row['file_path'])
    if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_file():
        raise ValueError('Completed download path does not identify a regular file')
    relative = path.relative_to(root).as_posix()
    stat = path.stat()
    if stat.st_size != row['size'] or not re.fullmatch(r'[a-fA-F0-9]{40}', row['sha1'] or ''):
        raise ValueError('Completed file differs from its cloud asset metadata')
    return {**{key: row[key] for key in ('id', 'job', 'asset_id', 'size')},
            'sha1': row['sha1'].lower(), 'relative': relative, 'mtime_ns': stat.st_mtime_ns}


def manifest(config, acknowledged=()):
    delivered = set(acknowledged)
    return [source_receipt(config, row) for row in completed_rows(config)
            if receipt_key({**row, 'sha1': (row['sha1'] or '').lower()}) not in delivered]


def stream_file(config, detail_id, output):
    rows = completed_rows(config, detail_id)
    if len(rows) != 1:
        raise ValueError('Requested download lacks a verified completion receipt')
    row = rows[0]
    source_receipt(config, row)
    with Path(row['file_path']).open('rb') as f:
        shutil.copyfileobj(f, output)


def destination(config, receipt):
    value = receipt['relative']
    relative = PurePosixPath(value)
    if relative.is_absolute() or relative.as_posix() != value or not relative.parts:
        raise ValueError('Invalid relative download path')
    for part in relative.parts:
        reserved = ntpath.isreserved(part) if hasattr(ntpath, 'isreserved') else PureWindowsPath(part).is_reserved()
        if (part in ('.', '..') or part.endswith((' ', '.')) or
                re.search(r'[\\:*?"<>|\x00-\x1f]', part) or reserved):
            raise ValueError('Cloud file name is unavailable in the Windows input directory')
    root = Path(config['roots'][str(receipt['job'])]).resolve(strict=True)
    file = root.joinpath(*relative.parts)
    if file.resolve() != file:
        raise ValueError('Download path resolves to another location')
    return file


def verify_file(path, receipt):
    if path.stat().st_size != receipt['size']:
        raise ValueError('Download size differs from verified cloud metadata')
    with path.open('rb') as f:
        digest = hashlib.file_digest(f, 'sha1').hexdigest()
    if digest != receipt['sha1']:
        raise ValueError('Download SHA-1 differs from verified cloud metadata')


def receipt_key(receipt):
    return f"{receipt['job']}/{receipt['asset_id']}/{receipt['sha1']}"


def complete_pending(state_path, state, config):
    receipt = state['pending']
    if receipt is None:
        return
    target = destination(config, receipt)
    part = state_path.with_name('received.part')
    if part.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        verify_file(part, receipt)
        try:
            # Windows rename is atomic and fails if a file with the same name already exists.
            if target.exists():
                raise FileExistsError(target)
            os.rename(part, target)
        except FileExistsError:
            verify_file(target, receipt)
            part.unlink()
    # A journaled part only disappears through publication or matching an existing input.
    # The original consumer may already have moved the published path.
    state['delivered'][receipt_key(receipt)] = receipt['id']
    state['pending'] = None
    save_json(state_path, state)


def pull(config, state_path, get_manifest, get_file):
    state = (json_file(state_path) if state_path.exists() else
             {'pending': None, 'delivered': {}})
    part = state_path.with_name('received.part')
    complete_pending(state_path, state, config)
    result = {'delivered_this_cycle': 0, 'already_delivered': len(state['delivered'])}
    for receipt in get_manifest(state['delivered']):
        if receipt_key(receipt) in state['delivered']:
            continue
        target = destination(config, receipt)
        if target.drive.casefold() != part.drive.casefold():
            raise ValueError('Staging directory must be on the same volume as the original input')
        # A leftover part with no pending journal was never made visible to a consumer.
        part.unlink(missing_ok=True)
        with part.open('xb') as f:
            get_file(receipt['id'], f)
            f.flush()
            os.fsync(f.fileno())
        verify_file(part, receipt)
        os.utime(part, ns=(time.time_ns(), receipt['mtime_ns']))
        state['pending'] = receipt
        save_json(state_path, state)
        complete_pending(state_path, state, config)
        result['delivered_this_cycle'] += 1
    return result


def windows_owner(runtime):
    owner_file = runtime / 'xiaomi-owner.json'
    frozen = runtime / 'xiaomi' / 'cutover-frozen'
    owner = json_file(owner_file) if owner_file.is_file() else {'owner': 'windows'}
    if owner == {'owner': 'windows'} and not frozen.exists():
        return None
    if owner == {'owner': 'frozen'}:
        raise RuntimeError('Xiaomi ownership transfer is in progress')
    if (not frozen.is_file() or owner.get('owner') != 'mac' or
            not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', owner.get('ssh_host', ''))):
        raise ValueError('Invalid Xiaomi ownership configuration')
    for key in ('remote_python', 'remote_worker', 'remote_config'):
        if not PurePosixPath(owner[key]).is_absolute():
            raise ValueError('Mac download handoff requires absolute entry paths')
    return owner


def pull_remote(owner, runtime, ssh):
    def command(*args):
        entries = [owner['remote_python'], '-B', owner['remote_worker'],
                   '--config', owner['remote_config'], *args]
        return [str(ssh), '-T', *ssh_options(), '-o', 'ClearAllForwardings=yes',
                owner['ssh_host'], shlex.join(entries)]

    def get_manifest(delivered):
        output = subprocess.check_output(command('manifest'), input=json.dumps(list(delivered)).encode(),
                                         stderr=subprocess.PIPE, timeout=35)
        return json.loads(output)

    def get_file(detail_id, stream):
        subprocess.run(command('file', str(detail_id)), stdout=stream, stderr=subprocess.PIPE,
                       stdin=subprocess.DEVNULL, timeout=900, check=True)

    return pull(owner, runtime / 'xiaomi' / 'received.json', get_manifest, get_file)


def run_mac_owner(owner, runtime, output, port=43140):
    ssh = Path(os.environ['SystemRoot']) / 'System32' / 'OpenSSH' / 'ssh.exe'
    tunnel = [str(ssh), '-N', '-T', *ssh_options(), '-o', 'ExitOnForwardFailure=yes',
              '-L', f'127.0.0.1:{port}:127.0.0.1:{port}', owner['ssh_host']]
    status_file = runtime / 'xiaomi' / 'handoff-status.json'
    opener = build_opener(ProxyHandler({}))
    while True:
        with subprocess.Popen(tunnel, stdin=subprocess.DEVNULL, stdout=output,
                              stderr=subprocess.STDOUT) as process:
            try:
                while process.poll() is None:
                    try:
                        with opener.open(f'http://127.0.0.1:{port}/api/system-config', timeout=5) as r:
                            if json.load(r).get('init') is not True:
                                raise ValueError('The Mac download service has not initialized')
                        result = pull_remote(owner, runtime, ssh)
                        status = {'status': 'complete', **result}
                    except (OSError, ValueError, subprocess.SubprocessError) as exc:
                        status = {'status': 'retrying', 'error': type(exc).__name__}
                    save_json(status_file, {'checked_at': time.time(), **status})
                    try:
                        process.wait(timeout=40)
                    except subprocess.TimeoutExpired:
                        pass
            finally:
                if process.poll() is None:
                    process.terminate()
        time.sleep(2)


def serve_mac(config, binary, port):
    database = Path(config['database']).resolve(strict=True)
    owner = database.with_name('owner')
    if owner.read_text(encoding='utf-8').strip() != 'mac':
        raise ValueError('Mac does not own the cloud download service')
    with sqlite3.connect(database.as_uri() + '?mode=rw', uri=True, timeout=5) as c:
        c.execute('PRAGMA query_only=1')
        jobs = {str(job): json.loads(value) for job, value in
                c.execute('SELECT id,config FROM crontab WHERE enabled=1')}
    if not jobs or jobs.keys() != config['roots'].keys():
        raise ValueError('Enabled jobs must match the Mac handoff routes')
    for job, settings in jobs.items():
        root = Path(config['roots'][job]).resolve(strict=True)
        if not settings['targetPath'].startswith(root.as_posix() + '/'):
            raise ValueError('Enabled download job targets a path outside its handoff route')
    os.umask(0o077)
    os.chdir(database.parent)
    env = {**os.environ, 'SERVER_PORT': str(port), 'APP_DB_PATH': str(database)}
    os.execve(binary, [str(binary), '-server.host=127.0.0.1'], env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    tools = parser.add_subparsers(dest='operation', required=True)
    tools.add_parser('manifest')
    entry = tools.add_parser('file')
    entry.add_argument('detail_id', type=int)
    server = tools.add_parser('serve')
    server.add_argument('--binary', type=Path, required=True)
    server.add_argument('--port', type=int, default=43140)
    args = parser.parse_args()
    config = json_file(args.config)
    if args.operation == 'manifest':
        acknowledged = json.loads(sys.stdin.buffer.read() or b'[]')
        if not isinstance(acknowledged, list) or not all(isinstance(x, str) for x in acknowledged):
            raise ValueError('Invalid acknowledgement list')
        print(json.dumps(manifest(config, acknowledged), ensure_ascii=False), flush=True)
    elif args.operation == 'file':
        stream_file(config, args.detail_id, sys.stdout.buffer)
    else:
        serve_mac(config, args.binary, args.port)


if __name__ == '__main__':
    main()

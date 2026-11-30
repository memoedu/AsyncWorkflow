import hashlib
import sqlite3

import pytest

from async_workflow.xiaomi_handoff import (
    destination, json_file, manifest, pull, receipt_key, save_json, stream_file,
    windows_owner,
)


def receipt(data, **fields):
    return dict(id=13, job=2, asset_id=9, size=len(data), sha1=hashlib.sha1(data).hexdigest(),
                relative='屏幕录制.mp4', mtime_ns=1796000000000000000) | fields


def test_manifest_requires_all_application_receipts_and_frozen_baseline(tmp_path):
    cloud = tmp_path / 'cloud'
    cloud.mkdir()
    data = b'camera'
    item = receipt(data)
    downloaded = cloud / item['relative']
    downloaded.write_bytes(data)
    db = tmp_path / 'xiaomi.db'
    with sqlite3.connect(db) as c:
        c.executescript('''
            CREATE TABLE crontab_history(id,crontab_id,end_time,fetched_all_assets);
            CREATE TABLE crontab_history_detail(id,crontab_history_id,asset_id,file_path,
                download_completed,sha1_verified,exif_filled,fs_time_updated);
            CREATE TABLE asset(id,sha1,size);
            INSERT INTO crontab_history VALUES (1,2,10,1),(2,2,NULL,1),(3,2,20,0);
        ''')
        c.execute('INSERT INTO asset VALUES (9,?,?)', (item['sha1'], item['size']))
        c.executemany('INSERT INTO crontab_history_detail VALUES (?,?,9,?,1,?,1,1)',
                      [(10, 1, 'D:/previous/history.mp4', 1), (11, 2, str(downloaded), 1),
                       (12, 1, str(downloaded), 0), (13, 1, str(downloaded), 1),
                       (14, 3, str(downloaded), 1)])
    cfg = {'database': str(db), 'roots': {'2': str(cloud)}, 'baseline_detail_id': 10}
    accepted = item | {'mtime_ns': downloaded.stat().st_mtime_ns}
    # A verified file is ready even if the downloader stops before closing the whole run.
    assert manifest(cfg) == [accepted | {'id': 11}, accepted]
    sample = tmp_path / 'sample'
    with sample.open('wb') as output:
        stream_file(cfg, 13, output)
        with pytest.raises(ValueError, match='lacks a verified'):
            stream_file(cfg, 12, output)
    assert sample.read_bytes() == data
    downloaded.unlink()
    assert manifest(cfg, [receipt_key(item)]) == []


def test_file_is_published_once_to_original_input_and_keeps_mtime(tmp_path):
    inbox = tmp_path / 'input'
    inbox.mkdir()
    state = tmp_path / 'state.json'
    data = b'camera stream'
    item = receipt(data)
    cfg = {'roots': {'2': str(inbox)}}
    def download(detail, f):
        assert detail == item['id']
        f.write(data)
    assert pull(cfg, state, lambda _: [item], download)['delivered_this_cycle'] == 1
    target = inbox / item['relative']
    assert target.read_bytes() == data
    assert abs(target.stat().st_mtime_ns - item['mtime_ns']) <= 100
    # A successfully processed source may have been moved away by the old workflow.
    target.unlink()
    assert pull(cfg, state, lambda _: [item], download)['delivered_this_cycle'] == 0
    assert not target.exists()


def test_interrupted_publication_recovers_without_resending(tmp_path):
    inbox = tmp_path / 'input'
    inbox.mkdir()
    path = tmp_path / 'state.json'
    item = receipt(b'original')
    cfg = {'roots': {'2': str(inbox)}}
    save_json(path, {'pending': item, 'delivered': {}})
    # Simulate interruption after moving the part into the input directory.
    assert pull(cfg, path, lambda _: [item], lambda *_: pytest.fail('already received'))[
        'delivered_this_cycle'] == 0
    assert json_file(path) == {'pending': None, 'delivered': {receipt_key(item): 13}}
    assert list(inbox.iterdir()) == []


def test_bad_bytes_and_existing_different_file_do_not_complete(tmp_path):
    inbox = tmp_path / 'input'
    inbox.mkdir()
    path = tmp_path / 'state.json'
    item = receipt(b'original')
    cfg = {'roots': {'2': str(inbox)}}
    with pytest.raises(ValueError, match='SHA-1'):
        pull(cfg, path, lambda _: [item], lambda _, target: target.write(b'changed!'))
    assert not path.exists()
    existing = inbox / item['relative']
    existing.write_bytes(b'changed!')
    with pytest.raises(ValueError, match='SHA-1'):
        pull(cfg, path, lambda _: [item], lambda _, target: target.write(b'original'))
    assert json_file(path)['pending'] == item
    assert existing.read_bytes() == b'changed!'
    assert path.with_name('received.part').read_bytes() == b'original'


def test_owner_requires_explicit_freeze_and_pinned_host(tmp_path):
    working = tmp_path / 'xiaomi'
    working.mkdir()
    assert windows_owner(tmp_path) is None
    owner = {'owner': 'mac', 'ssh_host': 'mac-mini', 'remote_python': '/usr/bin/python3',
             'remote_worker': '/path/xiaomi_handoff.py', 'remote_config': '/state/config.json'}
    save_json(tmp_path / 'xiaomi-owner.json', owner)
    with pytest.raises(ValueError, match='Invalid Xiaomi'):
        windows_owner(tmp_path)
    (working / 'cutover-frozen').touch()
    assert windows_owner(tmp_path) == owner
    with pytest.raises(ValueError, match='Cloud file name'):
        destination({'roots': {'2': str(working)}}, receipt(b'x', relative='../escape'))

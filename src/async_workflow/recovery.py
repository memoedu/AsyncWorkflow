"""Read native run/process evidence; scheduling remains entirely in Prefect."""
from __future__ import annotations

import os
import time
from pathlib import Path
from uuid import UUID
import psutil

from .core import Attention, atomic, now, read_json


def run_ids(data):
    values = [data.get(k) for k in ('analysis_run', 'workflow_feedback_run', 'latest_repair_run', 'meeting_run')]
    values.extend(data.get('segment_runs', {}).values())
    return list(dict.fromkeys(str(value) for value in values if value))


def worker_started(store):
    from prefect.runtime import flow_run
    if not flow_run.id:
        return
    with store.lock:
        workers = store.read().get('workers', {})
        workers[flow_run.id] = worker_identity()
        store.update(workers=workers)


def worker_identity():
    return {'pid': os.getpid(), 'created': psutil.Process().create_time(), 'started_at': now()}


def scan_worker_path(cfg, run_id):
    return cfg.root / 'command-inbox' / 'scan-workers' / (str(UUID(str(run_id))) + '.json')


def scan_worker_started(cfg):
    from prefect.runtime import flow_run
    if flow_run.id:
        path = scan_worker_path(cfg, flow_run.id)
        atomic(path, worker_identity())
        return path
    return None


def local_workers():
    """Never infer a dead worker from age alone or from an inaccessible process."""
    ids, complete = set(), True
    for process in psutil.process_iter(['name']):
        if 'python' not in (process.info['name'] or '').lower():
            continue
        try:
            command = process.cmdline()
            if any('prefect' in arg.lower() for arg in command):
                if value := process.environ().get('PREFECT__FLOW_RUN_ID'):
                    ids.add(value)
        except psutil.NoSuchProcess:
            continue
        except (psutil.AccessDenied, OSError):
            complete = False
    return ids, complete


def orphaned(run, data, snapshot):
    if not (run.state.is_running() or run.state.is_pending()):
        return False
    return stale_worker_absent(run, data, snapshot)


def stale_worker_absent(run, data, snapshot):
    stamp = getattr(run.state, 'timestamp', None)
    if not stamp or time.time() - stamp.timestamp() < 1800:
        return False
    ids, complete = snapshot
    if not complete or str(run.id) in ids:
        return False
    worker = data.get('workers', {}).get(str(run.id))
    if worker:
        try:
            if psutil.Process(worker['pid']).create_time() == worker['created']:
                return False
        except psutil.NoSuchProcess:
            pass
        except (psutil.AccessDenied, OSError):
            return False
    return True


def close_orphaned_command_scans(cfg, client, report):
    """Periodic scans have no recording manifest and are superseded by the next scan."""
    from filelock import FileLock, Timeout
    from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterDeploymentId, FlowRunFilterState, FlowRunFilterStateType
    from prefect.client.schemas.objects import StateType
    from prefect.client.schemas.sorting import FlowRunSort
    from prefect.exceptions import ObjectNotFound
    from prefect.states import Cancelled, Crashed

    if not (cfg.root / 'command-inbox.json').is_file():
        return
    try:
        deployment = client.read_deployment_by_name('scan-remnote-commands/local')
    except ObjectNotFound:
        return
    file, _, function = (deployment.entrypoint or '').replace('\\', '/').rpartition(':')
    if (function != 'scan_commands' or deployment.work_pool_name or deployment.pull_steps
            or (Path(deployment.path or '.') / file).resolve() != Path(__file__).with_name('command_inbox.py').resolve()):
        raise Attention('command_scan_local_deployment_not_verified')
    active = [StateType.PENDING, StateType.RUNNING, StateType.CANCELLING]
    runs = client.read_flow_runs(flow_run_filter=FlowRunFilter(
        deployment_id=FlowRunFilterDeploymentId(any_=[deployment.id]),
        state=FlowRunFilterState(type=FlowRunFilterStateType(any_=active))),
        sort=FlowRunSort.EXPECTED_START_TIME_ASC, limit=200)
    report['command_scans_checked'] = len(runs)
    for run in runs:
        if not run.state or not run.state.timestamp or time.time() - run.state.timestamp.timestamp() < 1800:
            continue
        try:
            # A live scanner must hold this same lock before reading or writing RemNote.
            with FileLock(str(cfg.root / 'locks' / 'command-inbox-scan.lock'), timeout=0):
                current = client.read_flow_run(run.id)
                if (current.deployment_id != deployment.id or not current.state
                        or current.state.type not in active or current.state.id != run.state.id
                        or current.state.timestamp != run.state.timestamp):
                    continue
                marker = read_json(scan_worker_path(cfg, run.id))
                data = {'workers': {str(run.id): marker}} if marker is not None else {}
                if not stale_worker_absent(current, data, local_workers()):
                    continue
                message = 'Orphaned local command scan: no surviving worker; next periodic scan reconciles current source and delivery receipts.'
                state = (Cancelled(message=message) if current.state.type == StateType.CANCELLING
                         or current.state.type == StateType.PENDING and current.run_count == 0
                         else Crashed(message=message))
                result = client.set_flow_run_state(current.id, state, force=False)
                if result.status.value != 'ACCEPT' or client.read_flow_run(current.id).state.type != state.type:
                    raise Attention('command_scan_terminal_state_not_verified')
                report['command_scans_closed'].append({'run_id': str(current.id),
                    'previous_state': current.state.type.value, 'state': state.type.value})
        except Timeout:
            continue
        except Exception as exc:
            report['errors'].append({'run_id': str(run.id), 'error': type(exc).__name__, 'scope': 'command_scan'})


def unresolved_completed(run, data):
    """Completed orchestration can still contain an unobserved external receipt."""
    if not run.state.is_completed():
        return False
    key = next((k for k,v in data.get('segment_runs', {}).items() if v == str(run.id)), None)
    if str(run.id) == data.get('workflow_feedback_run'):
        key = data.get('workflow_feedback', {}).get('key')
    from .command_archive import replacement
    if replacement(data, key):
        return False
    return bool(key and data.get('effects', {}).get(key, {}).get('status') in
                ('not_started', 'submitted', 'outcome_unknown', 'failed'))

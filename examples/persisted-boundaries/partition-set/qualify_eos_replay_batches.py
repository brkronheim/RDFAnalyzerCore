#!/usr/bin/env python3
"""Gate one four-shard, two-worker Boundary D XRootD comparison on Rubin."""

import argparse
from contextlib import contextmanager
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time

HERE = Path(__file__).resolve().parent
CORE = HERE.parents[2] / 'core/python'
HELPERS = HERE.parent / 'cern-eos'
sys.path[:0] = [str(CORE), str(HELPERS)]

from concurrency_process import Worker, end_workers, exact_timeout_signal, monitor
from concurrency_workload import ENDPOINT, HOST, XRD
from rdfproduction import joint_rows_replay_batches as replay
from run_bundle import content_digest, file_digest, write_json

BASE = Path('/data/users/bkronhei/rdf-boundary-product-qualification')
FIXTURE = BASE / 'replay-granularity'
AREA = FIXTURE / 'eos-batched'
RUN = AREA / 'run'
PLAN = AREA / 'plan.json'
LOCAL_PLAN = AREA / 'task-plan'
PRODUCTS = FIXTURE / 'samples/dy-split4'
INDEX = PRODUCTS / 'index'
EDIT = '2,1,1,*,3'
INDEX_ID = 'fcb2c7e083d3ce0e85825a22427a217a2b959e7371c56e9e8ca9f2dd9cdae627'
BYTES = 9422874
CLIENT = ['/usr/bin/xrdcp', '--nopbar', '--posc', '--retry', '0', '--cksum', 'adler32']
SCHEMA = 'rdf-vjet-eos-four-shard-batched-replay-v1'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text())


def pin(path):
    path = path.resolve(strict=True)
    return {'path': str(path), 'sha256': file_digest(path)}


def cores():
    found = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology')
        key = tuple((topology / n).read_text().strip() for n in ('physical_package_id', 'core_id'))
        found.setdefault(key, cpu)
    usable = list(found.values())
    require(len(usable) >= 2, 'Two physical cores are required')
    return usable[-2:]


def prepare():
    require(socket.getfqdn() == HOST and not AREA.exists(), 'Prepare a new dedicated area on Rubin')
    paths = {'runtime': BASE / 'facility/runtime.json',
             'projector': FIXTURE / 'native-final/projector',
             'reference': FIXTURE / 'samples/dy-fresh/joint.root',
             'comparator': BASE / 'closure/staging/python/compare_worker_products.py',
             'monitor': BASE / 'cern-eos/xrd_monitor-5.so',
             'events': PRODUCTS / 'serial-replay/partition-witnesses.jsonl',
             'harness': Path(__file__), 'guard': HELPERS / 'concurrency_process.py',
             'client_settings': HELPERS / 'concurrency_workload.py',
             'replay': CORE / 'rdfproduction/joint_rows_replay_batches.py',
             'dataset': CORE / 'rdfproduction/joint_rows_dataset.py'}
    pins = {k: pin(p) for k, p in paths.items()}
    scope, base, index = replay.dataset.open_dataset(INDEX, INDEX_ID, PRODUCTS)
    verified = list(replay.dataset.verified_members(scope, base, index, audit=False))
    members = [{'partition_id': r['partition'][0], 'range': r['partition'][3:5],
                'rows': r['rows'], 'product_id': r['product_id'], **pin(d / 'native/rows.root'),
                'bytes': (d / 'native/rows.root').stat().st_size} for r, d in verified]
    require(len(members) == 4 and sum(r['bytes'] for r in members) == BYTES and
            sum(r['rows'] for r in members) == 24727, 'Unexpected input membership')
    AREA.mkdir(mode=0o700)
    task_plan = replay.plan(INDEX, INDEX_ID, PRODUCTS, paths['projector'], EDIT, LOCAL_PLAN,
                            expected_projector=pins['projector']['sha256'], max_shards=2, target_bytes=6_000_000)
    require([r['shards'] for r in task_plan['batches']] == [2, 2], 'Expected two tasks of two shards')
    pins['tasks'] = pin(LOCAL_PLAN / 'plan.json')
    for member in replay.dataset.file_rows(paths['events']):
        event_path = paths['events'].parent / member['member']
        require(file_digest(event_path) == member['sha256'], 'Event witness bytes changed')
        pins[f"events_{member['partition_id']}"] = pin(event_path)
    plan = {'schema': SCHEMA, 'endpoint': ENDPOINT, 'host': HOST, 'run': str(RUN),
            'index_id': INDEX_ID, 'dataset_id': index['dataset_id'], 'replay_plan_id': task_plan['plan_id'],
            'members': members, 'pins': pins, 'cpus': cores(), 'edit': EDIT, 'rdf_slots': 1,
            'worker_limit': 2, 'phase_order': ['serial', 'two-tasks'],
            'expected_worker_cpu_s': 3.5, 'expected_end_to_end_wall_s': [20, 60],
            'cache_interpretation': 'Staging readbacks precede both phases. Serial precedes two tasks.',
            'placement_bytes_each_direction': BYTES, 'expected_projection_payload_bytes': 2 * BYTES,
            'accepted_measured_payload_bytes_max': 3 * BYTES, 'session_wall_limit_s': 240}
    key = content_digest(plan)
    write_json(PLAN, {'plan': plan, 'plan_id': key})
    print(f'plan_id={key}')


def paths(plan):
    return {k: Path(v['path']) for k, v in plan['pins'].items()}


def namespace(key):
    return '/eos/user/b/bkronhei/rdf-boundary-d-batched-' + replay.stamp(key)[:20]


def objects(plan, key):
    rows = []
    for member in plan['members']:
        name = f"{replay.stamp(member['partition_id'])}-{replay.stamp(member['sha256'])}.root"
        lfn = namespace(key) + '/' + name
        rows.append({**member, 'lfn': lfn, 'url': f'root://{ENDPOINT}/{lfn}'})
    return rows


def load(key):
    require(AREA.resolve() == AREA and not PLAN.is_symlink() and not RUN.is_symlink(), 'Unsafe run location')
    record = read(PLAN)
    plan = record['plan']
    require(content_digest(plan) == record['plan_id'] == replay.stamp(key) and
            (plan['schema'], plan['endpoint'], plan['host'], plan['run'], plan['index_id'], plan['edit']) ==
            (SCHEMA, ENDPOINT, HOST, str(RUN), INDEX_ID, EDIT), 'Wrong qualification plan or site')
    require(socket.getfqdn() == HOST, 'Run on the qualified Rubin host')
    return plan


def preflight(plan):
    require(plan['cpus'] == cores(), 'Pinned physical CPU placement is unavailable')
    require(shutil.disk_usage(AREA).free >= 100_000_000, 'Allow 100 MB in the dedicated local area')
    available = int(next(line.split()[1] for line in Path('/proc/meminfo').read_text().splitlines()
                         if line.startswith('MemAvailable:')))
    require(available >= 2 * 1024**2, 'Allow 2 GiB of available RAM for both workers and the oracle')
    for obj in (*plan['pins'].values(), *plan['members']):
        require(pin(Path(obj['path'])) == {k: obj[k] for k in ('path', 'sha256')}, 'Changed local input pin')
    replay.dataset.open_dataset(INDEX, INDEX_ID, PRODUCTS)
    local = replay._checked_document(LOCAL_PLAN / 'plan.json', 'plan_id', plan['replay_plan_id'], replay.PLAN_SCHEMA)
    require([item['shards'] for item in local['batches']] == [2, 2], 'Unexpected task plan shape')
    for group in local['batches']:
        bid = replay.stamp(group['batch_id'])
        replay._checked_document(LOCAL_PLAN / 'batches' / f'{bid}.json', 'batch_id', bid, replay.BATCH_SCHEMA)
    for binary in ('xrdfs', 'xrdcp', 'voms-proxy-info', 'taskset', 'timeout'):
        require(Path('/usr/bin', binary).is_file(), f'Missing {binary}')


def client_env(plan):
    env = read(paths(plan)['runtime'])
    proxy = subprocess.check_output(['/usr/bin/voms-proxy-info', '-path'], env=env, text=True, timeout=5).strip()
    require(int(subprocess.check_output(['/usr/bin/voms-proxy-info', '-timeleft'], env=env, timeout=5)) > 420,
            'An active CERN EOS proxy with at least seven minutes is required')
    return {**env, 'X509_USER_PROXY': proxy, 'XRD_REQUESTTIMEOUT': '15',
            'XRD_CONNECTIONWINDOW': '5', 'XRD_CONNECTIONRETRY': '1'}


def call(command, env):
    return subprocess.check_output(command, env=env, stderr=subprocess.STDOUT, text=True, timeout=30).strip()


def stat(path, env):
    text = call(['/usr/bin/xrdfs', ENDPOINT, 'stat', path], env)
    fields = dict((k.strip(), v.strip()) for k, v in (line.split(':', 1) for line in text.splitlines() if ':' in line))
    return {k: fields[k] for k in ('Id', 'Size', 'CTime', 'MTime')}


def remove_remote(verb, path, env):
    try:
        call(['/usr/bin/xrdfs', ENDPOINT, verb, path], env)
    except subprocess.CalledProcessError as error:
        if '[3011]' not in (error.output or ''):
            raise


@contextmanager
def lock():
    fd = os.open(AREA / '.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def data_oracle(plan, left, right):
    import ROOT

    spec = importlib.util.spec_from_file_location('physics_comparison', paths(plan)['comparator'])
    comparator = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(comparator)

    def signature(root):
        return (json.loads(str(root.Get('__vjet_joint_schema_v1').GetString())),
                *(comparator.histogram_signature(root.Get(f'vjet_joint_{k}')) for k in ('count', 'sumw')))

    with ROOT.TFile.Open(str(left)) as a, ROOT.TFile.Open(str(right)) as b:
        require(signature(a) == signature(b), 'Output differs from fresh physics')


def observe(plan, worker, members):
    lines = (worker / 'worker.log').read_text().splitlines()

    def tagged(prefix):
        return [line[len(prefix):] for line in lines if line.startswith(prefix)]

    opened = [line.split() for line in tagged('xrd_open ')]
    closed = [line.split() for line in tagged('xrd_close ')]
    remote = [m['lfn'] for m in members]
    require(['/' + x[0].lstrip('/') for x in opened] == remote and
            ['/' + x[0].lstrip('/') for x in closed] == remote and not tagged('xrd_error ') and
            all(int(line[2]) == m['bytes'] for line, m in zip(opened, members, strict=True)),
            'Native reads did not open and close the exact verified EOS objects')
    for i, row in enumerate(members):
        require(file_digest(worker / f'events.txt.{i}') == plan['pins'][f"events_{row['partition_id']}"]['sha256'],
                'Physical event witness differs from the local oracle')
    native = json.loads(tagged('projection_metrics=')[0])
    process = dict((key, float(value)) for key, value in
                   (field.split('=') for field in (worker / 'time.txt').read_text().split()))
    return {'native': native, 'process': process,
            'endpoints': [x[1] for x in opened], 'payload_bytes': sum(int(x[1]) + int(x[2]) for x in closed),
            'vector_reads': sum(int(x[4]) for x in closed), 'errors': 0, 'opens': len(opened)}


def launch(plan, key, approval):
    require(approval == f'RUN-CERN-EOS-BATCHED/{key}', 'Exact plan approval is required')
    preflight(plan)
    with lock() as lock_fd:
        require(not RUN.exists(), 'This one-shot budget has already been reserved')
        env = client_env(plan)
        RUN.mkdir(mode=0o700)
        state = {'plan_id': key, 'status': 'RUNNING', 'host': HOST, 'active': [], 'placed': [], 'phases': {}}
        state.update(cpus=plan['cpus'], root=env['ROOTSYS'], xrootd_client=XRD,
                     phase_order=plan['phase_order'], cache_interpretation=plan['cache_interpretation'])
        report = RUN / 'report.json'
        deadline = time.monotonic() + plan['session_wall_limit_s']

        def stopped():
            return (RUN / 'stop').exists() or (RUN / 'abort').exists() or time.monotonic() >= deadline

        def check():
            require(not stopped(), 'Stop requested or session budget expired')

        rows = objects(plan, key)
        task_plan = read(LOCAL_PLAN / 'plan.json')
        check_ids = [m['partition_id'] for m in rows]
        p = paths(plan)
        write_json(report, state)
        try:
            check()
            quota = call(['/usr/bin/xrdfs', ENDPOINT, 'spaceinfo', namespace(key).rsplit('/', 1)[0]], env)
            state['free_bytes_before_placement'] = int(next(line.split(':', 1)[1] for line in quota.splitlines()
                                                             if line.startswith('Free:')))
            require(state['free_bytes_before_placement'] >= 2 * BYTES, 'Insufficient EOS quota for scoped placement')
            started = time.monotonic()
            call(['/usr/bin/xrdfs', ENDPOINT, 'mkdir', namespace(key)], env)
            state['directory_created'] = True
            write_json(report, state)
            for row in rows:
                check()
                call([*CLIENT, row['path'], row['url']], env)
                state['placed'].append(row['lfn'])
                write_json(report, state)
                row['stat'] = stat(row['lfn'], env)
                require(int(row['stat']['Size']) == row['bytes'], 'EOS size differs')
                with tempfile.TemporaryDirectory(dir=RUN) as work:
                    local = Path(work) / 'readback.root'
                    call([*CLIENT, row['url'], local], env)
                    require(file_digest(local) == row['sha256'], 'EOS readback differs from immutable captured bytes')
            state.update(placement_wall_s=time.monotonic() - started, objects=rows)
            write_json(report, state)
            remote = {r['partition_id']: r for r in rows}

            def phase(name, jobs):
                check()
                workers, entries = [], []
                began = time.monotonic()
                try:
                    for cpu, (batch_id, members, work) in zip(plan['cpus'], jobs, strict=False):
                        check()
                        work.mkdir(parents=True)
                        (work / '.rootrc').write_text(f"NetXNG.ClientMonitor: {p['monitor']}\n")
                        table = work / 'inputs.tsv'
                        table.write_text(''.join(f"{r['partition_id']}\t{r['url']}\n" for r in members))
                        target = work / ('partial.root' if batch_id else 'joint.root')
                        command = ['/usr/bin/nice', '-n', '5', '/usr/bin/taskset', '-c', str(cpu),
                                   p['projector'], '--emit-partial' if batch_id else '--input-list', table,
                                   INDEX / 'labels.txt', INDEX / 'schema.json', '1', EDIT, target]
                        child = {**env, 'HOME': str(work), 'TMPDIR': str(work), 'XRD_CLIENTMONITOR': str(p['monitor']),
                                 'LD_LIBRARY_PATH': f"{XRD}/lib64:{env['LD_LIBRARY_PATH']}",
                                 'RDF_VJET_EVENT_WITNESS': str(work / 'events.txt')}
                        if batch_id:
                            child['RDF_VJET_REPLAY_BATCH'] = batch_id
                        else:
                            child.pop('RDF_VJET_REPLAY_BATCH', None)
                        worker = Worker(command, work, work, child, lock_fd, 45)
                        workers.append(worker)
                        state['active'].append({'stamp': worker.stamp, 'directory': str(work)})
                        write_json(report, state)
                    require(all(worker.poll() is None for worker in workers), 'Workers did not overlap as planned')
                    monitor(workers, deadline, lambda: (RUN / 'abort').exists())
                    wall = time.monotonic() - began
                    for _, members, work in jobs:
                        entries.append(observe(plan, work, members))
                    state['phases'][name] = dict(wall_s=wall, workers=entries)
                finally:
                    end_workers(workers)
                    state['active'] = []
                    write_json(report, state)

            for row in rows:
                require(stat(row['lfn'], env) == row['stat'], 'EOS object changed before replay')
            phase('serial', [(None, rows, RUN / 'serial')])
            data_oracle(plan, p['reference'], RUN / 'serial/joint.root')
            jobs = []
            for task in task_plan['batches']:
                bid = task['batch_id']
                spec = read(LOCAL_PLAN / 'batches' / f'{bid}.json')
                jobs.append((bid, [remote[m['partition_id']] for m in spec['members']], RUN / 'partials' / bid))
            require([row['partition_id'] for _, members, _ in jobs for row in members] == check_ids,
                    'Serial and batched scope differ')
            phase('two-tasks', jobs)
            for bid, _, work in jobs:
                spec = read(LOCAL_PLAN / 'batches' / f'{bid}.json')
                write_json(work / 'receipt.json', {'schema': replay.PARTIAL_SCHEMA, 'batch_id': bid,
                           'science_id': task_plan['science_id'], 'members_sha256': content_digest(spec['members']),
                           'output_sha256': file_digest(work / 'partial.root')})
            check()
            started = time.monotonic()
            cpu_started = time.process_time()
            children_started = resource.getrusage(resource.RUSAGE_CHILDREN)
            replay.reduce(LOCAL_PLAN, plan['replay_plan_id'], INDEX, p['projector'], RUN / 'partials', RUN / 'reduced')
            children_finished = resource.getrusage(resource.RUSAGE_CHILDREN)
            state['reduction_wall_s'] = time.monotonic() - started
            state['reduction_cpu_s'] = (time.process_time() - cpu_started +
                                        children_finished.ru_utime - children_started.ru_utime +
                                        children_finished.ru_stime - children_started.ru_stime)
            state['batched_worker_plus_reduction_wall_s'] = state['phases']['two-tasks']['wall_s'] + state['reduction_wall_s']
            data_oracle(plan, p['reference'], RUN / 'reduced/joint.root')
            for row in rows:
                require(stat(row['lfn'], env) == row['stat'], 'EOS object changed during replay')
            state['total_payload_bytes'] = sum(w['payload_bytes'] for phase in state['phases'].values()
                                               for w in phase['workers'])
            require(state['total_payload_bytes'] <= plan['accepted_measured_payload_bytes_max'],
                    'Observed payload exceeded the qualification threshold')
            state.update(status='CERN_EOS_BATCHED_REPLAY_VERIFIED', physics='EXACT',
                         serial_workers=1, replay_tasks=2, verified_physical_shards=4)
            print(state['status'])
        except BaseException as error:
            state.update(status='FAILED_OR_STOPPED', error=str(error))
            raise
        finally:
            write_json(report, state)


def status(key):
    receipt = RUN / 'report.json'
    require(receipt.is_file() and not receipt.is_symlink(), 'No dedicated run receipt')
    state = read(receipt)
    require(state['plan_id'] == key and state['host'] == HOST, 'Receipt belongs to another run')
    return state


def signal_run(key, action):
    state = status(key)
    require(state['status'] == 'RUNNING', 'The run has finished')
    (RUN / action).touch(mode=0o600, exist_ok=True)
    if action == 'abort':
        for child in state['active']:
            stamp = child['stamp']
            directory = Path(child['directory']).resolve()
            require(directory.is_relative_to(RUN), 'Unexpected worker directory in receipt')
            try:
                argv = set(Path(f"/proc/{stamp['pid']}/cmdline").read_bytes().split(b'\0'))
            except FileNotFoundError:
                continue
            if os.fsencode(directory / 'inputs.tsv') in argv and any(
                    os.fsencode(directory / name) in argv for name in ('partial.root', 'joint.root')):
                exact_timeout_signal(stamp, signal.SIGTERM)


def package(key):
    with lock():
        state = status(key)
        require(state['status'] != 'RUNNING' and not state['active'], 'Finish the run before packaging')
        archive = AREA / 'evidence.tar.gz'
        with tarfile.open(archive, 'x:gz') as tar:
            tar.add(PLAN, 'plan.json', recursive=False)
            for item in (LOCAL_PLAN / 'plan.json', LOCAL_PLAN / 'membership.jsonl',
                         *sorted((LOCAL_PLAN / 'batches').glob('*.json'))):
                require(item.is_file() and not item.is_symlink(), 'Unexpected task-plan file')
                tar.add(item, f'task-plan/{item.relative_to(LOCAL_PLAN)}', recursive=False)
            suffixes = {'report.json', 'worker.log', 'time.txt', 'receipt.json', 'replay.json', 'reduction.log'}
            for item in RUN.rglob('*'):
                if item.name in suffixes and item.is_file() and not item.is_symlink():
                    tar.add(item, str(item.relative_to(RUN)), recursive=False)
        print(f'{file_digest(archive)}  {archive}')


def cleanup(plan, key, approval, checksum):
    require(approval == f'CLEAN-CERN-EOS-BATCHED/{key}', 'Exact plan cleanup approval is required')
    with lock():
        state = status(key)
        archive = AREA / 'evidence.tar.gz'
        require(state['status'] != 'RUNNING' and not state['active'] and
                file_digest(archive) == replay.stamp(checksum), 'Require verified archived evidence')
        with tarfile.open(archive, 'r:gz') as tar:
            require(json.load(tar.extractfile('report.json')) == state, 'Archive does not contain this run')
        if state.get('directory_created'):
            env = client_env(plan)
            allowed = {m['lfn'] for m in objects(plan, key)}
            require(len(state['placed']) == len(set(state['placed'])) and set(state['placed']) <= allowed,
                    'Unexpected remote placement in receipt')
            # The transfer can complete before its receipt is flushed. Only the
            # exact four potential files are eligible in the claimed namespace.
            for lfn in sorted(allowed):
                remove_remote('rm', lfn, env)
            remove_remote('rmdir', namespace(key), env)
        allowed = [RUN / 'serial/joint.root', RUN / 'reduced/joint.root']
        allowed.extend(RUN / 'partials' / replay.stamp(group['batch_id']) / 'partial.root'
                       for group in read(LOCAL_PLAN / 'plan.json')['batches'])
        for file in allowed:
            require(file.resolve().is_relative_to(RUN), 'Unexpected local output path')
            file.unlink(missing_ok=True)
        print('CERN_EOS_BATCHED_REPLAY_OUTPUTS_CLEANED')


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    subs = cli.add_subparsers(dest='action', required=True)
    subs.add_parser('prepare')
    for name in ('preflight', 'dry-run', 'launch', 'status', 'stop', 'abort', 'package', 'cleanup'):
        p = subs.add_parser(name)
        p.add_argument('--expect', required=True)
        if name in ('launch', 'cleanup'):
            p.add_argument('--approve', required=True)
        if name == 'cleanup':
            p.add_argument('--sha256', required=True)
    args = cli.parse_args()
    if args.action == 'prepare':
        prepare()
        return
    plan = load(args.expect)
    if args.action in ('preflight', 'dry-run'):
        preflight(plan)
        print(json.dumps({'status': 'LOCAL_PREFLIGHT_PASS', 'remote_calls': 0, 'workers_started': 0,
                          'objects': objects(plan, args.expect), 'phase_order': plan['phase_order']}))
    elif args.action == 'launch':
        launch(plan, args.expect, args.approve)
    elif args.action == 'status':
        print(json.dumps(status(args.expect), indent=2, sort_keys=True))
    elif args.action in ('stop', 'abort'):
        signal_run(args.expect, args.action)
    elif args.action == 'package':
        package(args.expect)
    else:
        cleanup(plan, args.expect, args.approve, args.sha256)


if __name__ == '__main__':
    main()

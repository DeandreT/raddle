"""Run the focused RF3/RF2 loss contract in one disposable three-voter cluster."""

import argparse
import base64
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import uuid

from run import compose, docker, resolve_image


def configure(directory, image, run):
    cluster = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('=')
    nodes = range(1, 4)
    voters = ','.join(f'{node}@node{node}:9093' for node in nodes)
    services = {}
    with ExitStack() as leases:
        ports = []
        for _ in nodes:
            listener = leases.enter_context(socket.socket())
            listener.bind(('127.0.0.1', 0))
            ports.append(listener.getsockname()[1])
        for index, port in enumerate(ports, 1):
            node = f'node{index}'
            data = directory / node
            data.mkdir()
            # The official image runs as an unprivileged account. Each path
            # is inside the new private run directory, on host-backed storage.
            data.chmod(0o777)
            services[node] = {
                'image': image, 'cpus': 1.5, 'mem_limit': '1200m',
                'ports': [f'127.0.0.1:{port}:29092'],
                'labels': {'raddle.kafka.quorum': run},
                'volumes': [f'{data}:/var/lib/kafka/data'],
                'environment': {
                    'CLUSTER_ID': cluster,
                    'KAFKA_NODE_ID': str(index),
                    'KAFKA_PROCESS_ROLES': 'broker,controller',
                    'KAFKA_CONTROLLER_QUORUM_VOTERS': voters,
                    'KAFKA_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
                    'KAFKA_LISTENERS': 'INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:29092',
                    'KAFKA_ADVERTISED_LISTENERS': f'INTERNAL://{node}:9092,EXTERNAL://127.0.0.1:{port}',
                    'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP': 'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT',
                    'KAFKA_INTER_BROKER_LISTENER_NAME': 'INTERNAL',
                    'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR': '3',
                    'KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS': '3',
                    'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR': '3',
                    'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR': '2',
                    'KAFKA_MIN_INSYNC_REPLICAS': '2',
                    'KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE': 'false',
                    'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS': '0',
                    'KAFKA_AUTO_CREATE_TOPICS_ENABLE': 'false',
                    'KAFKA_LOG_DIRS': '/var/lib/kafka/data',
                    'KAFKA_LOG_SEGMENT_BYTES': '16777216',
                    'KAFKA_LOG_RETENTION_BYTES': '67108864',
                    'KAFKA_HEAP_OPTS': '-Xms192m -Xmx384m -XX:ActiveProcessorCount=2',
                },
                'healthcheck': {
                    'test': ['CMD', 'bash', '-c', ': >/dev/tcp/127.0.0.1/9092'],
                    'interval': '3s', 'timeout': '5s', 'retries': 50,
                },
            }
        spec = directory / 'compose.json'
        spec.write_text(json.dumps({'services': services}, indent=2) + '\n')
    return {
        'run': run, 'project': 'raddle-kafka-quorum-' + run, 'compose': str(spec),
        'cluster': cluster, 'image': image, 'bootstrap': ','.join(f'127.0.0.1:{port}' for port in ports),
    }


def clean(state, directory):
    try:
        logs = docker('compose', '-p', state['project'], '-f', state['compose'],
                      'logs', '--no-color', capture=True, timeout=120)
        (directory / 'broker.log').write_text(logs.stdout + logs.stderr)
    finally:
        compose(state, 'down', '--volumes', '--remove-orphans', timeout=180)
        leftovers = docker(
            'ps', '-aq', '--filter', f'label=raddle.kafka.quorum={state["run"]}', capture=True,
        ).stdout.strip()
        networks = docker(
            'network', 'ls', '-q', '--filter', f'label=com.docker.compose.project={state["project"]}', capture=True,
        ).stdout.strip()
        if leftovers or networks:
            raise RuntimeError('Quorum fixture teardown left owned Docker objects')
        for node in range(1, 4):
            data = directory / f'node{node}'
            if data.is_dir() and not data.is_symlink():
                shutil.rmtree(data)
        print('quorum_fixture_removed=' + state['run'], flush=True)


def run_test(args):
    root = args.output.resolve(strict=True)
    if shutil.disk_usage(root).free < 5 * 1024**3:
        raise RuntimeError('Insufficient fixture disk space')
    image = args.image or resolve_image()
    if not image.startswith('apache/kafka@sha256:'):
        raise RuntimeError('Use a pinned native Apache Kafka image digest')
    docker('image', 'inspect', image, timeout=30, capture=True)
    run = uuid.uuid4().hex
    directory = root / run
    directory.mkdir(mode=0o700)
    state = configure(directory, image, run)
    receipt = directory / 'state.json'
    receipt.write_text(json.dumps(state, indent=2) + '\n')
    print(f'quorum_fixture={receipt}', flush=True)
    try:
        compose(state, 'up', '--pull', 'never', '-d', '--wait', '--wait-timeout', '180')
        env = dict(os.environ, RADDLE_KAFKA_TEST_BROKERS=state['bootstrap'], RADDLE_KAFKA_QUORUM_RUN=run)
        state['containers'] = {}
        for index in range(1, 4):
            node = f'node{index}'
            container = docker('compose', '-p', state['project'], '-f', state['compose'],
                               'ps', '-q', node, capture=True).stdout.strip()
            labels = docker('inspect', '--format',
                            '{{index .Config.Labels "raddle.kafka.quorum"}}/{{index .Config.Labels "com.docker.compose.service"}}',
                            container, capture=True).stdout.strip()
            if labels != f'{run}/{node}':
                raise RuntimeError('Quorum node ownership mismatch')
            state['containers'][node] = container
            env[f'RADDLE_KAFKA_QUORUM_NODE_{index}'] = container
        receipt.write_text(json.dumps(state, indent=2) + '\n')
        return subprocess.run(
            [
                str(args.binary.resolve(strict=True)), '--ignored', '--nocapture', '--exact',
                'quorum::replica_loss_fences_dlq_publication_while_rf3_source_keeps_custody',
            ],
            env=env, timeout=420,
        ).returncode
    finally:
        clean(state, directory)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path, help='Existing local scratch directory')
    parser.add_argument('--binary', required=True, type=Path, help='Built crates/kafka broker test executable')
    parser.add_argument('--image', help='Locally available apache/kafka digest, defaults to the fixture pin')
    raise SystemExit(run_test(parser.parse_args()))

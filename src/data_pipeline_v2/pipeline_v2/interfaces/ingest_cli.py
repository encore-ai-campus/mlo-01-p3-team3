"""Crawl export -> Mongo raw ingestion, v2's copy of the v1 prepare/plan/rehearse/preflight/ingest.

No event is published: v2 batches read raw_products and image state from Mongo themselves.
Settings keep kafka_topic only because it is part of the target fingerprint stored on every
ledger row, so rows registered by the v1 ingest stay resumable."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path

from ..legacy.config import Settings
from ..legacy.console import emit
from ..legacy.errors import PipelineError
from ..legacy.files import atomic_json, lock, read_json
from ..legacy.snapshot import prepare, verify

COMMANDS = {'ingest-prepare', 'ingest-plan', 'ingest-rehearse', 'ingest-preflight', 'ingest'}


def required_env(name):
    value = os.environ.get(name)
    if not value:
        raise PipelineError('REQUIRED_ENV_MISSING', name)
    return value


def open_live(settings, stack):
    from ..legacy.mongo import MongoLedger
    from ..legacy.objects import S3Objects
    if any(v.startswith('replace-with-') for v in (settings.environment_id, settings.mongo_database, settings.image_bucket)):
        raise PipelineError('EXAMPLE_CONFIG_NOT_DEPLOYABLE')
    # Read every required configuration before opening a network connection.
    uri = required_env(settings.mongo_uri_env)
    endpoint = required_env(settings.s3_endpoint_env)
    if endpoint != 'aws' and not endpoint.startswith('https://'):
        raise PipelineError('S3_TLS_ENDPOINT_REQUIRED')
    ledger = MongoLedger(settings, uri)
    stack.callback(ledger.close)
    return ledger, S3Objects.from_settings(settings, endpoint)


def main(argv, live=open_live):
    parser = argparse.ArgumentParser(description='크롤 export를 봉인 스냅샷으로 만들고 Mongo 원천으로 적재')
    commands = parser.add_subparsers(dest='command', required=True)
    create = commands.add_parser('ingest-prepare', help='중단/완료된 export를 불변 스냅샷으로 검증·복사')
    create.add_argument('--export-dir', type=Path, required=True)
    create.add_argument('--output', type=Path, required=True)
    create.add_argument('--media-manifest', type=Path)
    plan = commands.add_parser('ingest-plan', help='봉인 스냅샷 검증. 외부 연결·쓰기 없음')
    plan.add_argument('--snapshot', type=Path, required=True)
    for name in ('ingest-rehearse', 'ingest'):
        cmd = commands.add_parser(name, help='파일 기반 로컬 리허설' if name == 'ingest-rehearse' else '실제 MongoDB·S3 적재')
        cmd.add_argument('--snapshot', type=Path, required=True)
        cmd.add_argument('--state-dir', type=Path, required=True, help='스냅샷과 별도인 감사/리허설 디렉터리')
        cmd.add_argument('--config', type=Path, required=name == 'ingest')
        cmd.add_argument('--repair-raw', action='store_true', help='확인된 원천도 대조·복구. 정상 재개에서는 생략')
    preflight = commands.add_parser('ingest-preflight', help='인프라 읽기 전용 확인. 객체·컬렉션 생성 없음')
    preflight.add_argument('--config', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'ingest-prepare':
            result = prepare(args.export_dir, args.output, args.media_manifest)
            emit({'result': 'prepared', 'snapshot': str(args.output.resolve()), **result})
            return 0
        if args.command == 'ingest-plan':
            manifest = verify(args.snapshot)
            emit({'result': 'validated', 'external_connections': 0, 'external_writes': 0,
                  'snapshot_id': manifest['snapshot_id'], 'products': manifest['product_count'],
                  'verified_image_relations': manifest['verified_image_relations']})
            return 0
        settings = Settings.load(args.config) if args.config else Settings('rehearsal', 'rehearsal', 'rehearsal-images')
        with ExitStack() as stack:
            if args.command == 'ingest-preflight':
                _, objects = live(settings, stack)
                objects.preflight()
                emit({'result': 'read_preflight_passed', 'writes': 0})
                return 0
            # Malformed input must fail before live connection/schema setup.
            verify(args.snapshot)
            state = args.state_dir.resolve()
            if state.is_relative_to(args.snapshot.resolve()) or args.snapshot.resolve().is_relative_to(state):
                raise PipelineError('STATE_DIRECTORY_NOT_SEPARATE')
            marker = state / 'mode.json'
            mode = 'rehearse' if args.command == 'ingest-rehearse' else 'ingest'
            expected = {'mode': mode, 'target_fingerprint': settings.fingerprint}
            if any((state / name).exists() for name in ('run_config.json', 'product_raw.jsonl', 'snapshot.json')):
                raise PipelineError('STATE_DIRECTORY_CONTAINS_SOURCE_DATA')
            with lock(state / 'mode.lock'):
                if marker.exists() and read_json(marker) != expected:
                    raise PipelineError('STATE_TARGET_OR_MODE_MISMATCH')
                atomic_json(marker, expected)
            if mode == 'rehearse':
                from ..legacy.local import FileLedger, FileObjects
                ledger, objects = FileLedger(state / 'ledger', settings), FileObjects(state / 'objects')
            else:
                ledger, objects = live(settings, stack)
                objects.preflight()
            from ..legacy.runner import ingest
            result = ingest(args.snapshot, settings, ledger, objects, state / 'audit',
                            progress=emit, repair_raw=args.repair_raw)
            emit({'mode': mode, **result})
            return 0 if result['result'] == 'completed' else 2
    except KeyboardInterrupt:
        emit({'result': 'interrupted'})
        return 130
    except Exception as exc:
        # Do not render SDK errors, URIs, tokens or arbitrary source values.
        emit({'result': 'failed', 'error_code': exc.code if isinstance(exc, PipelineError) else type(exc).__name__})
        return 2

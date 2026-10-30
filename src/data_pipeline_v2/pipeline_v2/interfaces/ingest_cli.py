"""Crawl export -> Mongo raw ingestion, v2's copy of the v1 prepare/plan/rehearse/preflight/ingest.

No event is published: v2 batches read raw_products and image state from Mongo themselves.
Settings keep kafka_topic only because it is part of the target fingerprint stored on every
ledger row, so rows registered by the v1 ingest stay resumable."""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path

from ..legacy.config import Settings
from ..legacy.console import emit
from ..legacy.contracts import canonical
from ..legacy.errors import PipelineError
from ..legacy.files import atomic_bytes, atomic_json, lock, read_json, rows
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


def completed_run(export, media_manifest):
    """Refuse a crawl run that did not finish. run_report.result alone is not enough: an interrupted
    or failed attempt rewrites it, but an export taken mid-run may still carry an earlier value, so
    the checkpoint state and job identity must agree too. The export directory must be the run
    directory itself (checkpoint export()); a copy made elsewhere (--export-from) has no
    run_config/checkpoint_state and needs --allow-incomplete, which never marks the run loaded.
    A run whose image step ended partial is partial in both files and is refused like any other."""
    def document(path, missing):
        try:
            value = read_json(path)
        except (OSError, ValueError):
            raise PipelineError(missing) from None
        if not isinstance(value, dict):
            raise PipelineError(missing)
        return value
    config = document(export / 'run_config.json', 'RUN_CONFIG_MISSING')
    state = document(export / 'checkpoint_state.json', 'RUN_STATE_MISSING')
    report = document(export / 'run_report.json', 'RUN_REPORT_MISSING')
    if report.get('result') != 'completed' or state.get('status') != 'completed':
        raise PipelineError('RUN_NOT_COMPLETED')
    job = config.get('job_id')
    if not isinstance(job, str) or not job or state.get('job_id') != job or report.get('job_id') != job:
        raise PipelineError('RUN_JOB_MISMATCH')
    if media_manifest is not None:
        media = document(media_manifest.parent / 'download_report.json', 'MEDIA_REPORT_INCOMPLETE')
        if not media.get('finished_at'):
            raise PipelineError('MEDIA_REPORT_INCOMPLETE')
    return job


@contextmanager
def run_locks(export, media_manifest):
    """Own the crawl run from the completion check until the snapshot is sealed: the collector's
    writer.lock (the first one found in the export directory or its two parents, as prepare looks,
    else the export directory's) and, with photos, the image step's <media>/.image-download.lock.
    Both are taken non-blocking exactly as the collector takes them (byte 0, flock or msvcrt), so
    a run still collecting, an image step, a prune or a second prepare is refused, not waited for."""
    export = Path(export).resolve()
    writer = next((b / 'writer.lock' for b in [export, *list(export.parents)[:2]] if (b / 'writer.lock').is_file()),
                  export / 'writer.lock')
    paths = [writer] + ([Path(media_manifest).resolve().parent / '.image-download.lock'] if media_manifest else [])
    with ExitStack() as stack:
        for path in paths:
            try:
                stack.enter_context(lock(path))
            except PipelineError:
                raise PipelineError('RUN_LOCKED') from None
            except OSError:
                raise PipelineError('RUN_LOCK_UNAVAILABLE') from None
        yield


def prepare_run(export, output, media_manifest=None, allow_incomplete=False):
    """Check and seal one crawl run while holding its locks. Returns (job_id or None, prepare result)."""
    with run_locks(export, media_manifest):
        job = None if allow_incomplete else completed_run(export, media_manifest)
        result = prepare(export, output, media_manifest, writer_held=True)
        atomic_json(Path(output) / RUN_CHECK, {'schema_version': 1, 'snapshot_id': result['snapshot_id'],
                                               'job_id': job, 'completed': not allow_incomplete})
    return job, result


# Written next to snapshot.json by ingest-prepare. Not part of the sealed manifest (prepare stays
# the v1 copy); it is bound to the snapshot by snapshot_id and only says whether the run check passed.
RUN_CHECK = 'run_check.json'


def run_checked(snapshot):
    """Whether this snapshot was sealed from a run that passed completed_run (not --allow-incomplete)."""
    try:
        check, manifest = read_json(snapshot / RUN_CHECK), read_json(snapshot / 'snapshot.json')
    except (OSError, ValueError):
        return False
    return (isinstance(check, dict) and check.get('completed') is True
            and check.get('snapshot_id') == manifest.get('snapshot_id')
            and check.get('job_id') == manifest.get('collection_run_id'))


def loaded(report, mode, checked):
    """Whether the crawl run may be marked loaded (and later pruned): the snapshot came from a
    completed run, every observation reached its raw document, nothing failed, and no stored object
    is damaged. Missing photos are allowed; the next crawl fetches them again as a new observation.
    A rehearsal never counts."""
    return (mode == 'ingest' and checked and report['result'] in {'completed', 'partial'} and report['failed'] == 0
            and not report['errors'] and report['raw_confirmed'] == report['products']
            and report.get('object_conflicts', 0) == 0)


# <state>/loaded/<snapshot_id>.json: one per snapshot whose ingest was loaded (never for a rehearsal or a
# run sealed with --allow-incomplete). The publish tick on the master reads these as its queue, in
# (finished_at, snapshot_id) order. The observations to publish are listed in <snapshot_id>.keys.json
# ([source_product_id, observation_key] pairs from the sealed rows), not looked up by input_snapshot_id:
# a run sealed again reuses its registered observations, which keep the first snapshot's id.
LOADED_DIR = 'loaded'


def record_loaded(state, snapshot, final):
    """Written before the result line, so a caller that saw loaded=true always finds the record. The
    keys file goes first and the record last (the record is what the tick reads). The first record is
    kept: a repeated ingest of the same snapshot must not move it behind later ones."""
    snapshot = Path(snapshot)
    manifest = read_json(snapshot / 'snapshot.json')
    if manifest.get('snapshot_id') != final['snapshot_id']:
        raise PipelineError('LOADED_SNAPSHOT_MISMATCH')
    folder = state / LOADED_DIR
    path = folder / (final['snapshot_id'] + '.json')
    pairs = sorted([str(row['raw']['product_id']), row['observation_key']] for row in rows(snapshot / 'observations.jsonl'))
    if len(pairs) != final['products'] or len({key for _, key in pairs}) != len(pairs):
        raise PipelineError('LOADED_KEYS_MISMATCH')
    keys = canonical(pairs).encode()
    # Two ingests of one snapshot finishing together must not both pass the check.
    with lock(state / 'loaded.lock'):
        if path.exists():
            return
        atomic_bytes(folder / (final['snapshot_id'] + '.keys.json'), keys)
        atomic_json(path, {
            'schema_version': 1, 'snapshot_id': final['snapshot_id'],
            'collection_run_id': manifest.get('collection_run_id'), 'target': final['target'],
            'target_fingerprint': final['target_fingerprint'], 'products': final['products'],
            'keys': len(pairs), 'keys_sha256': hashlib.sha256(keys).hexdigest(),
            'ingestion_run_id': final['ingestion_run_id'], 'finished_at': final['finished_at']})


def main(argv, live=open_live):
    parser = argparse.ArgumentParser(description='크롤 export를 봉인 스냅샷으로 만들고 Mongo 원천으로 적재')
    commands = parser.add_subparsers(dest='command', required=True)
    create = commands.add_parser('ingest-prepare', help='중단/완료된 export를 불변 스냅샷으로 검증·복사')
    create.add_argument('--export-dir', type=Path, required=True)
    create.add_argument('--output', type=Path, required=True)
    create.add_argument('--media-manifest', type=Path)
    create.add_argument('--allow-incomplete', action='store_true',
                        help='수동 복구 전용: 완료되지 않은 수집 실행도 스냅샷으로 만든다')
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
            job, result = prepare_run(args.export_dir, args.output, args.media_manifest, args.allow_incomplete)
            emit({'result': 'prepared', 'snapshot': str(args.output.resolve()), 'job_id': job,
                  'incomplete_allowed': args.allow_incomplete, **result})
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
            # target names the store written to, so a caller marks a run loaded only for the one it means.
            final = {'mode': mode, 'target': settings.environment_id, 'target_fingerprint': settings.fingerprint,
                     'loaded': loaded(result, mode, run_checked(args.snapshot)), **result}
            if final['loaded']:
                record_loaded(state, args.snapshot, final)
            emit(final)
            return 0 if result['result'] == 'completed' else 2
    except KeyboardInterrupt:
        emit({'result': 'interrupted'})
        return 130
    except Exception as exc:
        # Do not render SDK errors, URIs, tokens or arbitrary source values.
        emit({'result': 'failed', 'error_code': exc.code if isinstance(exc, PipelineError) else type(exc).__name__})
        return 2

"""Crawl export -> Mongo raw ingestion, v2's copy of the v1 prepare/plan/rehearse/preflight/ingest.

No event is published: v2 batches read raw_products and image state from Mongo themselves.
Settings keep kafka_topic only because it is part of the target fingerprint stored on every
ledger row, so rows registered by the v1 ingest stay resumable."""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
import re
import time
from pathlib import Path

from ..legacy.config import Settings
from ..legacy.console import emit
from ..legacy.contracts import canonical, now
from ..legacy.errors import PipelineError
from ..legacy.files import atomic_bytes, atomic_json, lock, read_json, rows

# Observations in flight at once. Latency, not CPU, bounds one observation (~35 round trips,
# 0.5 s on the server with load 0.1), so throughput grows with this until the 10 MB/s VM links
# or the GIL (~20 ms CPU per observation) bind.
INGEST_WORKERS = 8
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
    # Two ingests of one snapshot finishing together must not both pass the check. The record is also
    # written under confirmed.lock, the lock a part is written under after checking for this record,
    # so no part can appear once the record exists (its keys would be published twice).
    with lock(state / 'loaded.lock'), waited_lock(state / 'confirmed.lock'):
        if path.exists():
            return
        atomic_bytes(folder / (final['snapshot_id'] + '.keys.json'), keys)
        atomic_json(path, {
            'schema_version': 1, 'snapshot_id': final['snapshot_id'],
            'collection_run_id': manifest.get('collection_run_id'), 'target': final['target'],
            'target_fingerprint': final['target_fingerprint'], 'products': final['products'],
            'keys': len(pairs), 'keys_sha256': hashlib.sha256(keys).hexdigest(),
            'ingestion_run_id': final['ingestion_run_id'], 'finished_at': final['finished_at']})


# <state>/confirmed/<snapshot_id>/<seq>.json (+ <seq>.keys.json): the observations whose raw document is
# confirmed, CONFIRMED_BATCH at a time, written while the ingest runs so the publish tick can load them
# before the whole snapshot is loaded (loading overlaps the ingest). A part only ever holds confirmed raw
# documents, so it stays valid if the ingest later fails or is interrupted. Each key is in at most one
# part: a resumed ingest re-adds every confirmed observation (written or reused) and the ones already in a
# part are skipped, so the parts of all runs together hold each confirmed key once. After the snapshot is
# loaded no part is written; the tick publishes the loaded keys that no part holds as the last load.
# The loaded record and prune rule stay per snapshot.
CONFIRMED_DIR = 'confirmed'
CONFIRMED_BATCH = 1000
# Operator overrides read by `ingest` when the option is not given (the Master gate passes none):
# <state>/ingest-options.json {"workers": 4, "confirmed_batch": 1000}, e.g. fewer workers while a load
# publishes on the same Mongo and VM links.
OPTIONS_FILE = 'ingest-options.json'
PART_NAME = re.compile(r'(\d{6})\.json')


@contextmanager
def waited_lock(path, seconds=60.0, pause=0.05):
    """lock() waits instead of failing: parts of two ingests sharing a state may flush at the same moment."""
    deadline = time.monotonic() + seconds
    with ExitStack() as stack:
        while True:
            try:
                stack.enter_context(lock(path))
                break
            except PipelineError as exc:
                if exc.code != 'WRITER_ACTIVE' or time.monotonic() >= deadline:
                    raise
                time.sleep(pause)
        yield


def read_part(folder, name):
    """One part's record and its [source_product_id, observation_key] pairs, verified against each other."""
    record = read_json(folder / name)
    data = (folder / (name[:-5] + '.keys.json')).read_bytes()
    pairs = json.loads(data)
    if (not isinstance(record, dict) or record.get('seq') != int(name[:6]) or len(pairs) != record.get('keys')
            or hashlib.sha256(data).hexdigest() != record.get('keys_sha256')):
        raise PipelineError('CONFIRMED_PART_INVALID', name)
    return record, pairs


class ConfirmedParts:
    def __init__(self, state, snapshot, target, fingerprint, size, run_id=None):
        manifest = read_json(Path(snapshot) / 'snapshot.json')
        self.state, self.snapshot_id = Path(state), manifest['snapshot_id']
        self.collection_run_id = manifest.get('collection_run_id')
        self.folder = self.state / CONFIRMED_DIR / self.snapshot_id
        self.target, self.fingerprint, self.size, self.run_id = target, fingerprint, size, run_id
        # A loaded snapshot is published from its loaded record; parts after it would publish twice.
        self.closed = (self.state / LOADED_DIR / (self.snapshot_id + '.json')).exists()
        self.seen, self.pending, self.seq, self.written = set(), [], 0, 0
        self.catch_up()

    def catch_up(self):
        """Take in the parts written since this sink last looked (another ingest of the same state could
        have written some), so a key is never parted twice and a sequence number never reused. Returns
        the keys those parts hold."""
        taken = set()
        if not self.folder.is_dir():
            return taken
        for path in sorted(self.folder.iterdir()):
            match = PART_NAME.fullmatch(path.name)
            if match and int(match.group(1)) > self.seq:
                record, pairs = read_part(self.folder, path.name)
                if record.get('snapshot_id') != self.snapshot_id:
                    raise PipelineError('CONFIRMED_PART_INVALID', path.name)
                taken.update(key for _, key in pairs)
                self.seq = max(self.seq, record['seq'])
        self.seen |= taken
        return taken

    def add(self, row):
        key = row['observation_key']
        if self.closed or key in self.seen:
            return
        self.seen.add(key)
        self.pending.append([str(row['raw']['product_id']), key])
        if len(self.pending) >= self.size:
            self.flush()

    def flush(self):
        if not self.pending:
            return
        self.folder.mkdir(parents=True, exist_ok=True)
        with waited_lock(self.state / 'confirmed.lock'):
            # Under the lock: drop what a concurrent writer parted meanwhile and number after its parts.
            taken = self.catch_up()
            self.pending = [pair for pair in self.pending if pair[1] not in taken]
            # Loaded meanwhile by another ingest: its final load already holds these keys.
            if (self.state / LOADED_DIR / (self.snapshot_id + '.json')).exists():
                self.closed, self.pending = True, []
            if not self.pending:
                return
            pairs, seq = sorted(self.pending), self.seq + 1
            keys = canonical(pairs).encode()
            name = '%06d' % seq
            # Keys first, record last: the tick reads a part only through its record.
            atomic_bytes(self.folder / (name + '.keys.json'), keys)
            atomic_json(self.folder / (name + '.json'), {
                'schema_version': 1, 'snapshot_id': self.snapshot_id, 'seq': seq,
                'collection_run_id': self.collection_run_id, 'target': self.target,
                'target_fingerprint': self.fingerprint, 'keys': len(pairs),
                'keys_sha256': hashlib.sha256(keys).hexdigest(), 'ingestion_run_id': self.run_id,
                'created_at': now()})
        self.seq, self.pending = seq, []
        self.written += 1


def ingest_options(state):
    path = Path(state) / OPTIONS_FILE
    if not path.exists():
        return {}
    value = read_json(path)
    if not isinstance(value, dict) or any(k not in ('workers', 'confirmed_batch') or type(v) is not int or v < 0
                                           for k, v in value.items()) or value.get('workers') == 0:
        raise PipelineError('INGEST_OPTIONS_INVALID')
    return value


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
        # The Master gate (pj3-ingest-run) passes no option, so the default is the server's value.
        cmd.add_argument('--workers', type=int, default=None,
                         help='동시에 처리할 관측 수(기본 %d, <state>/%s로 바꿀 수 있음). 관측마다 lease로 격리되며 결과·보고는 순서대로 합친다' % (INGEST_WORKERS, OPTIONS_FILE))
        cmd.add_argument('--confirmed-batch', type=int, default=None,
                         help='원천 확인 묶음 크기(기본 %d, 0이면 묶음 기록 안 함). ingest에서만 쓰인다' % CONFIRMED_BATCH)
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
            options = ingest_options(state)
            workers = args.workers if args.workers is not None else options.get('workers', INGEST_WORKERS)
            size = args.confirmed_batch if args.confirmed_batch is not None else options.get('confirmed_batch', CONFIRMED_BATCH)
            if type(size) is not int or size < 0:
                raise PipelineError('CONFIRMED_BATCH_INVALID')
            # Parts are publishable, so only a real ingest of a completed run writes them (as with loaded).
            parts = (ConfirmedParts(state, args.snapshot, settings.environment_id, settings.fingerprint, size)
                     if mode == 'ingest' and size and run_checked(args.snapshot) else None)
            from ..legacy.runner import ingest
            result = ingest(args.snapshot, settings, ledger, objects, state / 'audit',
                            progress=emit, repair_raw=args.repair_raw, workers=workers, confirmed=parts)
            # target names the store written to, so a caller marks a run loaded only for the one it means.
            final = {'mode': mode, 'target': settings.environment_id, 'target_fingerprint': settings.fingerprint,
                     'loaded': loaded(result, mode, run_checked(args.snapshot)), **result}
            if parts is not None:
                final['confirmed_parts'] = dict(written=parts.written, last_seq=parts.seq, closed=parts.closed)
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

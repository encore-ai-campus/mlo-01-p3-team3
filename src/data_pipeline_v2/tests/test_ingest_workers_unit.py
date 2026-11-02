"""Concurrent observations in the v2 ingest copy: same ledger, raw, object, audit and report as a serial run."""
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ingest_fixture import fixture
from pipeline_v2.legacy.config import Settings
from pipeline_v2.legacy.errors import PipelineError
from pipeline_v2.legacy.files import read_json
from pipeline_v2.legacy.local import FileLedger, FileObjects
from pipeline_v2.legacy.runner import ingest
from pipeline_v2.legacy.snapshot import prepare

CODES = tuple(str(code) for code in range(11, 31))  # 20 products; every image has the same bytes (one shared key)
RUN_FIELDS = {"ingestion_run_id", "started_at", "finished_at"}


class SlowObjects(FileObjects):
    """File objects with a network-like delay that records overlap, overall and per key."""

    def __init__(self, directory, delay=0.01):
        super().__init__(directory)
        self.delay, self.guard = delay, threading.Lock()
        self.active, self.peak, self.active_keys, self.key_overlap = 0, 0, set(), 0

    def _call(self, key, operation):
        with self.guard:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.key_overlap += key in self.active_keys
            self.active_keys.add(key)
        try:
            time.sleep(self.delay)
            return operation()
        finally:
            with self.guard:
                self.active -= 1
                self.active_keys.discard(key)

    def ensure(self, key, source, checksum, size):
        return self._call(key, lambda: FileObjects.ensure(self, key, source, checksum, size))

    def verify_stored(self, key, checksum, size):
        return self._call(key, lambda: FileObjects.verify_stored(self, key, checksum, size))


class SlowLedger(FileLedger):
    """A raw insert with a delay that records how many observations were inside it at once."""

    def __init__(self, directory, settings, delay=0.01):
        super().__init__(directory, settings)
        self.delay, self.guard, self.active, self.peak = delay, threading.Lock(), 0, 0
        # The first insert holds on until a second one comes in (or a short timeout in a serial run), so
        # the overlap check does not depend on scheduling luck on a loaded machine.
        self.overlapped, self.first = threading.Event(), True

    def ensure_raw(self, doc):
        with self.guard:
            self.active += 1
            self.peak = max(self.peak, self.active)
            if self.active > 1:
                self.overlapped.set()
            first, self.first = self.first, False
        try:
            if first:
                self.overlapped.wait(1.0)
            time.sleep(self.delay)
            return super().ensure_raw(doc)
        finally:
            with self.guard:
                self.active -= 1


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings = Settings('test', 'test', 'images')
        (self.root / 'src').mkdir()
        source, media = fixture(self.root / 'src', codes=CODES)
        self.sealed = self.root / 'snapshot'
        prepare(source, self.sealed, media)

    def run_ingest(self, name, workers, **kwargs):
        objects = kwargs.pop('objects', None) or SlowObjects(self.root / name / 'objects')
        lines = []
        self.ledger = SlowLedger(self.root / name / 'ledger', self.settings)
        report = ingest(self.sealed, self.settings, self.ledger, objects,
                        self.root / name / 'audit', progress=lines.append, sleep=lambda _: None,
                        workers=workers, **kwargs)
        return report, lines, objects

    def state(self, name):
        """What a run leaves behind, without the per-run random ids and clocks."""
        base = self.root / name
        observations = {}
        for path in sorted((base / 'ledger' / 'observations').glob('*.json')):
            row = read_json(path)
            observations[row['observation_key']] = {k: row.get(k) for k in (
                'stage', 'raw_confirmed', 'image_state_vector', 'image_state_fingerprint', 'image_state_revision',
                'lease_owner', 'lease_until', 'last_error')}
        raws = {}
        for path in (base / 'ledger' / 'raw_products').glob('*.json'):
            doc = read_json(path)
            # A first registration draws a random _id; document_hash and each image's source_version
            # derive from it, so they differ between any two independent runs, serial ones included.
            raws[doc['observation_key']] = {
                **{k: v for k, v in doc.items() if k not in {'_id', 'document_hash', 'image_refs'}},
                'image_refs': [{k: v for k, v in ref.items() if k != 'source_version'} for ref in doc['image_refs']]}
        objects = {str(p.relative_to(base / 'objects')): p.read_bytes()
                   for p in (base / 'objects').rglob('*') if p.is_file()}
        registrations = sorted(p.name for p in (base / 'audit' / 'registrations').glob('*.json'))
        return observations, raws, objects, registrations

    @staticmethod
    def stable(report):
        return {k: v for k, v in report.items() if k not in RUN_FIELDS}

    def test_workers_leave_the_same_state_report_and_progress_as_a_serial_run(self):
        serial, serial_lines, _ = self.run_ingest('serial', 1)
        parallel, parallel_lines, objects = self.run_ingest('parallel', 4)
        self.assertEqual(serial['result'], 'completed')
        self.assertEqual(parallel['errors'], [])
        self.assertEqual(self.stable(parallel), self.stable(serial))
        self.assertEqual(parallel_lines, serial_lines)  # cumulative raw_confirmed in snapshot order
        self.assertEqual([line['raw_confirmed'] for line in parallel_lines], list(range(1, len(CODES) + 1)))
        self.assertEqual(self.state('parallel'), self.state('serial'))
        self.assertGreater(self.ledger.peak, 1)  # observations really overlapped
        self.assertEqual(objects.key_overlap, 0)  # but never on the same object key (all share one here)
        self.assertEqual(parallel['objects_written'], 1)  # the shared image is written once, as serially

    def test_a_rerun_after_failed_observations_resumes_to_the_serial_end_state(self):
        lock, calls = threading.Lock(), []

        def hook(stage):
            # Fail every third observation after its raw insert, before RAW_CONFIRMED is marked.
            if stage == 'RAW_INSERTED_BEFORE_MARK':
                with lock:
                    calls.append(stage)
                    count = len(calls)
                if count % 3 == 0:
                    raise RuntimeError('interrupted between raw insert and mark')
        first, _, objects = self.run_ingest('resumed', 4, hook=hook)
        self.assertEqual(first['result'], 'partial')
        self.assertEqual(first['failed'], len(CODES) // 3)
        again, _, _ = self.run_ingest('resumed', 4, objects=objects)
        self.assertEqual((again['result'], again['failed'], again['raw_confirmed']), ('completed', 0, len(CODES)))
        self.assertEqual(again['raw_created'], 0)  # raw documents written before the failure are reused
        self.assertEqual(again['raw_reused'], len(CODES) - first['failed'])
        self.run_ingest('serial', 1)
        self.assertEqual(self.state('resumed')[:2], self.state('serial')[:2])

    def test_one_worker_runs_observations_one_at_a_time(self):
        _, _, objects = self.run_ingest('one', 1)
        self.assertEqual((self.ledger.peak, objects.peak), (1, 1))

    def test_invalid_worker_count_is_refused_before_any_write(self):
        for value in (0, -1, 2.0, '4', True):
            with self.subTest(value=value), self.assertRaises(PipelineError) as raised:
                self.run_ingest('bad', value)
            self.assertEqual(raised.exception.code, 'INGEST_WORKERS_INVALID')
        self.assertFalse((self.root / 'bad' / 'ledger').exists())

    def test_an_aborting_observation_stops_the_run_as_failed(self):
        class Abort(BaseException):
            pass

        def hook(stage):
            if stage == 'IMAGES_RESOLVED':
                raise Abort()
        with self.assertRaises(Abort):
            self.run_ingest('abort', 4, hook=hook)
        runs = list((self.root / 'abort' / 'audit' / 'runs').glob('*.json'))
        self.assertEqual([read_json(path)['result'] for path in runs], ['failed'])


if __name__ == '__main__':
    unittest.main()

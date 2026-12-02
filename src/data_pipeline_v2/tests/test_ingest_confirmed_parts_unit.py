"""Confirmed parts: the ingest writes its raw-confirmed observations in groups while it runs, so the
publish tick can load them before the snapshot is loaded. Each confirmed key lands in exactly one part
across runs, and a part never holds an unconfirmed key."""
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ingest_fixture import fixture
import test_ingest_workers_unit as workers
from test_ingest_workers_unit import CODES
from pipeline_v2.interfaces import ingest_cli
from pipeline_v2.legacy.errors import PipelineError
from pipeline_v2.legacy.files import atomic_json, read_json, rows
from pipeline_v2.legacy.local import FileLedger, FileObjects
from pipeline_v2.legacy.runner import ingest


class PartTests(workers.WorkerTests):
    # Only this class's tests: the inherited worker tests run in their own module.
    locals().update({name: None for name in dir(workers.WorkerTests) if name.startswith('test_')})

    def parts(self, state):
        return ingest_cli.ConfirmedParts(state, self.sealed, 'test', self.settings.fingerprint, self.size)

    def read_parts(self, state):
        sid = read_json(self.sealed / 'snapshot.json')['snapshot_id']
        folder = state / 'confirmed' / sid
        found = []
        for path in sorted(folder.glob('*.json')):
            if ingest_cli.PART_NAME.fullmatch(path.name):
                record, pairs = ingest_cli.read_part(folder, path.name)
                found.append((record, pairs))
        return found

    def all_pairs(self):
        return sorted([str(r['raw']['product_id']), r['observation_key']] for r in rows(self.sealed / 'observations.jsonl'))

    def confirmed_keys(self, name):
        return {read_json(p)['observation_key'] for p in (self.root / name / 'ledger' / 'observations').glob('*.json')
                if read_json(p).get('raw_confirmed')}

    def test_parts_hold_every_confirmed_key_once_in_order_of_confirmation(self):
        self.size = 7
        state = self.root / 'state'
        sink = self.parts(state)
        report, _, _ = self.run_ingest('run', 4, confirmed=sink)
        self.assertEqual(report['result'], 'completed')
        found = self.read_parts(state)
        self.assertEqual([r['seq'] for r, _ in found], [1, 2, 3])
        self.assertEqual([len(p) for _, p in found], [7, 7, 6])
        self.assertEqual(sorted(p for _, pairs in found for p in pairs), self.all_pairs())
        record = found[0][0]
        self.assertEqual((record['target'], record['ingestion_run_id'], record['keys']), ('test', report['ingestion_run_id'], 7))
        self.assertEqual(sink.written, 3)

    def test_a_failed_run_parts_only_confirmed_keys_and_the_rerun_adds_the_rest_once(self):
        self.size = 4
        state = self.root / 'state'
        lock, calls = threading.Lock(), []

        def hook(stage):
            if stage == 'RAW_INSERTED_BEFORE_MARK':
                with lock:
                    calls.append(stage)
                    count = len(calls)
                if count % 3 == 0:
                    raise RuntimeError('interrupted between raw insert and mark')
        first, _, objects = self.run_ingest('resumed', 4, hook=hook, confirmed=self.parts(state))
        self.assertEqual(first['result'], 'partial')
        after_first = self.read_parts(state)
        keys_first = {k for _, pairs in after_first for _, k in pairs}
        self.assertEqual(keys_first, self.confirmed_keys('resumed'))  # the tail under size was flushed too
        self.assertEqual(len(keys_first), len(CODES) - first['failed'])
        again, _, _ = self.run_ingest('resumed', 4, objects=objects, confirmed=self.parts(state))
        self.assertEqual(again['result'], 'completed')
        found = self.read_parts(state)
        self.assertEqual(found[:len(after_first)], after_first)  # earlier parts are never rewritten
        self.assertEqual([r['seq'] for r, _ in found], list(range(1, len(found) + 1)))
        new = [pair for _, pairs in found[len(after_first):] for pair in pairs]
        self.assertEqual(len(new), first['failed'])  # reused keys are not parted again
        self.assertEqual(sorted(p for _, pairs in found for p in pairs), self.all_pairs())

    def test_an_observation_with_an_object_conflict_is_not_parted(self):
        self.size = 1000
        state = self.root / 'state'
        observations = list(rows(self.sealed / 'observations.jsonl'))
        key = next(i['object_key'] for r in observations for i in r['images'] if i.get('object_key'))
        hit = {r['observation_key'] for r in observations if any(i.get('object_key') == key for i in r['images'])}
        damaged = self.root / 'conflict' / 'objects' / key
        damaged.parent.mkdir(parents=True, exist_ok=True)
        damaged.write_bytes(b'not the sealed photo')
        report, _, _ = self.run_ingest('conflict', 4, confirmed=self.parts(state))
        self.assertGreater(report['object_conflicts'] + len(report['errors']), 0)
        parted = {k for _, pairs in self.read_parts(state) for _, k in pairs}
        self.assertTrue(hit)
        self.assertFalse(parted & hit)

    def test_an_aborted_run_flushes_its_confirmed_keys(self):
        self.size = 1000
        state = self.root / 'state'

        class Abort(BaseException):
            pass
        seen = []

        def hook(stage):
            if stage == 'IMAGES_RESOLVED':
                seen.append(stage)
                if len(seen) > 10:
                    raise Abort()
        with self.assertRaises(Abort):
            self.run_ingest('abort', 1, hook=hook, confirmed=self.parts(state))
        found = self.read_parts(state)
        keys = {k for _, pairs in found for _, k in pairs}
        self.assertEqual(keys, self.confirmed_keys('abort'))
        self.assertTrue(keys)

    def test_a_loaded_snapshot_gets_no_part(self):
        self.size = 5
        state = self.root / 'state'
        sid = read_json(self.sealed / 'snapshot.json')['snapshot_id']
        atomic_json(state / 'loaded' / (sid + '.json'), {'snapshot_id': sid})
        sink = self.parts(state)
        self.run_ingest('closed', 2, confirmed=sink)
        self.assertEqual((sink.closed, sink.written, self.read_parts(state)), (True, 0, []))

    def test_two_writers_on_one_state_never_reuse_a_number_or_part_a_key_twice(self):
        self.size = 2
        state = self.root / 'state'
        rows_ = list(rows(self.sealed / 'observations.jsonl'))[:5]
        first, second = self.parts(state), self.parts(state)  # both start from the same empty folder
        first.add(rows_[0]); first.add(rows_[1])  # part 1
        second.add(rows_[1]); second.add(rows_[2])  # rows_[1] is already parted by the first writer
        second.add(rows_[3]); second.add(rows_[4])
        second.flush()
        found = self.read_parts(state)
        self.assertEqual([r['seq'] for r, _ in found], list(range(1, len(found) + 1)))
        keys = [k for _, pairs in found for _, k in pairs]
        self.assertEqual(sorted(keys), sorted(r['observation_key'] for r in rows_))

    def test_a_flush_waits_for_another_writer_instead_of_failing(self):
        from pipeline_v2.legacy.files import lock
        self.size = 10
        state = self.root / 'state'
        sink = self.parts(state)
        sink.add(next(iter(rows(self.sealed / 'observations.jsonl'))))
        done = []
        with lock(state / 'confirmed.lock'):
            worker = threading.Thread(target=lambda: (sink.flush(), done.append(True)))
            worker.start()
            worker.join(0.3)
            self.assertEqual(done, [])  # still waiting while the other writer holds the lock
        worker.join(5)
        self.assertEqual((done, [r['seq'] for r, _ in self.read_parts(state)]), ([True], [1]))

    def test_a_damaged_part_stops_the_next_run_before_it_writes(self):
        self.size = 10
        state = self.root / 'state'
        self.run_ingest('run', 2, confirmed=self.parts(state))
        sid = read_json(self.sealed / 'snapshot.json')['snapshot_id']
        keys = state / 'confirmed' / sid / '000001.keys.json'
        keys.write_bytes(keys.read_bytes().replace(b']]', b'],["x","y"]]'))
        with self.assertRaises(PipelineError) as raised:
            self.parts(state)
        self.assertEqual(raised.exception.code, 'CONFIRMED_PART_INVALID')


class CliPartTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def run_cli(self, *argv, live=None):
        out = io.StringIO()
        with redirect_stdout(out):
            code = ingest_cli.main(list(argv), **({'live': live} if live else {}))
        return code, [json.loads(line) for line in out.getvalue().splitlines()]

    def test_ingest_writes_parts_from_the_options_file_and_none_after_loaded(self):
        (self.root / 'x').mkdir()
        source, media = fixture(self.root / 'x', codes=tuple(str(c) for c in range(11, 16)))
        snap = self.root / 'snap'
        self.assertEqual(self.run_cli('ingest-prepare', '--export-dir', str(source), '--output', str(snap),
                                      '--media-manifest', str(media))[0], 0)
        config = self.root / 'target.json'
        atomic_json(config, {'environment_id': 'test', 'mongo_database': 'test', 'image_bucket': 'images'})
        objects = FileObjects(self.root / 'objects')
        objects.preflight = lambda: None
        live = lambda settings, stack: (FileLedger(self.root / 'ledger', settings), objects)
        state = self.root / 'state'
        atomic_json(state / ingest_cli.OPTIONS_FILE, {'workers': 2, 'confirmed_batch': 2})
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(state), '--config', str(config), live=live)
        self.assertEqual((code, out[-1]['loaded'], out[-1]['confirmed_parts']),
                         (0, True, {'written': 3, 'last_seq': 3, 'closed': False}))
        sid = read_json(snap / 'snapshot.json')['snapshot_id']
        folder = state / 'confirmed' / sid
        pairs = [p for n in ('000001.json', '000002.json', '000003.json') for p in ingest_cli.read_part(folder, n)[1]]
        self.assertEqual(sorted(pairs), json.loads((state / 'loaded' / (sid + '.keys.json')).read_bytes()))
        # The loaded snapshot is closed: a repeated ingest writes no part.
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(state), '--config', str(config), live=live)
        self.assertEqual(out[-1]['confirmed_parts'], {'written': 0, 'last_seq': 3, 'closed': True})
        # The option overrides the file; 0 turns parts off.
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(self.root / 'off'),
                                 '--config', str(config), '--confirmed-batch', '0', live=live)
        self.assertNotIn('confirmed_parts', out[-1])
        self.assertFalse((self.root / 'off' / 'confirmed').exists())
        # A rehearsal never writes parts.
        code, out = self.run_cli('ingest-rehearse', '--snapshot', str(snap), '--state-dir', str(self.root / 'rehearse'))
        self.assertEqual(code, 0)
        self.assertFalse((self.root / 'rehearse' / 'confirmed').exists())

    def test_invalid_options_are_refused(self):
        for value in ({'workers': 0}, {'workers': '4'}, {'other': 1}, {'confirmed_batch': -1}, [1]):
            state = self.root / ('s%d' % abs(hash(json.dumps(value))))
            atomic_json(state / ingest_cli.OPTIONS_FILE, value)
            with self.subTest(value=value), self.assertRaises(PipelineError) as raised:
                ingest_cli.ingest_options(state)
            self.assertEqual(raised.exception.code, 'INGEST_OPTIONS_INVALID')


if __name__ == '__main__':
    unittest.main()

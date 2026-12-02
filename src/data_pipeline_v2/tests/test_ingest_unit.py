"""v2 copy of the crawl ingest: same raw identity as v1, no event publish, stored images proven at ingest."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ingest_fixture import fixture, write_rows
from pipeline_v2.legacy.config import Settings
from pipeline_v2.legacy.errors import PipelineError
from pipeline_v2.legacy.files import atomic_json, read_json, rows
from pipeline_v2.legacy.local import FileLedger, FileObjects
from pipeline_v2.legacy.objects import S3Objects
from pipeline_v2.legacy.runner import ingest
from pipeline_v2.legacy.snapshot import prepare, verify
from pipeline_v2.interfaces import ingest_cli

V1 = Path(__file__).resolve().parents[2] / 'data_pipeline'


def as_stored(manifest, change=None):
    """Rewrite downloaded media rows the way the collector records an earlier successful upload."""
    values = list(rows(manifest))
    for value in values:
        for image in value['images']:
            image.update(status='stored', local_path=None, filename=None, category_paths={},
                         checked_at='2026-10-29T10:00:00+09:00', run_id='crawl-run-2')
            if change:
                change(image)
    for path in manifest.parent.glob('categories/**/*.png'):
        path.unlink()
    write_rows(manifest, values)


class Missing(Exception):
    response = {'Error': {'Code': 'NoSuchKey'}}


class Garage:
    def __init__(self):
        self.values, self.calls = {}, []

    def get_object(self, Bucket, Key):
        self.calls.append(('GET', Key))
        if Key not in self.values:
            raise Missing()
        return {'Body': io.BytesIO(self.values[Key])}

    def put_object(self, **request):
        self.calls.append(('PUT', request['Key']))
        self.values[request['Key']] = request['Body']


class Base(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.settings = Settings('test', 'test', 'images')

    def seal(self, name, change=None, stored=True):
        (self.root / name).mkdir()
        source, media = fixture(self.root / name, codes=('11',))
        if stored:
            as_stored(media, change)
        prepare(source, self.root / name / 'snapshot', media)
        return self.root / name / 'snapshot'

    def ingest_with(self, sealed, objects, ledger='ledger', audit='audit', **kwargs):
        return ingest(sealed, self.settings, FileLedger(self.root / ledger, self.settings), objects,
                      self.root / audit, sleep=lambda _: None, **kwargs)


class V1IdentityTests(Base):
    def test_snapshot_rows_are_byte_identical_to_the_v1_prepare(self):
        sys.path.insert(0, str(V1))
        try:
            from product_pipeline.snapshot import prepare as v1_prepare
        except ImportError:
            self.skipTest('v1 package not importable')
        finally:
            sys.path.remove(str(V1))
        (self.root / 'x').mkdir()
        source, media = fixture(self.root / 'x', codes=('11', '12'))
        prepare(source, self.root / 'v2', media)
        v1_prepare(source, self.root / 'v1', media)
        self.assertEqual((self.root / 'v2/observations.jsonl').read_bytes(), (self.root / 'v1/observations.jsonl').read_bytes())


class EventDropTests(Base):
    def key(self, sealed):
        return next(rows(sealed / 'observations.jsonl'))['observation_key']

    def test_ingest_ends_at_raw_confirmed_and_keeps_the_registered_event_unsent(self):
        sealed = self.seal('a', stored=False)
        result = self.ingest_with(sealed, FileObjects(self.root / 'objects'))
        saved = FileLedger(self.root / 'ledger', self.settings).get(self.key(sealed))
        self.assertEqual(result['result'], 'completed')
        self.assertNotIn('events_sent', result)
        self.assertEqual((saved['stage'], saved['raw_confirmed'], saved.get('event_confirmed')), ('RAW_CONFIRMED', True, None))
        self.assertTrue(saved['event']['event_id'])  # registered for identity checks, never sent
        again = self.ingest_with(sealed, FileObjects(self.root / 'objects'))
        self.assertEqual((again['raw_created'], again['objects_written'], again['observations_reused']), (0, 0, 1))

    def test_v1_event_stages_are_reused_and_never_rewritten(self):
        sealed = self.seal('a', stored=False)
        ledger = FileLedger(self.root / 'ledger', self.settings)
        self.ingest_with(sealed, FileObjects(self.root / 'objects'))
        key = self.key(sealed)
        for stage in ('EVENT_PENDING', 'EVENT_UNKNOWN', 'EVENT_CONFIRMED'):
            row = ledger.get(key)
            row.update(stage=stage, last_error='PUBLISH_TIMEOUT')
            row.pop('raw_confirmed')  # old rows know raw confirmation only by their stage
            atomic_json(ledger._path(key), row)
            for repair in (False, True):
                result = self.ingest_with(sealed, FileObjects(self.root / 'objects'), repair_raw=repair)
                after = ledger.get(key)
                self.assertEqual((result['result'], after['stage'], after['last_error']), ('completed', stage, None))
                self.assertEqual(result['raw_created'], 0)


class StoredImageTests(Base):
    def test_stored_snapshot_has_the_same_observation_without_image_bytes(self):
        downloaded, stored = self.seal('a', stored=False), self.seal('b')
        self.assertEqual(list(rows(stored / 'observations.jsonl')), list(rows(downloaded / 'observations.jsonl')))
        self.assertEqual(list(stored.glob('images/**/*.png')), [])
        self.assertEqual(verify(stored)['verified_image_relations'], 2)

    def test_invalid_stored_metadata_is_rejected_at_prepare(self):
        changes = (lambda i: i.update(sha256='XYZ'), lambda i: i.update(bytes=0), lambda i: i.update(bytes=True),
                   lambda i: i.update(extension='jpeg'), lambda i: i.update(width=None),
                   lambda i: i.update(format=None, extension=None), lambda i: i.update(format=['PNG']))
        for number, change in enumerate(changes):
            with self.assertRaises(PipelineError) as caught:
                self.seal(f'bad{number}', change)
            self.assertEqual(caught.exception.code, 'INVALID_STORED_IMAGE')

    def test_ingest_proves_the_stored_object_and_never_writes(self):
        objects = FileObjects(self.root / 'objects')
        self.assertEqual(self.ingest_with(self.seal('a', stored=False), objects)['objects_written'], 1)
        objects.ensure = lambda *_: (_ for _ in ()).throw(AssertionError('local bytes read'))
        result = self.ingest_with(self.seal('b'), objects, ledger='ledger2', audit='audit2')
        self.assertEqual((result['result'], result['objects_written'], result['image_relations_available']), ('completed', 0, 2))

    def test_missing_or_different_object_leaves_the_slot_failed_with_a_reason(self):
        sealed = self.seal('a')
        key = next(rows(sealed / 'observations.jsonl'))['images'][0]['object_key']
        objects = FileObjects(self.root / 'objects')
        target = self.root / 'objects' / key
        target.parent.mkdir(parents=True)
        target.write_bytes(b'other bytes')
        result = self.ingest_with(sealed, objects)
        self.assertEqual((result['result'], result['image_relations_unavailable']), ('partial', 2))
        codes = sorted(json.loads(p.read_text(encoding='utf-8'))['error_code']
                       for p in (self.root / 'audit').rglob('image_errors/*.json'))
        self.assertEqual(codes, ['OBJECT_CONTENT_CONFLICT'] * 2)  # one record per slot
        target.unlink()
        self.assertEqual(self.ingest_with(sealed, objects)['result'], 'partial')
        codes = {json.loads(p.read_text(encoding='utf-8'))['error_code']
                 for p in (self.root / 'audit').rglob('image_errors/*.json')}
        self.assertIn('OBJECT_NOT_STORED', codes)


class S3StoredTests(unittest.TestCase):
    def setUp(self):
        self.data = b'gallery bytes'
        self.sha = hashlib.sha256(self.data).hexdigest()
        self.key = f'images/sha256/{self.sha[:2]}/{self.sha}.png'
        self.client = Garage()
        self.store = S3Objects('pj3-data', client=self.client, profile='garage_v241')

    def code(self, *args):
        with self.assertRaises(PipelineError) as caught:
            self.store.verify_stored(*args)
        return caught.exception.code

    def test_full_sha256_read_back_without_any_write(self):
        self.client.values[self.key] = self.data
        self.assertIs(self.store.verify_stored(self.key, self.sha, len(self.data)), False)
        self.assertEqual([c[0] for c in self.client.calls], ['GET'])

    def test_missing_different_or_unsafe_key_is_reported_not_written(self):
        self.assertEqual(self.code(self.key, self.sha, len(self.data)), 'OBJECT_NOT_STORED')
        self.client.values[self.key] = b'other bytes!!'
        self.assertEqual(self.code(self.key, self.sha, len(self.data)), 'OBJECT_CONTENT_CONFLICT')
        self.assertEqual(self.code('images/other.png', self.sha, len(self.data)), 'OBJECT_KEY_CONTENT_MISMATCH')
        self.assertNotIn('PUT', [c[0] for c in self.client.calls])


class CliTests(Base):
    def run_cli(self, *argv, live=None):
        out = io.StringIO()
        with redirect_stdout(out):
            code = ingest_cli.main(list(argv), **({'live': live} if live else {}))
        return code, [json.loads(line) for line in out.getvalue().splitlines()]

    def test_prepare_plan_rehearse_and_live_ingest_through_fakes(self):
        (self.root / 'x').mkdir()
        source, media = fixture(self.root / 'x', codes=('11',))
        sealed = self.root / 'snap'
        code, out = self.run_cli('ingest-prepare', '--export-dir', str(source), '--output', str(sealed), '--media-manifest', str(media))
        self.assertEqual((code, out[-1]['result']), (0, 'prepared'))
        code, out = self.run_cli('ingest-plan', '--snapshot', str(sealed))
        self.assertEqual((code, out[-1]['verified_image_relations'], out[-1]['external_writes']), (0, 2, 0))
        code, out = self.run_cli('ingest-rehearse', '--snapshot', str(sealed), '--state-dir', str(self.root / 'rehearse'))
        self.assertEqual((code, out[-1]['mode'], out[-1]['result'], out[-1]['loaded']), (0, 'rehearse', 'completed', False))
        config = self.root / 'target.json'
        atomic_json(config, {'environment_id': 'test', 'mongo_database': 'test', 'image_bucket': 'images'})
        opened = []
        objects = FileObjects(self.root / 'objects')
        objects.preflight = lambda: opened.append('preflight')
        def live(settings, stack):
            opened.append(settings.fingerprint)
            return FileLedger(self.root / 'live-ledger', settings), objects
        code, out = self.run_cli('ingest', '--snapshot', str(sealed), '--state-dir', str(self.root / 'live'),
                                 '--config', str(config), live=live)
        self.assertEqual((code, out[-1]['mode'], out[-1]['result']), (0, 'ingest', 'completed'))
        self.assertEqual((out[-1]['loaded'], out[-1]['target']), (True, 'test'))
        self.assertEqual(out[-1]['snapshot_id'], read_json(sealed / 'snapshot.json')['snapshot_id'])
        self.assertEqual(opened, [Settings.load(config).fingerprint, 'preflight'])
        # The same state directory refuses another mode or target.
        code, out = self.run_cli('ingest-rehearse', '--snapshot', str(sealed), '--state-dir', str(self.root / 'live'))
        self.assertEqual((code, out[-1]['error_code']), (2, 'STATE_TARGET_OR_MODE_MISMATCH'))

    def test_bad_snapshot_fails_before_any_connection_and_hides_sdk_text(self):
        (self.root / 'empty').mkdir()
        def live(settings, stack):
            raise AssertionError('connected before verify')
        code, out = self.run_cli('ingest', '--snapshot', str(self.root / 'empty'), '--state-dir', str(self.root / 's'),
                                 '--config', str(self.root / 'missing.json'), live=live)
        self.assertEqual(code, 2)
        self.assertEqual(set(out[-1]), {'result', 'error_code'})
        def broken(settings, stack):
            raise RuntimeError('mongodb://user:secret@host')
        atomic_json(self.root / 'target.json', {'environment_id': 'test', 'mongo_database': 'test', 'image_bucket': 'images'})
        code, out = self.run_cli('ingest-preflight', '--config', str(self.root / 'target.json'), live=broken)
        self.assertEqual((code, out[-1]), (2, {'result': 'failed', 'error_code': 'RuntimeError'}))

    def prepare_cli(self, name, change=None, *extra, media=True):
        (self.root / name).mkdir()
        source, manifest = fixture(self.root / name, codes=('11',))
        if change:
            change(source, manifest)
        argv = ['ingest-prepare', '--export-dir', str(source), '--output', str(self.root / name / 'snap')]
        return self.run_cli(*argv, *(['--media-manifest', str(manifest)] if media else []), *extra)

    def test_prepare_refuses_a_run_that_did_not_finish(self):
        def edit(file, **values):
            def change(source, manifest):
                path = (manifest.parent if file == 'download_report.json' else source) / file
                atomic_json(path, {**read_json(path), **values})
            return change
        def remove(file):
            return lambda source, manifest: ((manifest.parent if file == 'download_report.json' else source) / file).unlink()
        cases = [('report', edit('run_report.json', result='interrupted'), 'RUN_NOT_COMPLETED'),
                 ('quality', edit('run_report.json', result='quality_failed'), 'RUN_NOT_COMPLETED'),
                 ('state', edit('checkpoint_state.json', status='failed'), 'RUN_NOT_COMPLETED'),
                 ('job', edit('checkpoint_state.json', job_id='other-run'), 'RUN_JOB_MISMATCH'),
                 ('rjob', edit('run_report.json', job_id='other-run'), 'RUN_JOB_MISMATCH'),
                 ('config', remove('run_config.json'), 'RUN_CONFIG_MISSING'),
                 ('nostate', remove('checkpoint_state.json'), 'RUN_STATE_MISSING'),
                 ('active', edit('download_report.json', finished_at=None), 'MEDIA_REPORT_INCOMPLETE'),
                 ('nomedia', remove('download_report.json'), 'MEDIA_REPORT_INCOMPLETE')]
        for name, change, expected in cases:
            code, out = self.prepare_cli(name, change)
            self.assertEqual((name, code, out[-1].get('error_code')), (name, 2, expected))
            self.assertFalse((self.root / name / 'snap').exists())
        # Manual recovery may still seal an interrupted run, and says so.
        code, out = self.prepare_cli('recover', edit('run_report.json', result='interrupted'), '--allow-incomplete')
        self.assertEqual((code, out[-1]['result'], out[-1]['incomplete_allowed'], out[-1]['job_id']), (0, 'prepared', True, None))
        code, out = self.prepare_cli('done')
        self.assertEqual((code, out[-1]['job_id'], out[-1]['incomplete_allowed']), (0, 'fixed-collection-run', False))
        # Without photos no download report is required.
        code, out = self.prepare_cli('plain', remove('download_report.json'), media=False)
        self.assertEqual((code, out[-1]['result']), (0, 'prepared'))

    def test_loaded_needs_every_raw_and_no_damaged_object(self):
        base = dict(result='partial', failed=0, errors=[], raw_confirmed=2, products=2, object_conflicts=0,
                    image_relations_unavailable=3)
        self.assertTrue(ingest_cli.loaded(base, 'ingest', True))
        self.assertFalse(ingest_cli.loaded(base, 'rehearse', True))
        self.assertFalse(ingest_cli.loaded(base, 'ingest', False))
        for change in (dict(failed=1), dict(errors=['x']), dict(raw_confirmed=1), dict(object_conflicts=1),
                       dict(result='failed')):
            self.assertFalse(ingest_cli.loaded({**base, **change}, 'ingest', True), change)

    def test_a_snapshot_sealed_with_allow_incomplete_is_never_loaded(self):
        config = self.root / 'target.json'
        atomic_json(config, {'environment_id': 'test', 'mongo_database': 'test', 'image_bucket': 'images'})
        objects = FileObjects(self.root / 'objects')
        objects.preflight = lambda: None
        live = lambda settings, stack: (FileLedger(self.root / 'live-ledger', settings), objects)
        def interrupted(source, manifest):
            atomic_json(source / 'run_report.json', {**read_json(source / 'run_report.json'), 'result': 'interrupted'})
        self.prepare_cli('recover', interrupted, '--allow-incomplete')
        snap = self.root / 'recover' / 'snap'
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(self.root / 'live1'),
                                 '--config', str(config), live=live)
        self.assertEqual((code, out[-1]['result'], out[-1]['loaded']), (0, 'completed', False))
        self.assertFalse(ingest_cli.run_checked(snap))
        self.prepare_cli('done')
        self.assertTrue(ingest_cli.run_checked(self.root / 'done' / 'snap'))
        # A check copied from another snapshot does not vouch for this one.
        atomic_json(snap / ingest_cli.RUN_CHECK, read_json(self.root / 'done' / 'snap' / ingest_cli.RUN_CHECK))
        self.assertEqual(read_json(snap / 'snapshot.json')['snapshot_id'] == read_json(self.root / 'done' / 'snap' / 'snapshot.json')['snapshot_id'],
                         ingest_cli.run_checked(snap))

    def test_a_damaged_stored_object_is_counted_and_blocks_loaded(self):
        sealed = self.seal('a')
        key = next(rows(sealed / 'observations.jsonl'))['images'][0]['object_key']
        target = self.root / 'objects' / key
        target.parent.mkdir(parents=True)
        target.write_bytes(b'other bytes')
        result = self.ingest_with(sealed, FileObjects(self.root / 'objects'))
        self.assertEqual((result['object_conflicts'], ingest_cli.loaded(result, 'ingest', True)), (2, False))
        target.unlink()
        result = self.ingest_with(sealed, FileObjects(self.root / 'objects'), audit='audit2')
        # A missing object only fails the slot; the run is still loaded and the photo comes again later.
        self.assertEqual((result['object_conflicts'], result['result'], ingest_cli.loaded(result, 'ingest', True)), (0, 'partial', True))

    def test_a_loaded_ingest_queues_its_keys_for_the_publish_tick_once(self):
        config = self.root / 'target.json'
        atomic_json(config, {'environment_id': 'test', 'mongo_database': 'test', 'image_bucket': 'images'})
        objects = FileObjects(self.root / 'objects')
        objects.preflight = lambda: None
        live = lambda settings, stack: (FileLedger(self.root / 'live-ledger', settings), objects)
        self.prepare_cli('done')
        snap, state = self.root / 'done' / 'snap', self.root / 'live'
        sid = read_json(snap / 'snapshot.json')['snapshot_id']
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(state), '--config', str(config), live=live)
        self.assertEqual((code, out[-1]['loaded']), (0, True))
        record = read_json(state / 'loaded' / (sid + '.json'))
        keys = (state / 'loaded' / (sid + '.keys.json')).read_bytes()
        expected = sorted([str(r['raw']['product_id']), r['observation_key']] for r in rows(snap / 'observations.jsonl'))
        self.assertEqual(json.loads(keys), expected)
        self.assertEqual((record['snapshot_id'], record['target'], record['keys'], record['products']),
                         (sid, 'test', len(expected), out[-1]['products']))
        self.assertEqual(record['keys_sha256'], hashlib.sha256(keys).hexdigest())
        # Ingesting the same snapshot again keeps the first record (its place in the queue).
        code, out = self.run_cli('ingest', '--snapshot', str(snap), '--state-dir', str(state), '--config', str(config), live=live)
        self.assertEqual((code, out[-1]['loaded']), (0, True))
        self.assertEqual(read_json(state / 'loaded' / (sid + '.json')), record)
        # A rehearsal or a run sealed with --allow-incomplete is never queued.
        self.run_cli('ingest-rehearse', '--snapshot', str(snap), '--state-dir', str(self.root / 'rehearse'))
        self.assertFalse((self.root / 'rehearse' / 'loaded').exists())
        def interrupted(source, manifest):
            atomic_json(source / 'run_report.json', {**read_json(source / 'run_report.json'), 'result': 'interrupted'})
        self.prepare_cli('recover', interrupted, '--allow-incomplete')
        self.run_cli('ingest', '--snapshot', str(self.root / 'recover' / 'snap'), '--state-dir', str(self.root / 'live2'),
                     '--config', str(config), live=live)
        self.assertFalse((self.root / 'live2' / 'loaded').exists())

    def test_main_cli_routes_ingest_commands(self):
        from pipeline_v2.interfaces import cli
        (self.root / 'x').mkdir()
        source, media = fixture(self.root / 'x', codes=('11',))
        with redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(['ingest-prepare', '--export-dir', str(source), '--output', str(self.root / 'snap'),
                                       '--media-manifest', str(media)]), 0)
        self.assertTrue((self.root / 'snap' / 'snapshot.json').exists())


if __name__ == '__main__':
    unittest.main()

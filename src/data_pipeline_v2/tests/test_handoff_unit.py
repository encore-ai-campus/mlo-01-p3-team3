"""Crawl run handoff (nifi-01 tick) and run ownership while sealing. Transport and the Master are fakes."""
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

from ingest_fixture import fixture
from pipeline_v2.legacy.errors import PipelineError
from pipeline_v2.legacy.files import atomic_json, lock, read_json
from pipeline_v2.legacy.local import FileLedger, FileObjects
from pipeline_v2.interfaces import handoff_cli, ingest_cli

JOB = 'fixed-collection-run'


class RunLockTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.run, self.media = fixture(self.root, codes=('11',))

    def code(self, call):
        with self.assertRaises(PipelineError) as caught:
            call()
        return caught.exception.code

    def test_a_run_still_owned_by_the_collector_or_image_step_is_refused(self):
        for held in (self.run / 'writer.lock', self.media.parent / '.image-download.lock'):
            with lock(held):
                self.assertEqual(self.code(lambda: ingest_cli.prepare_run(self.run, self.root / 'snap', self.media)), 'RUN_LOCKED')
            self.assertFalse((self.root / 'snap').exists())

    def test_prepare_holds_the_run_until_the_snapshot_is_sealed(self):
        real, seen = ingest_cli.prepare, []
        def sealing(*args, **kwargs):
            # While sealing, a collector resume, an image step or a prune cannot take the run.
            for path in (self.run / 'writer.lock', self.media.parent / '.image-download.lock'):
                seen.append(self.code(lambda: lock(path).__enter__()))
            return real(*args, **kwargs)
        with mock.patch.object(ingest_cli, 'prepare', sealing):
            job, result = ingest_cli.prepare_run(self.run, self.root / 'snap', self.media)
        self.assertEqual((job, seen), (JOB, ['WRITER_ACTIVE', 'WRITER_ACTIVE']))
        self.assertEqual(read_json(self.root / 'snap' / ingest_cli.RUN_CHECK)['snapshot_id'], result['snapshot_id'])
        with lock(self.run / 'writer.lock'):
            pass  # released after sealing


class Master:
    """Records commands; the remote call runs the real ingest CLI on the sent snapshot with fakes."""
    def __init__(self, root, environment='prod-a', transfer_code=0, remote=None):
        self.root, self.environment, self.transfer_code, self.remote, self.calls = root, environment, transfer_code, remote, []

    def __call__(self, argv, timeout):
        self.calls.append(argv)
        if argv[0] == 'rsync':
            return self.transfer_code, ''
        if self.remote is not None:
            return self.remote(argv)
        snapshot = Path(argv[-1])
        config = self.root / 'target.json'
        atomic_json(config, {'environment_id': self.environment, 'mongo_database': 'test', 'image_bucket': 'images'})
        objects = FileObjects(self.root / 'objects')
        objects.preflight = lambda: None
        live = lambda settings, stack: (FileLedger(self.root / 'ledger', settings), objects)
        out = io.StringIO()
        with redirect_stdout(out):
            ingest_cli.main(['ingest-plan', '--snapshot', str(snapshot)])
            code = ingest_cli.main(['ingest', '--snapshot', str(snapshot), '--state-dir', str(self.root / 'state'),
                                    '--config', str(config)], live=live)
        return code, out.getvalue()


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.runs = self.root / 'runs'
        (self.runs / 'handoff').mkdir(parents=True)
        self.run, self.media = self.add_run('run1')
        self.config = dict(runs_root=str(self.runs), work_dir=str(self.root / 'work'),
                           transfer=['rsync', '-a', '{snapshot}/', 'master:{snapshot_id}/'],
                           remote_ingest=['ssh', 'master', 'ingest', '{job_id}', '{snapshot}'],
                           production_environments=['prod-a'], max_attempts=2)

    def add_run(self, name, job=JOB):
        (self.runs / name).mkdir()
        run, media = fixture(self.runs / name, codes=('11',))
        self.add_run_handoff(name, job)
        return run, media

    def add_run_handoff(self, name, job=JOB):
        atomic_json(self.runs / 'handoff' / f'{job}.json', dict(
            schema_version=1, job_id=job, run_dir=f'{name}/export', media_manifest='media/products_with_local_images.jsonl',
            created_at='2026-10-30T00:00:00Z', checks={}, crawler_commit='abc', options={}))

    def tick(self, master, **config):
        return handoff_cli.Handoff(dict(handoff_cli.load_config_dict(self.config), **config), master, host='nifi-01').tick()

    def queue(self):
        return sorted(p.name for p in (self.runs / 'handoff').iterdir() if not p.name.startswith('.'))

    def test_a_loaded_production_ingest_writes_the_permit_and_cleans_up(self):
        master = Master(self.root / 'master')
        result = self.tick(master)
        self.assertEqual((result['result'], result['jobs'][0]['status']), ('done', 'LOADED'))
        permit = read_json(self.run / handoff_cli.MARKER)
        self.assertEqual(set(permit), {'schema_version', 'job_id', 'snapshot_id', 'inputs', 'ingestion_run_id', 'target', 'environment_id',
                                       'loaded_at', 'result', 'products', 'raw_confirmed', 'failed',
                                       'image_relations_unavailable', 'gallery_missing'})
        self.assertEqual((permit['job_id'], permit['target'], permit['environment_id'], permit['raw_confirmed']),
                         (JOB, 'production', 'prod-a', 1))
        self.assertEqual(self.queue(), [])
        self.assertFalse((self.root / 'work' / JOB).exists())
        self.assertEqual(master.calls[0][2:], [str((self.root / 'work' / JOB).resolve()) + '/', 'master:' + permit['snapshot_id'] + '/'])

    def test_a_non_production_target_never_writes_the_permit_and_retries_are_bounded(self):
        master = Master(self.root / 'master', environment='validation')
        first = self.tick(master)
        self.assertEqual((first['result'], first['jobs'][0]['error_code'], first['jobs'][0]['retry']),
                         ('failed', 'NOT_PRODUCTION_TARGET', True))
        self.assertFalse((self.run / handoff_cli.MARKER).exists())
        self.assertEqual(self.queue(), [f'{JOB}.failed', f'{JOB}.json'])
        self.assertEqual(self.tick(master)['jobs'][0]['retry'], False)
        calls = len(master.calls)
        exhausted = self.tick(master)
        self.assertEqual((exhausted['result'], exhausted['jobs'][0]['status']), ('failed', 'EXHAUSTED'))
        self.assertEqual(len(master.calls), calls)  # nothing more is sent until an operator resets it
        self.assertEqual(read_json(self.runs / 'handoff' / f'{JOB}.failed')['attempts'], 2)

    def test_transport_and_remote_failures_are_recorded_without_the_permit(self):
        self.assertEqual(self.tick(Master(self.root / 'm1', transfer_code=12))['jobs'][0]['error_code'], 'TRANSFER_FAILED')
        failed = lambda argv: (2, '{"result": "failed", "error_code": "WRITER_ACTIVE"}\n')
        self.assertEqual(self.tick(Master(self.root / 'm2', remote=failed), max_attempts=3)['jobs'][0]['error_code'],
                         'REMOTE_WRITER_ACTIVE')
        other = lambda argv: (0, json.dumps(dict(mode='ingest', loaded=True, target='prod-a', snapshot_id='x')) + '\n')
        self.assertEqual(self.tick(Master(self.root / 'm3', remote=other), max_attempts=4)['jobs'][0]['error_code'],
                         'REMOTE_SNAPSHOT_MISMATCH')
        self.assertFalse((self.run / handoff_cli.MARKER).exists())
        self.assertEqual(read_json(self.runs / 'handoff' / f'{JOB}.failed')['attempts'], 3)

    def test_a_dead_ticks_claim_is_one_attempt_and_a_live_claim_is_left_alone(self):
        claimed = self.runs / 'handoff' / f'{JOB}.claimed'
        atomic_json(claimed, dict(job_id=JOB, pid=os.getpid(), host='nifi-01', heartbeat='2026-10-30T00:00:00Z'))
        self.assertEqual(self.tick(Master(self.root / 'm'))['result'], 'idle')
        atomic_json(claimed, dict(job_id=JOB, pid=2 ** 22 + 12345, host='nifi-01', heartbeat='2026-10-30T00:00:00Z'))
        result = self.tick(Master(self.root / 'm'))
        self.assertEqual(result['jobs'][0]['status'], 'LOADED')
        self.assertTrue((self.run / handoff_cli.MARKER).is_file())

    def test_a_run_held_by_another_owner_waits_without_spending_an_attempt(self):
        with lock(self.run / 'writer.lock'):
            result = self.tick(Master(self.root / 'm'))
        self.assertEqual((result['result'], result['jobs'][0]['status']), ('waiting', 'WAIT_LOCKED'))
        self.assertEqual(self.queue(), [f'{JOB}.json'])

    def test_one_tick_at_a_time_and_at_most_max_jobs(self):
        with lock(self.runs / 'handoff' / '.handoff.lock'):
            self.assertEqual(self.tick(Master(self.root / 'm'))['result'], 'busy')
        self.add_run('run2', job='zz-second-run')
        result = self.tick(Master(self.root / 'm'))
        self.assertEqual([j['job_id'] for j in result['jobs']], [JOB])
        self.assertEqual(self.queue(), ['zz-second-run.json'])

    def test_an_earlier_permit_only_cleans_up(self):
        inputs = handoff_cli.current_inputs(self.run, self.media)
        atomic_json(self.run / handoff_cli.MARKER, dict(job_id=JOB, inputs=inputs))
        master = Master(self.root / 'm')
        self.assertEqual(self.tick(master)['jobs'][0]['status'], 'ALREADY_LOADED')
        self.assertEqual((master.calls, self.queue()), ([], []))

    def test_a_run_changed_after_its_permit_is_handed_off_again_and_reloaded(self):
        self.tick(Master(self.root / 'm'))
        old = read_json(self.run / handoff_cli.MARKER)
        with self.media.open('a', encoding='utf-8') as stream:
            stream.write('\n')  # e.g. an image retry after the permit
        self.add_run_handoff('run1')
        master = Master(self.root / 'm2')
        self.assertEqual(self.tick(master)['jobs'][0]['status'], 'LOADED')
        self.assertEqual(len(master.calls), 2)
        new = read_json(self.run / handoff_cli.MARKER)
        self.assertNotEqual(new['inputs'], old['inputs'])
        self.assertEqual(new['inputs'], handoff_cli.current_inputs(self.run, self.media))

    def test_a_handoff_outside_the_runs_root_or_for_another_run_fails(self):
        doc = self.runs / 'handoff' / f'{JOB}.json'
        atomic_json(doc, {**read_json(doc), 'run_dir': '../elsewhere'})
        self.assertEqual(self.tick(Master(self.root / 'm'))['jobs'][0]['error_code'], 'UNSAFE_RELATIVE_PATH')
        (self.runs / 'handoff' / f'{JOB}.failed').unlink()
        atomic_json(doc, {**read_json(doc), 'run_dir': 'run1/export', 'job_id': 'other'})
        self.assertEqual(self.tick(Master(self.root / 'm'))['jobs'][0]['error_code'], 'HANDOFF_INVALID')

    def test_a_run_changed_while_its_snapshot_was_ingested_gets_no_permit(self):
        master = Master(self.root / 'm')
        def resumed(argv):
            master.remote = None
            out = master(argv, 0)
            with (self.run / 'products.jsonl').open('a', encoding='utf-8') as stream:
                stream.write('\n')  # e.g. a resume or retry rewrote the run meanwhile
            return out
        master.remote = resumed
        result = self.tick(master)
        self.assertEqual(result['jobs'][0]['error_code'], 'RUN_CHANGED_AFTER_SEAL')
        self.assertFalse((self.run / handoff_cli.MARKER).exists())
        self.assertEqual(self.queue(), [f'{JOB}.failed', f'{JOB}.json'])

    def test_a_work_directory_overlapping_the_runs_is_refused(self):
        for work in (self.runs, self.runs / 'work', self.root):
            with self.assertRaises(PipelineError) as caught:
                self.tick(Master(self.root / 'm'), work_dir=str(work))
            self.assertEqual(caught.exception.code, 'HANDOFF_WORK_NOT_SEPARATE')
        self.assertTrue(self.run.is_dir())

    def test_cli_routes_and_reports(self):
        from pipeline_v2.interfaces.cli import main
        atomic_json(self.root / 'handoff.json', self.config)
        out = io.StringIO()
        with redirect_stdout(out), mock.patch.object(handoff_cli, 'run_command', Master(self.root / 'm')):
            code = main(['ingest-handoff', '--config', str(self.root / 'handoff.json')])
        self.assertEqual((code, json.loads(out.getvalue().splitlines()[-1])['result']), (0, 'done'))


if __name__ == '__main__':
    unittest.main()

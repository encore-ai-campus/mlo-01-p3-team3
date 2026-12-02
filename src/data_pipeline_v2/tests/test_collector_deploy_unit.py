"""Collector install and policy-4 transition (deploy/collector/collector_deploy.py). Temporary folders, a fake
launcher run and a fake NiFi REST; no venv, pip, server or network."""
import copy
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'deploy' / 'collector' / 'collector_deploy.py'
spec = importlib.util.spec_from_file_location('collector_deploy', SCRIPT)
cd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cd)

EXAMPLE = {
    'contract_version': 2, 'enabled': False, 'source': '<release>', 'source_commit': '<commit>', 'python': '<py>',
    'categories': '<categories>', 'pagination_template': '<template>', 'output': '<runs>', 'workers': 3,
    'listing_interval': 0, 'interval': 1, 'image_overlap': 'on', 'detail_refresh': 'all', 'refresh_sample': 1000,
    'image_store_config': None, 'quality_gate': 'warn', 'prune_keep': 2, 'prune_abandoned': False,
    'handoff_since': '2026-11-01T00:00:00+00:00', 'schedule': {'period_days': 7, 'rest_hours': 24, 'max_run_days': 10},
    'disk': {'new_run_free_gb': 12, 'resume_free_gb': 6}, 'backoff_hours': {'blocked': [6, 24, 24], 'retry': 1},
}
V1_LAUNCHER = b'# v1 launcher\n'
V2_LAUNCHER = b'# v2 launcher\n'


def archive(path, members):
    with tarfile.open(path, 'w') as tar:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            if data is None:
                info.type = tarfile.DIRTYPE
                tar.addfile(info)
            elif isinstance(data, tuple):
                info.type, info.linkname = data
                tar.addfile(info)
            else:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def release_members(prefix='commerce_crawler'):
    return {prefix: None, prefix + '/deploy/collector_launcher.py': V2_LAUNCHER,
            prefix + '/deploy/collector-control.example.json': json.dumps(EXAMPLE).encode(),
            prefix + '/config/danawa_categories_71.json': b'[]', prefix + '/requirements-collector.txt': b''}


class FakeLauncher:
    """Answers like product_collector.launcher: one JSON line, --check and status."""

    def __init__(self):
        self.calls, self.check, self.status = [], 'CONFIGURED', {'status': 'OK', 'hold': True,
                                                                  'supervisor_alive': False, 'collector_alive': False}

    def __call__(self, args, timeout=120):
        self.calls.append(list(args))
        if '--check' in args:
            return (0 if self.check == 'CONFIGURED' else 3), json.dumps({'command': 'check', 'status': self.check})
        if 'status' in args:
            return 0, json.dumps(self.status)
        return 0, ''


class FakeNifi:
    """The NiFi REST as the v1 registration saw it: one group, one processor, revisions on PUT."""

    def __init__(self, command, arguments, period='1440 min', state='STOPPED'):
        self.processor = {'revision': {'version': 7}, 'status': {'aggregateSnapshot': {'activeThreadCount': 0}},
                          'component': {'id': 'p1', 'name': 'danawa-collector-manual-enable-required', 'state': state,
                                        'validationStatus': 'VALID', 'config': {
                                            'schedulingPeriod': period, 'properties': {
                                                'Command': command, 'Command Arguments': arguments}}}}
        self.puts, self.bump_before_put = [], False

    def request(self, method, path, body=None):
        if path == '/flow/about':
            return {'about': {'version': '2.12.0'}}
        if path == '/flow/process-groups/root':
            return {'processGroupFlow': {'id': 'root'}}
        if path == '/process-groups/root/process-groups':
            return {'processGroups': [{'component': {'id': 'g1', 'name': 'danawa-collector'}}]}
        if path == '/process-groups/g1/processors':
            return {'processors': [copy.deepcopy(self.processor)]}
        if method == 'GET' and path == '/processors/' + self.processor['component']['id']:
            return copy.deepcopy(self.processor)
        if method == 'PUT':
            if self.bump_before_put:
                self.processor['revision']['version'] += 1
            if body['revision']['version'] != self.processor['revision']['version']:
                raise cd.Refused('NIFI_REVISION_CONFLICT')
            self.puts.append((path, body))
            self.processor['revision']['version'] += 1
            component = self.processor['component']
            if path.endswith('/run-status'):
                component['state'] = body['state']
            else:
                component['config']['schedulingPeriod'] = body['component']['config']['schedulingPeriod']
                component['config']['properties'].update(body['component']['config']['properties'])
            return copy.deepcopy(self.processor)
        raise AssertionError((method, path))


class Base(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        self.paths = cd.Paths(root=self.tmp / 'collector', opt=self.tmp / 'opt', archive=self.tmp / 'source.tar')
        self.launcher = FakeLauncher()
        self.fake = FakeNifi(str(self.paths.root / 'venv/bin/python'), str(self.paths.launcher))
        self.deploy = cd.Deploy(self.paths, run=self.launcher, nifi=cd.Nifi(request=self.fake.request))

    def refused(self, call):
        with self.assertRaises(cd.Refused) as caught:
            call()
        return caught.exception.args[0]

    def install(self, prefix='commerce_crawler', members=None):
        template = self.paths.config / 'danawa_pagination.local.json'
        if not template.exists() and (cd.read(self.paths.control) or {}).get('pagination_template') is None:
            template.parent.mkdir(parents=True, exist_ok=True)
            template.write_text('{}')
        sha = archive(self.paths.archive, members or release_members(prefix))
        return self.deploy.install(sha, 'abc1234', prefix=prefix, handoff_since='2026-10-30T00:00:00+00:00')

    def write_v1(self):
        control = dict(contract_version=1, enabled=True, source='/old', source_commit='old', python='/py',
                       categories='/old/c.json', pagination_template=str(self.paths.config / 'p.json'),
                       output=str(self.paths.root / 'runs'), workers=4, listing_interval=0, interval=2)
        cd.write_json(self.paths.control, control)
        cd.atomic_write(self.paths.launcher, V1_LAUNCHER, 0o755)
        (self.paths.config / 'p.json').write_text('{}')
        return control

    def staged_v1(self):
        v1 = self.write_v1()
        self.assertEqual(self.install()['status'], 'TRANSITION_PENDING')
        return v1


class ArchiveTests(Base):
    def test_members_outside_the_prefix_parent_paths_and_links_are_refused(self):
        bad = [{'other/x.py': b''}, {'commerce_crawler/../x.py': b''}, {'/etc/x': b''},
               {'commerce_crawler/l': (tarfile.SYMTYPE, '/etc/passwd')},
               {'commerce_crawler/h': (tarfile.LNKTYPE, 'commerce_crawler/x')},
               {'commerce_crawlerX/x.py': b''}]
        for members in bad:
            with self.subTest(members=list(members)):
                with tarfile.open(fileobj=io.BytesIO(self._tar(members))) as tar:
                    self.assertEqual(self.refused(lambda: cd.check_archive(tar, 'commerce_crawler')),
                                     'ARCHIVE_PATH_INVALID')

    def _tar(self, members):
        path = self.tmp / 'probe.tar'
        archive(path, members)
        return path.read_bytes()

    def test_prefix_must_be_one_plain_folder_name(self):
        for prefix in ('', '../x', '/abs', 'a/b', 'C:x'):
            with self.subTest(prefix=prefix):
                self.assertEqual(self.refused(lambda: cd.check_prefix(prefix)), 'ARCHIVE_PREFIX_INVALID')
        cd.check_prefix('commerce_crawler')

    def test_hash_mismatch_is_refused_before_extracting(self):
        archive(self.paths.archive, release_members())
        self.assertEqual(self.refused(lambda: self.deploy.install('0' * 64, 'c')), 'ARCHIVE_HASH_MISMATCH')
        self.assertFalse(self.paths.releases.exists())

    def test_a_configured_prefix_is_used(self):
        result = self.install(prefix='crawler_src')
        self.assertTrue(result['source'].endswith('crawler_src'))


class ControlTests(unittest.TestCase):
    def test_the_crawler_example_shape_is_accepted(self):
        self.assertIsNone(cd.control_problem(dict(EXAMPLE)))

    def test_v1_and_broken_controls_are_rejected(self):
        v1 = dict(contract_version=1, enabled=False, source='s')
        cases = {
            'CONTROL_VERSION_1': v1,
            'CONTROL_KEY_workers': {**EXAMPLE, 'workers': True},
            'CONTROL_KEY_schedule': {**EXAMPLE, 'schedule': None},
            'CONTROL_KEY_image_store_config': {k: v for k, v in EXAMPLE.items() if k != 'image_store_config'},
            'CONTROL_ENUM': {**EXAMPLE, 'quality_gate': 'strict'},
            'CONTROL_NESTED': {**EXAMPLE, 'backoff_hours': {'blocked': [], 'retry': 1}},
            'CONTROL_KEY_handoff_since': {**EXAMPLE, 'handoff_since': 'soon'},
        }
        for code, control in cases.items():
            with self.subTest(code=code):
                self.assertEqual(cd.control_problem(control), code)
        self.assertEqual(cd.control_problem({**EXAMPLE, 'disk': {'new_run_free_gb': -1, 'resume_free_gb': 6}}),
                         'CONTROL_NESTED')


class InstallTests(Base):
    def test_fresh_install_writes_contract_2_disabled_and_checks_the_launcher(self):
        result = self.install()
        control = cd.read(self.paths.control)
        self.assertEqual((result['status'], result['enabled'], result['image_store_config']), ('INSTALLED', False, None))
        self.assertIsNone(cd.control_problem(control))
        self.assertEqual(control['source_commit'], 'abc1234')
        self.assertEqual(control['handoff_since'], '2026-10-30T00:00:00+00:00')
        self.assertEqual(Path(control['categories']).parts[-3:], ('commerce_crawler', 'config', 'danawa_categories_71.json'))
        self.assertEqual(self.paths.launcher.read_bytes(), V2_LAUNCHER)
        self.assertIn('--check', self.launcher.calls[-1])
        self.assertFalse(list(self.paths.launcher.parent.glob('.*.tmp')))

    def test_categories_point_to_the_new_release_on_install_and_swap(self):
        self.install()
        sha = archive(self.paths.archive, {**release_members(), 'commerce_crawler/README.md': b'next'})
        self.deploy.install(sha, 'def5678')
        expected = self.paths.releases / sha / 'commerce_crawler' / 'config' / 'danawa_categories_71.json'
        self.assertEqual(Path(cd.read(self.paths.control)['categories']), expected)

    def test_a_missing_pagination_template_refuses_before_any_file_is_written(self):
        archive(self.paths.archive, release_members())
        sha = hashlib.sha256(self.paths.archive.read_bytes()).hexdigest()
        self.assertEqual(self.refused(lambda: self.deploy.install(sha, 'c')), 'PAGINATION_TEMPLATE_MISSING')
        self.assertFalse(self.paths.releases.exists())
        self.assertFalse(self.paths.root.exists())
        self.assertFalse(self.paths.launcher.exists())
        self.assertEqual(self.launcher.calls, [])

    def test_reinstall_keeps_operator_values_and_moves_install_paths(self):
        self.install()
        control = cd.read(self.paths.control)
        cd.write_json(self.paths.control, {**control, 'enabled': True, 'workers': 5, 'source_commit': 'old'})
        self.install()
        after = cd.read(self.paths.control)
        self.assertEqual((after['enabled'], after['workers'], after['source_commit']), (True, 5, 'abc1234'))

    def test_failed_launcher_check_is_reported(self):
        self.launcher.check = 'DEPLOYMENT_INCOMPLETE'
        self.assertEqual(self.refused(self.install), 'LAUNCHER_CHECK_DEPLOYMENT_INCOMPLETE')

    def test_install_over_a_running_collector_is_refused_before_pip(self):
        self.install()
        lock = self.paths.root / 'launcher' / 'supervisor.lock'
        lock.parent.mkdir(parents=True, exist_ok=True)
        lock.write_bytes(b'0')
        with held(lock):
            calls = len(self.launcher.calls)
            self.assertEqual(self.refused(self.install), 'INSTALL_WHILE_COLLECTING:supervisor')
            self.assertEqual(len(self.launcher.calls), calls)

    def test_over_v1_it_only_stages_the_v2_files(self):
        v1 = self.staged_v1()
        self.assertEqual(cd.read(self.paths.control), v1)
        self.assertEqual(self.paths.launcher.read_bytes(), V1_LAUNCHER)
        staged = cd.read(self.paths.next_control)
        self.assertIsNone(cd.control_problem(staged))
        self.assertEqual((staged['enabled'], staged['workers'], staged['interval']), (False, 4, 2))
        self.assertEqual(self.paths.next_launcher.read_bytes(), V2_LAUNCHER)


class held:
    """Holds a lock file the way the crawler's writer_lock does."""

    def __init__(self, path):
        self.path = Path(path)

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self.path.write_bytes(b'0')
        self.stream = self.path.open('r+b')
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(self.stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return self

    def __exit__(self, *exc):
        if os.name == 'nt':
            import msvcrt
            self.stream.seek(0)
            msvcrt.locking(self.stream.fileno(), msvcrt.LK_UNLCK, 1)
        self.stream.close()


class TransitionTests(Base):
    def test_hold_is_idempotent(self):
        self.assertEqual(self.refused(self.deploy.hold), 'COLLECTOR_NOT_INSTALLED')
        self.write_v1()
        self.assertEqual(self.deploy.hold()['status'], 'HOLD_SET')
        self.assertEqual(self.deploy.hold()['status'], 'HOLD_EXISTS')

    def test_check_idle_sees_each_lock(self):
        self.write_v1()
        self.assertEqual(self.deploy.check_idle()['status'], 'IDLE')
        for name, path in self.paths.locks(cd.read(self.paths.control)).items():
            with self.subTest(lock=name), held(path):
                self.assertEqual(self.refused(self.deploy.check_idle), 'COLLECTOR_BUSY:' + name)
        self.assertEqual(self.deploy.check_idle()['status'], 'IDLE')

    def test_swap_needs_hold_and_idle_then_backs_up_once_and_repeats_safely(self):
        v1 = self.staged_v1()
        self.assertEqual(self.refused(self.deploy.swap), 'HOLD_REQUIRED')
        self.deploy.hold()
        with held(self.paths.root / 'collector.lock'):
            self.assertEqual(self.refused(self.deploy.swap), 'COLLECTOR_BUSY:v1_collector')
        self.assertEqual(self.deploy.swap()['status'], 'SWAPPED')
        self.assertEqual(cd.read(self.paths.old_control), v1)
        self.assertEqual(self.paths.old_launcher.read_bytes(), V1_LAUNCHER)
        self.assertEqual(self.paths.launcher.read_bytes(), V2_LAUNCHER)
        self.assertEqual(cd.read(self.paths.control), cd.read(self.paths.next_control))
        self.assertEqual(self.deploy.swap()['status'], 'ALREADY_SWAPPED')
        self.assertEqual(cd.read(self.paths.old_control), v1)

    def test_swap_holds_every_collector_lock_while_it_replaces_the_files(self):
        self.staged_v1()
        self.deploy.hold()
        locks = self.paths.locks(cd.read(self.paths.control))
        seen, real = [], cd.atomic_write

        def watching(path, data, mode=0o600, uid=None):
            seen.append(sorted(name for name, lock in locks.items() if cd.lock_busy(lock)))
            return real(path, data, mode, uid)

        from unittest import mock
        with mock.patch.object(cd, 'atomic_write', watching):
            self.deploy.swap()
        self.assertTrue(seen)
        self.assertTrue(all(names == sorted(locks) for names in seen))
        self.assertEqual(self.deploy.busy(), [])

    def test_a_second_changing_run_is_refused_while_one_holds_the_deploy_lock(self):
        self.staged_v1()
        self.deploy.hold()
        with held(self.paths.deploy_lock):
            self.assertEqual(self.refused(self.deploy.swap), 'DEPLOY_BUSY')
            self.assertEqual(self.refused(self.deploy.nifi_update), 'DEPLOY_BUSY')
        self.assertEqual(self.paths.launcher.read_bytes(), V1_LAUNCHER)
        self.assertFalse(self.paths.old_control.exists())

    def test_the_v1_lock_follows_a_custom_output(self):
        output = self.tmp / 'elsewhere' / 'runs'
        locks = self.paths.locks({'output': str(output)})
        self.assertEqual(locks['v1_collector'], output.parent / 'collector.lock')
        self.assertEqual(locks['collection'], output / '.collection.lock')

    def test_swap_and_install_need_the_processor_stopped(self):
        self.staged_v1()
        self.deploy.hold()
        self.fake.processor['component']['state'] = 'RUNNING'
        self.assertEqual(self.refused(self.deploy.swap), 'NIFI_PROCESSOR_RUNNING')
        self.assertEqual(self.refused(self.install), 'NIFI_PROCESSOR_RUNNING')
        self.assertEqual(self.paths.launcher.read_bytes(), V1_LAUNCHER)
        self.assertEqual(self.deploy.nifi_stop()['status'], 'STOP_REQUESTED')
        self.assertEqual(self.deploy.nifi_stop()['status'], 'ALREADY_STOPPED')
        self.assertEqual(self.deploy.swap()['status'], 'SWAPPED')

    def test_a_second_transition_after_rollback_refuses_a_stale_backup(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.rollback()
        changed = {**cd.read(self.paths.control), 'workers': 9}
        cd.write_json(self.paths.control, changed)
        self.assertEqual(self.refused(self.deploy.swap), 'V1_BACKUP_DIFFERS')
        self.assertEqual(cd.read(self.paths.control), changed)

    def test_a_swap_stopped_between_its_two_replacements_finishes_on_rerun(self):
        v1 = self.staged_v1()
        self.deploy.hold()
        from unittest import mock
        with mock.patch.object(cd, 'write_json', side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                self.deploy.swap()
        self.assertEqual(self.paths.launcher.read_bytes(), V2_LAUNCHER)
        self.assertEqual(cd.read(self.paths.control), v1)
        self.assertEqual(self.deploy.swap()['status'], 'SWAPPED')
        self.assertEqual(cd.read(self.paths.control), cd.read(self.paths.next_control))
        self.assertEqual(cd.read(self.paths.old_control), v1)
        self.assertEqual(self.paths.old_launcher.read_bytes(), V1_LAUNCHER)

    def test_swap_refuses_a_missing_pagination_template_and_changes_nothing(self):
        v1 = self.staged_v1()
        staged = cd.read(self.paths.next_control)
        self.assertEqual(Path(staged['categories']).parts[-3:], ('commerce_crawler', 'config', 'danawa_categories_71.json'))
        self.assertTrue(Path(staged['categories']).is_relative_to(self.paths.releases))
        self.deploy.hold()
        (self.paths.config / 'p.json').unlink()
        self.assertEqual(self.refused(self.deploy.swap), 'PAGINATION_TEMPLATE_MISSING')
        self.assertEqual(cd.read(self.paths.control), v1)
        self.assertEqual(self.paths.launcher.read_bytes(), V1_LAUNCHER)
        self.assertFalse(self.paths.old_control.exists())

    def test_swap_without_staged_files_is_refused(self):
        self.write_v1()
        self.deploy.hold()
        self.assertEqual(self.refused(self.deploy.swap), 'STAGED_FILES_MISSING')

    def swapped(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()

    def test_nifi_update_saves_the_old_processor_and_never_starts_it(self):
        self.swapped()
        result = self.deploy.nifi_update()
        self.assertEqual((result['status'], result['automatic_start']), ('UPDATED_STOPPED', False))
        config = self.fake.processor['component']['config']
        self.assertEqual(config['schedulingPeriod'], '60 min')
        self.assertEqual(config['properties']['Command Arguments'], str(self.paths.launcher) + ';tick')
        self.assertEqual(self.fake.processor['component']['state'], 'STOPPED')
        self.assertEqual(self.fake.puts[0][1]['revision'], {'version': 7})
        self.assertEqual(cd.read(self.paths.old_processor)['values']['schedulingPeriod'], '1440 min')
        self.assertEqual(self.deploy.nifi_update()['status'], 'EXISTING_MATCH')
        self.assertEqual(len(self.fake.puts), 1)

    def test_nifi_update_refuses_before_swap_a_running_processor_and_an_unknown_flow(self):
        self.staged_v1()
        self.assertTrue(self.refused(self.deploy.nifi_update).startswith('SWAP_FIRST_'))
        self.deploy.hold()
        self.deploy.swap()
        self.fake.processor['component']['state'] = 'RUNNING'
        self.assertEqual(self.refused(self.deploy.nifi_update), 'NIFI_PROCESSOR_RUNNING')
        self.fake.processor['component']['state'] = 'STOPPED'
        for key, value in (('schedulingPeriod', '5 min'), ('Command', '/usr/bin/other')):
            with self.subTest(key=key):
                saved = copy.deepcopy(self.fake.processor)
                config = self.fake.processor['component']['config']
                (config if key == 'schedulingPeriod' else config['properties'])[key] = value
                self.assertEqual(self.refused(self.deploy.nifi_update), 'NIFI_EXISTING_FLOW_DIFFERS')
                self.fake.processor = saved
        self.assertEqual(self.fake.puts, [])
        self.assertFalse(self.paths.old_processor.exists())

    def test_a_revision_changed_after_the_read_is_a_conflict_and_nothing_changes(self):
        self.swapped()
        self.fake.bump_before_put = True
        self.assertEqual(self.refused(self.deploy.nifi_update), 'NIFI_REVISION_CONFLICT')
        self.assertEqual(self.fake.processor['component']['config']['schedulingPeriod'], '1440 min')
        self.fake.bump_before_put = False
        self.assertEqual(self.deploy.nifi_update()['status'], 'UPDATED_STOPPED')

    def test_verify_and_release_hold(self):
        self.swapped()
        self.assertEqual(self.refused(self.deploy.verify), 'NIFI_NOT_UPDATED')
        self.deploy.nifi_update()
        self.launcher.status['supervisor_alive'] = True
        self.assertEqual(self.refused(self.deploy.release_hold), 'LAUNCHER_STATUS_OK')
        self.assertTrue(self.paths.hold.exists())
        self.launcher.status['supervisor_alive'] = False
        self.assertEqual(self.deploy.verify()['status'], 'VERIFIED')
        self.assertIn('status', self.launcher.calls[-1])
        self.assertEqual(self.deploy.release_hold()['status'], 'HOLD_RELEASED')
        self.assertFalse(self.paths.hold.exists())
        self.assertEqual(self.deploy.release_hold()['status'], 'NO_HOLD')

    def test_nifi_start_only_after_release_and_once(self):
        self.swapped()
        self.deploy.nifi_update()
        self.assertEqual(self.refused(self.deploy.nifi_start), 'HOLD_PRESENT')
        self.deploy.release_hold()
        self.assertEqual(self.deploy.nifi_start()['status'], 'STARTED')
        self.assertEqual(self.fake.puts[-1][0], '/processors/p1/run-status')
        self.assertEqual(self.deploy.nifi_start()['status'], 'ALREADY_RUNNING')

    def test_set_enabled(self):
        self.install()
        self.assertEqual(self.deploy.set_enabled(True)['status'], 'ENABLED')
        self.assertEqual(self.deploy.set_enabled(True)['status'], 'UNCHANGED')
        self.assertTrue(cd.read(self.paths.control)['enabled'])


class RollbackTests(Base):
    def test_rollback_restores_control_launcher_and_processor_with_a_revision(self):
        v1 = self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.nifi_update()
        before = self.fake.processor['revision']['version']
        result = self.deploy.rollback()
        self.assertEqual((result['status'], result['restored'], result['hold']),
                         ('ROLLED_BACK', ['processor', 'control', 'launcher'], True))
        self.assertEqual(cd.read(self.paths.control), v1)
        self.assertEqual(self.paths.launcher.read_bytes(), V1_LAUNCHER)
        config = self.fake.processor['component']['config']
        self.assertEqual((config['schedulingPeriod'], config['properties']['Command Arguments']),
                         ('1440 min', str(self.paths.launcher)))
        self.assertEqual(self.fake.puts[-1][1]['revision'], {'version': before})
        self.assertEqual(self.deploy.rollback()['status'], 'ALREADY_V1')

    def test_rollback_after_a_partial_transition_and_its_guards(self):
        self.assertEqual(self.refused(self.deploy.rollback), 'NO_V1_BACKUP')
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.paths.hold.unlink()
        self.assertEqual(self.refused(self.deploy.rollback), 'HOLD_REQUIRED')
        self.deploy.hold()
        self.assertEqual(self.deploy.rollback()['restored'], ['control', 'launcher'])
        self.assertEqual(self.fake.puts, [])

    def test_rollback_does_not_overwrite_a_processor_someone_else_changed(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.nifi_update()
        self.fake.processor['component']['config']['schedulingPeriod'] = '5 min'
        self.assertEqual(self.refused(self.deploy.rollback), 'NIFI_EXISTING_FLOW_DIFFERS')
        self.assertEqual(self.paths.launcher.read_bytes(), V2_LAUNCHER)
        self.assertEqual(cd.read(self.paths.control)['contract_version'], 2)

    def test_a_rerun_rollback_keeps_an_edited_v1_and_needs_the_processor_stopped(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.nifi_update()
        self.deploy.rollback()
        edited = {**cd.read(self.paths.control), 'enabled': False}
        cd.write_json(self.paths.control, edited)
        self.assertEqual(self.refused(self.deploy.rollback), 'ROLLBACK_TARGET_CHANGED:control')
        self.assertEqual(cd.read(self.paths.control), edited)
        cd.atomic_write(self.paths.launcher, b'# edited v1\n')
        cd.write_json(self.paths.control, cd.read(self.paths.old_control))
        self.assertEqual(self.refused(self.deploy.rollback), 'ROLLBACK_TARGET_CHANGED:launcher')
        cd.atomic_write(self.paths.launcher, V1_LAUNCHER)
        self.fake.processor['component']['state'] = 'RUNNING'
        self.assertEqual(self.refused(self.deploy.rollback), 'NIFI_PROCESSOR_RUNNING')

    def test_rollback_needs_the_processor_stopped_before_any_file_changes(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.fake.processor['component']['state'] = 'RUNNING'
        self.assertEqual(self.refused(self.deploy.rollback), 'NIFI_PROCESSOR_RUNNING')
        self.assertEqual(self.paths.launcher.read_bytes(), V2_LAUNCHER)
        self.assertEqual(cd.read(self.paths.control)['contract_version'], 2)

    def test_rollback_after_set_enabled_still_restores(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.set_enabled(True)
        self.assertEqual(self.deploy.rollback()['restored'], ['control', 'launcher'])

    def test_rollback_refuses_a_replaced_processor(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.nifi_update()
        self.fake.processor['component']['id'] = 'p2'
        self.assertEqual(self.refused(self.deploy.rollback), 'NIFI_PROCESSOR_REPLACED')

    def test_rollback_revision_conflict(self):
        self.staged_v1()
        self.deploy.hold()
        self.deploy.swap()
        self.deploy.nifi_update()
        self.fake.bump_before_put = True
        self.assertEqual(self.refused(self.deploy.rollback), 'NIFI_REVISION_CONFLICT')
        self.assertEqual(cd.read(self.paths.control)['contract_version'], 2)
        self.fake.bump_before_put = False
        self.assertEqual(self.deploy.rollback()['restored'], ['processor', 'control', 'launcher'])


class CliTests(Base):
    def test_every_command_prints_one_json_line_and_refusals_exit_2(self):
        out = io.StringIO()
        from contextlib import redirect_stdout
        from unittest import mock
        self.write_v1()
        with mock.patch.object(cd, 'Deploy', lambda uid=None: self.deploy), redirect_stdout(out):
            self.assertEqual(cd.main(['hold']), 0)
            self.assertEqual(cd.main(['swap']), 2)
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([(l['command'], l['status']) for l in lines], [('hold', 'HOLD_SET'), ('swap', 'REFUSED')])
        self.assertEqual(lines[1]['reason'], 'STAGED_FILES_MISSING')


if __name__ == '__main__':
    unittest.main()

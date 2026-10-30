"""Collector install and policy-4 transition on the NiFi host (pj3-nifi). Run as root, one subcommand per call.

    collector_deploy.py install --sha256 S --commit C [--prefix commerce_crawler] [--handoff-since ISO]
    collector_deploy.py plan                      read-only: control version, HOLD, locks, staged files, processor
    collector_deploy.py hold                      create <root>/HOLD (the launcher starts and resumes nothing)
    collector_deploy.py check-idle                no supervisor, tick or collector holds its lock
    collector_deploy.py swap                      v1 control and launcher -> the staged v2 ones (backups kept)
    collector_deploy.py nifi-update               processor -> 60 min, '<launcher>;tick' (revision checked, never started)
    collector_deploy.py verify                    launcher --check and status on the installed files, processor as planned
    collector_deploy.py release-hold              verify again, then remove HOLD
    collector_deploy.py rollback                  restore the v1 control, launcher and processor (HOLD stays)
    collector_deploy.py set-enabled true|false    the control's `enabled` (collection on or off), validated
    collector_deploy.py nifi-stop                 stop the processor (before install over a collector, swap)
    collector_deploy.py nifi-start                start the updated processor; only when asked, after release-hold

Every subcommand prints one JSON line and is safe to repeat. Only nifi-start starts the processor, and nothing
starts a collection directly, and no secret is read into the output. The launcher rules are the crawler's
product_collector/launcher.py (contract_version 2); install also runs its own --check."""
import argparse
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

CONTRACT_VERSION = 2
PERIOD = '60 min'
OLD_PERIOD = '1440 min'
GROUP = 'danawa-collector'
PROCESSOR_NAMES = ('danawa-collector-manual-enable-required',)
NIFI_VERSION = '2.12.0'
NIFI_BASE = 'https://192.168.0.125:8443/nifi-api'
NIFI_TLS = ('/etc/pj3-secrets/nifi/ca.pem', '/etc/pj3-secrets/nifi/cert.pem', '/etc/pj3-secrets/nifi/key.pem')
BOOTSTRAP = '/var/lib/pj3/product-pipeline/nifi/venvs/128dbd37d879b397-base/bin/python'
USER = 'pj3-nifi'

# Keys of the crawler's control contract 2 (launcher.py REQUIRED and the nested checks).
REQUIRED = {
    'contract_version': int, 'enabled': bool, 'source': str, 'source_commit': str, 'python': str,
    'categories': str, 'pagination_template': str, 'output': str, 'workers': int,
    'listing_interval': (int, float), 'interval': (int, float), 'image_overlap': str, 'detail_refresh': str,
    'refresh_sample': int, 'quality_gate': str, 'prune_keep': int, 'prune_abandoned': bool,
    'handoff_since': str, 'schedule': dict, 'disk': dict, 'backoff_hours': dict,
}
NESTED = {'schedule': ('period_days', 'rest_hours', 'max_run_days'), 'disk': ('new_run_free_gb', 'resume_free_gb'),
          'backoff_hours': ('retry',)}
# Written by the installer; everything else belongs to the operator and is kept across releases.
INSTALL_KEYS = ('source', 'source_commit', 'python', 'categories')


class Refused(Exception):
    """A precondition does not hold; the message is a stable code."""


class Paths:
    def __init__(self, root='/var/lib/pj3/product-pipeline/nifi/collector', opt='/opt/pj3/danawa-collector',
                 archive='/var/tmp/pj3-collector-source.tar'):
        self.root, self.opt, self.archive = Path(root), Path(opt), Path(archive)
        self.config = self.root / 'config'
        self.control = self.config / 'collector-control.json'
        self.launcher = self.opt / 'collector_launcher.py'
        self.releases = self.opt / 'releases'
        self.hold = self.root / 'HOLD'
        self.transition = self.config / 'transition'
        self.next_control = self.transition / 'collector-control.next.json'
        self.next_launcher = self.transition / 'collector_launcher.next.py'
        self.old_control = self.transition / 'collector-control.v1.json'
        self.old_launcher = self.transition / 'collector_launcher.v1.py'
        self.old_processor = self.transition / 'nifi-processor.v1.json'
        self.deploy_lock = self.config / '.deploy.lock'

    def output(self, control):
        return Path(control.get('output') or self.root / 'runs')

    def locks(self, control):
        home = self.root / 'launcher'
        # The v1 launcher held <output>/../collector.lock while its collector ran.
        return {'supervisor': home / 'supervisor.lock', 'tick': home / 'tick.lock',
                'collection': self.output(control) / '.collection.lock',
                'v1_collector': self.output(control).parent / 'collector.lock'}


def now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def read(path):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None


def owned(path, mode, uid=None):
    os.chmod(path, mode)
    if uid is not None:
        os.chown(path, *uid)


def atomic_write(path, data, mode=0o600, uid=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name('.' + path.name + '.tmp')
    with temporary.open('wb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    owned(temporary, mode, uid)
    os.replace(temporary, path)


def write_json(path, value, mode=0o600, uid=None):
    atomic_write(path, (json.dumps(value, ensure_ascii=False, indent=2) + '\n').encode(), mode, uid)


def lock_busy(path):
    """The crawler's writer_lock (checkpoint.py): first byte, non-blocking. A missing file is free."""
    path = Path(path)
    if not path.is_file():
        return False
    with path.open('r+b') as stream:
        stream.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(stream, fcntl.LOCK_UN)
        except OSError:
            return True
    return False


@contextmanager
def writer_lock(path, uid=None):
    """Holds the lock as the crawler's writer_lock does; yields False at once when someone else holds it.
    A file made here is given to the collector user so the launcher can still open it."""
    path = Path(path)
    if not path.parent.is_dir():
        path.parent.mkdir(parents=True, mode=0o700)
        owned(path.parent, 0o700, uid)
    made = not path.exists()
    with path.open('a+b') as stream:
        if made:
            owned(path, 0o644, uid)
        if path.stat().st_size == 0:
            stream.write(b'0')
            stream.flush()
        stream.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            yield False
            return
        try:
            yield True
        finally:
            if os.name == 'nt':
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


def control_problem(control):
    """Shape of contract 2, as the launcher checks it; None when it would load."""
    if not isinstance(control, dict):
        return 'CONTROL_MISSING'
    if control.get('contract_version') != CONTRACT_VERSION:
        return 'CONTROL_VERSION_%r' % (control.get('contract_version'),)
    for key, kind in REQUIRED.items():
        value = control.get(key)
        if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
            return 'CONTROL_KEY_' + key
    if 'image_store_config' not in control or not isinstance(control['image_store_config'], (str, type(None))):
        return 'CONTROL_KEY_image_store_config'
    if control['image_overlap'] not in ('on', 'off') or control['detail_refresh'] not in ('all', 'changed'):
        return 'CONTROL_ENUM'
    if control['quality_gate'] not in ('warn', 'enforce') or control['prune_keep'] < 1 or control['workers'] < 1:
        return 'CONTROL_ENUM'
    numbers = [control[group].get(key) for group, keys in NESTED.items() for key in keys]
    blocked = control['backoff_hours'].get('blocked')
    numbers += blocked if isinstance(blocked, list) and blocked else [None]
    if not all(isinstance(n, (int, float)) and not isinstance(n, bool) and n >= 0 for n in numbers):
        return 'CONTROL_NESTED'
    try:
        datetime.fromisoformat(control['handoff_since'].replace('Z', '+00:00'))
    except ValueError:
        return 'CONTROL_KEY_handoff_since'
    return None


def check_prefix(prefix):
    parts = Path(prefix).parts
    if not prefix or prefix.startswith(('/', '\\')) or '..' in parts or ':' in prefix or len(parts) != 1:
        raise Refused('ARCHIVE_PREFIX_INVALID')


def check_archive(tar, prefix):
    for member in tar.getmembers():
        parts = Path(member.name).parts
        if (not (member.name == prefix or member.name.startswith(prefix + '/')) or '..' in parts
                or member.name.startswith('/') or member.issym() or member.islnk() or not (member.isdir() or member.isfile())):
            raise Refused('ARCHIVE_PATH_INVALID')


def new_control(example, source, commit, python, paths, previous=None, handoff_since=None):
    """Contract 2 from the release's example: install paths filled, collection and stored images off.
    A v1 control keeps its operator values (output, workers, intervals)."""
    control = dict(example)
    control.update(contract_version=CONTRACT_VERSION, enabled=False, source=str(source), source_commit=commit,
                   python=str(python), categories=str(source / 'config/danawa_categories_71.json'),
                   pagination_template=str(paths.config / 'danawa_pagination.local.json'),
                   output=str(paths.root / 'runs'), image_store_config=None,
                   handoff_since=handoff_since or now())
    for key in ('output', 'workers', 'listing_interval', 'interval', 'pagination_template'):
        if previous and key in previous:
            control[key] = previous[key]
    return control


class Deploy:
    def __init__(self, paths=None, run=None, nifi=None, uid=None):
        self.paths = paths or Paths()
        self.run = run or self._run
        self.nifi = nifi
        self.uid = uid

    def _run(self, args, timeout=120):
        import pwd
        user = pwd.getpwnam(USER)
        done = subprocess.run(args, user=user.pw_uid, group=user.pw_gid, extra_groups=[], capture_output=True,
                              text=True, timeout=timeout)
        return done.returncode, done.stdout

    def launcher_json(self, launcher, control, *args):
        code, out = self.run([str(read(control)['python'] if read(control) else sys.executable), str(launcher),
                              '--control', str(control), *args])
        lines = [line for line in (out or '').splitlines() if line.strip()]
        try:
            return code, json.loads(lines[-1]) if lines else {}
        except ValueError:
            return code, {'status': 'UNPARSEABLE'}

    def control(self):
        return read(self.paths.control)

    def busy(self):
        return sorted(name for name, path in self.paths.locks(self.control() or {}).items() if lock_busy(path))

    @contextmanager
    def exclusive(self):
        """One changing subcommand at a time, so a backup or a check is not raced by another run of this script."""
        with writer_lock(self.paths.deploy_lock, self.uid) as held:
            if not held:
                raise Refused('DEPLOY_BUSY')
            yield

    @contextmanager
    def quiet(self, hold=True, refusal='COLLECTOR_BUSY'):
        """Holds every collector lock (v1 included, which ignores HOLD) until the block ends, so no tick,
        supervisor or collection can start between the check and the file changes."""
        if hold and not self.paths.hold.exists():
            raise Refused('HOLD_REQUIRED')
        with ExitStack() as stack:
            stack.enter_context(self.exclusive())
            busy = [name for name, path in sorted(self.paths.locks(self.control() or {}).items())
                    if not stack.enter_context(writer_lock(path, self.uid))]
            if busy:
                raise Refused(refusal + ':' + ','.join(busy))
            yield

    # ----- install -------------------------------------------------------------------------------

    def install(self, sha256, commit, prefix='commerce_crawler', handoff_since=None):
        p = self.paths
        check_prefix(prefix)
        if hashlib.sha256(p.archive.read_bytes()).hexdigest() != sha256:
            raise Refused('ARCHIVE_HASH_MISMATCH')
        self.require_template(self.control())
        release = p.releases / sha256
        if not (release / 'source-manifest.json').exists():
            release.mkdir(parents=True, exist_ok=True, mode=0o755)
            with tarfile.open(p.archive) as tar:
                check_archive(tar, prefix)
                tar.extractall(release, filter='data')
            for path in release.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o644)
            (release / 'source-manifest.json').write_text(json.dumps(dict(commit=commit, sha256=sha256, prefix=prefix)))
        source = release / prefix
        shipped = source / 'deploy/collector_launcher.py'
        example = read(source / 'deploy/collector-control.example.json')
        if not shipped.is_file() or not isinstance(example, dict):
            raise Refused('RELEASE_LAUNCHER_MISSING')
        for path in (p.root, p.config, p.root / 'runs'):
            path.mkdir(parents=True, exist_ok=True, mode=0o700)
            if self.uid:
                os.chown(path, *self.uid)
        with ExitStack() as stack:
            # The venv and the launcher are shared with a collector that may run (v1 included): keep it out.
            stack.enter_context(self.quiet(hold=False, refusal='INSTALL_WHILE_COLLECTING')
                                if self.control() is not None else self.exclusive())
            if self.control() is not None:
                self.require_stopped()
            return self._install(source, commit, example, shipped, handoff_since)

    def _install(self, source, commit, example, shipped, handoff_since):
        p = self.paths
        python = p.root / 'venv/bin/python'
        current = self.control()
        self.dependencies(source, python)
        if current is not None and current.get('contract_version') == 1:
            # A v1 collector stays as it is until the transition swaps both files under HOLD.
            staged = new_control(example, source, commit, python, p, previous=current, handoff_since=handoff_since)
            return self.stage(staged, shipped, 'TRANSITION_PENDING')
        if current is None:
            control = new_control(example, source, commit, python, p, handoff_since=handoff_since)
        else:
            if control_problem(current):
                raise Refused('EXISTING_' + control_problem(current))
            control = {**current, **{k: v for k, v in new_control(example, source, commit, python, p).items()
                                     if k in INSTALL_KEYS}}
        if control_problem(control):
            raise Refused('NEW_' + control_problem(control))
        atomic_write(p.launcher, shipped.read_bytes(), 0o755)
        write_json(p.control, control, uid=self.uid)
        code, check = self.launcher_json(p.launcher, p.control, '--check')
        if code != 0 or check.get('status') != 'CONFIGURED':
            raise Refused('LAUNCHER_CHECK_' + str(check.get('status')))
        return dict(status='INSTALLED', commit=commit, source=str(source), enabled=control['enabled'],
                    image_store_config=control['image_store_config'], check=check, collection_started=False)

    def dependencies(self, source, python):
        if not python.exists():
            self.must(['/usr/bin/python3', '-m', 'venv', '--without-pip', str(python.parent.parent)])
        self.must([BOOTSTRAP, '-m', 'pip', '--python', str(python), 'install', '--disable-pip-version-check',
                   '--timeout', '15', '--retries', '1', 'pip', '-r', str(source / 'requirements-collector.txt')], 300)
        self.must([str(python), '-m', 'pip', 'check'])

    def must(self, args, timeout=120):
        code, _ = self.run(args, timeout)
        if code != 0:
            raise Refused('DEPENDENCY_OR_PREFLIGHT_FAILED')

    def stage(self, control, shipped, status):
        p = self.paths
        if control_problem(control):
            raise Refused('NEW_' + control_problem(control))
        write_json(p.next_control, control, uid=self.uid)
        atomic_write(p.next_launcher, shipped.read_bytes(), 0o755)
        code, check = self.launcher_json(p.next_launcher, p.next_control, '--check')
        if code != 0 or check.get('status') != 'CONFIGURED':
            raise Refused('LAUNCHER_CHECK_' + str(check.get('status')))
        return dict(status=status, staged_control=str(p.next_control), staged_launcher=str(p.next_launcher),
                    check=check, collection_started=False)

    # ----- transition ----------------------------------------------------------------------------

    def hold(self):
        p = self.paths
        if p.hold.exists():
            return dict(status='HOLD_EXISTS')
        if not p.control.is_file():
            raise Refused('COLLECTOR_NOT_INSTALLED')
        p.hold.write_text(json.dumps(dict(by='collector_deploy', at=now())) + '\n')
        owned(p.hold, 0o600, self.uid)
        return dict(status='HOLD_SET')

    def check_idle(self):
        busy = self.busy()
        if busy:
            raise Refused('COLLECTOR_BUSY:' + ','.join(busy))
        return dict(status='IDLE', hold=self.paths.hold.exists())

    def swap(self):
        with self.quiet():
            return self._swap()

    def _swap(self):
        p = self.paths
        current = self.control()
        staged = read(p.next_control)
        if current is not None and current.get('contract_version') == CONTRACT_VERSION:
            if staged is None or current == staged:
                return dict(status='ALREADY_SWAPPED')
            raise Refused('CONTROL_V2_DIFFERS_FROM_STAGED')
        if current is None or current.get('contract_version') != 1:
            raise Refused('CONTROL_NOT_V1')
        if staged is None or control_problem(staged) or not p.next_launcher.is_file():
            raise Refused('STAGED_FILES_MISSING')
        self.require_template(staged)
        # A swap stopped between its two replacements left the v2 launcher beside the backed-up v1 control.
        partial = (p.old_control.exists() and read(p.old_control) == current and p.launcher.exists()
                   and p.launcher.read_bytes() == p.next_launcher.read_bytes())
        # Otherwise a backup left by an earlier transition and rollback must still be this v1, or a later
        # rollback would bring back older files.
        if (p.old_control.exists() and read(p.old_control) != current) or (
                not partial and p.old_launcher.exists() and p.launcher.exists()
                and p.old_launcher.read_bytes() != p.launcher.read_bytes()):
            raise Refused('V1_BACKUP_DIFFERS')
        self.require_stopped()
        if not p.old_control.exists():
            atomic_write(p.old_control, p.control.read_bytes(), 0o600, self.uid)
        if not p.old_launcher.exists() and p.launcher.exists():
            atomic_write(p.old_launcher, p.launcher.read_bytes(), 0o755)
        atomic_write(p.launcher, p.next_launcher.read_bytes(), 0o755)
        write_json(p.control, staged, uid=self.uid)
        return dict(status='SWAPPED', backup_control=str(p.old_control), backup_launcher=str(p.old_launcher))

    def require_template(self, control):
        """The pagination template is captured by an operator, never shipped: without it --check fails after
        the launcher and control are written, so refuse before anything is."""
        path = (control or {}).get('pagination_template') or self.paths.config / 'danawa_pagination.local.json'
        if not Path(path).is_file():
            raise Refused('PAGINATION_TEMPLATE_MISSING')

    def require_stopped(self, entity=None):
        """The v1 launcher reads its control before it takes collector.lock, and it ignores HOLD: with the
        processor stopped and idle no v1 launch is in flight while the files change."""
        entity = entity or self.processor()
        threads = entity.get('status', {}).get('aggregateSnapshot', {}).get('activeThreadCount', 0)
        if entity['component'].get('state') != 'STOPPED' or threads:
            raise Refused('NIFI_PROCESSOR_RUNNING')

    def processor(self):
        if self.nifi is None:
            self.nifi = Nifi()
        return self.nifi.find()

    def planned(self, control):
        return {'schedulingPeriod': PERIOD, 'Command': control['python'],
                'Command Arguments': str(self.paths.launcher) + ';tick'}

    @staticmethod
    def actual(component):
        config = component['config']
        props = config.get('properties') or {}
        return {'schedulingPeriod': config.get('schedulingPeriod'), 'Command': props.get('Command'),
                'Command Arguments': props.get('Command Arguments')}

    def nifi_update(self):
        with self.exclusive():
            return self._nifi_update()

    def _nifi_update(self):
        p = self.paths
        control = self.control()
        if control_problem(control):
            raise Refused('SWAP_FIRST_' + control_problem(control))
        entity = self.processor()
        component = entity['component']
        want, have = self.planned(control), self.actual(component)
        if have == want:
            return dict(status='EXISTING_MATCH', processor_id=component['id'], automatic_start=False)
        self.require_stopped(entity)
        previous = read(p.old_processor)
        if previous is None:
            # The v1 registration: the same venv python, a daily period and the launcher without a command.
            if have != {'schedulingPeriod': OLD_PERIOD, 'Command': control['python'],
                        'Command Arguments': str(p.launcher)}:
                raise Refused('NIFI_EXISTING_FLOW_DIFFERS')
            write_json(p.old_processor, dict(processor_id=component['id'], revision=entity['revision'], values=have,
                                             saved_at=now()), uid=self.uid)
        elif previous['values'] != have or previous['processor_id'] != component['id']:
            raise Refused('NIFI_EXISTING_FLOW_DIFFERS')
        self.nifi.update(entity, want)
        return dict(status='UPDATED_STOPPED', processor_id=component['id'], schedule=PERIOD, automatic_start=False)

    def verify(self):
        p = self.paths
        control = self.control()
        if control_problem(control):
            raise Refused(control_problem(control))
        code, check = self.launcher_json(p.launcher, p.control, '--check')
        if code != 0 or check.get('status') != 'CONFIGURED':
            raise Refused('LAUNCHER_CHECK_' + str(check.get('status')))
        code, state = self.launcher_json(p.launcher, p.control, 'status')
        if code != 0 or state.get('status') != 'OK' or state.get('supervisor_alive') or state.get('collector_alive'):
            raise Refused('LAUNCHER_STATUS_' + str(state.get('status')))
        entity = self.processor()
        component = entity['component']
        if self.actual(component) != self.planned(control):
            raise Refused('NIFI_NOT_UPDATED')
        return dict(status='VERIFIED', enabled=control['enabled'], image_store_config=control['image_store_config'],
                    hold=state.get('hold'), processor_state=component.get('state'),
                    validation=component.get('validationStatus'))

    def release_hold(self):
        if not self.paths.hold.exists():
            return dict(status='NO_HOLD')
        result = self.verify()
        self.paths.hold.unlink()
        return dict(status='HOLD_RELEASED', verified=result)

    def rollback(self):
        if not self.paths.old_control.exists():
            raise Refused('NO_V1_BACKUP')
        with self.quiet():
            return self._rollback()

    def rollback_targets(self):
        """Which files still hold what this transition installed; a file that is neither that nor the backup
        was changed by someone since (an edited v1 after a rollback, say) and is not overwritten."""
        p = self.paths
        current, backup, staged = self.control(), read(p.old_control), read(p.next_control)
        enabled = lambda control: {**control, 'enabled': None} if isinstance(control, dict) else control
        targets = []
        if current != backup:
            # set-enabled is part of the runbook, so the installed v2 may differ from the staged one there.
            if staged is None or enabled(current) != enabled(staged):
                raise Refused('ROLLBACK_TARGET_CHANGED:control')
            targets.append('control')
        if p.old_launcher.exists():
            have = p.launcher.read_bytes() if p.launcher.exists() else None
            if have != p.old_launcher.read_bytes():
                if not p.next_launcher.is_file() or have not in (None, p.next_launcher.read_bytes()):
                    raise Refused('ROLLBACK_TARGET_CHANGED:launcher')
                targets.append('launcher')
        return targets

    def _rollback(self):
        p = self.paths
        restored = []
        targets = self.rollback_targets()
        # The processor first: a refusal or a conflict there leaves the files as they are, and a rerun after
        # a later failure finds the processor already restored. It is stopped before any file changes.
        previous = read(p.old_processor)
        entity = self.processor()
        self.require_stopped(entity)
        if previous is not None:
            have = self.actual(entity['component'])
            if previous['processor_id'] != entity['component']['id']:
                raise Refused('NIFI_PROCESSOR_REPLACED')
            if have != previous['values']:
                staged = read(p.next_control) or {}
                if have != self.planned(staged) and have != self.planned(self.control() or staged):
                    raise Refused('NIFI_EXISTING_FLOW_DIFFERS')
                self.nifi.update(entity, previous['values'])
                restored.append('processor')
        if 'control' in targets:
            write_json(p.control, read(p.old_control), uid=self.uid)
            restored.append('control')
        if 'launcher' in targets:
            atomic_write(p.launcher, p.old_launcher.read_bytes(), 0o755)
            restored.append('launcher')
        return dict(status='ROLLED_BACK' if restored else 'ALREADY_V1', restored=restored, hold=p.hold.exists(),
                    note='the v1 launcher ignores HOLD; remove it once the v1 state is confirmed')

    def set_enabled(self, value):
        with self.exclusive():
            return self._set_enabled(value)

    def _set_enabled(self, value):
        p = self.paths
        control = self.control()
        if control_problem(control):
            raise Refused(control_problem(control))
        if control['enabled'] is value:
            return dict(status='UNCHANGED', enabled=value)
        write_json(p.control, {**control, 'enabled': value}, uid=self.uid)
        return dict(status='ENABLED' if value else 'DISABLED', enabled=value)

    def nifi_stop(self):
        entity = self.processor()
        component = entity['component']
        if component.get('state') == 'STOPPED':
            return dict(status='ALREADY_STOPPED', processor_id=component['id'],
                        active_threads=entity.get('status', {}).get('aggregateSnapshot', {}).get('activeThreadCount', 0))
        self.nifi.run_status(entity, 'STOPPED')
        return dict(status='STOP_REQUESTED', processor_id=component['id'])

    def nifi_start(self):
        if self.paths.hold.exists():
            raise Refused('HOLD_PRESENT')
        control = self.control()
        if control_problem(control):
            raise Refused(control_problem(control))
        entity = self.processor()
        component = entity['component']
        if self.actual(component) != self.planned(control):
            raise Refused('NIFI_NOT_UPDATED')
        if component.get('state') == 'RUNNING':
            return dict(status='ALREADY_RUNNING', processor_id=component['id'])
        if component.get('validationStatus') != 'VALID':
            raise Refused('NIFI_PROCESSOR_' + str(component.get('validationStatus')))
        self.nifi.run_status(entity, 'RUNNING')
        return dict(status='STARTED', processor_id=component['id'], enabled=control['enabled'])

    def plan(self):
        p = self.paths
        control = self.control() or {}
        locks = {name: lock_busy(path) for name, path in p.locks(control).items()}
        result = dict(status='PLAN', contract_version=control.get('contract_version'), enabled=control.get('enabled'),
                      hold=p.hold.exists(), locks=locks, staged=p.next_control.exists() and p.next_launcher.exists(),
                      backups=[f.name for f in (p.old_control, p.old_launcher, p.old_processor) if f.exists()])
        try:
            component = self.processor()['component']
            result.update(processor_id=component['id'], processor_state=component.get('state'),
                          processor=self.actual(component))
        except Exception as exc:
            result.update(processor_error=exc.args[0] if isinstance(exc, Refused) else type(exc).__name__)
        return result


class Nifi:
    """REST with the NiFi client certificate, as the v1 registration did (pipeline_nifi_collector.py)."""

    def __init__(self, base=NIFI_BASE, request=None):
        self.base = base
        self.request = request or self._request

    def _request(self, method, path, body=None):
        import ssl
        import urllib.error
        import urllib.request
        ca, cert, key = NIFI_TLS
        context = ssl.create_default_context(cafile=ca)
        context.load_cert_chain(cert, key)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context))
        req = urllib.request.Request(self.base + path, data=None if body is None else json.dumps(body).encode(),
                                     method=method, headers={'Accept': 'application/json', 'Content-Type': 'application/json'})
        try:
            with opener.open(req, timeout=20) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code == 409:
                raise Refused('NIFI_REVISION_CONFLICT') from None
            raise Refused('NIFI_HTTP_%d' % exc.code) from None

    def find(self):
        if self.request('GET', '/flow/about')['about']['version'] != NIFI_VERSION:
            raise Refused('NIFI_VERSION_MISMATCH')
        root = self.request('GET', '/flow/process-groups/root')['processGroupFlow']['id']
        groups = [g for g in self.request('GET', '/process-groups/' + root + '/process-groups').get('processGroups', [])
                  if g['component']['name'] == GROUP]
        if len(groups) != 1:
            raise Refused('NIFI_COLLECTOR_GROUP_COUNT_%d' % len(groups))
        found = [p for p in self.request('GET', '/process-groups/' + groups[0]['component']['id'] + '/processors')
                 .get('processors', []) if p['component']['name'] in PROCESSOR_NAMES]
        if len(found) != 1:
            raise Refused('NIFI_COLLECTOR_PROCESSOR_COUNT_%d' % len(found))
        return self.request('GET', '/processors/' + found[0]['component']['id'])

    def update(self, entity, values):
        component = entity['component']
        threads = entity.get('status', {}).get('aggregateSnapshot', {}).get('activeThreadCount', 0)
        if component.get('state') != 'STOPPED' or threads:
            raise Refused('NIFI_PROCESSOR_RUNNING')
        # The revision read with the entity: NiFi answers 409 when anyone changed it since.
        body = dict(revision=entity['revision'], disconnectedNodeAcknowledged=False,
                    component=dict(id=component['id'], config=dict(
                        schedulingPeriod=values['schedulingPeriod'],
                        properties={'Command': values['Command'], 'Command Arguments': values['Command Arguments']})))
        return self.request('PUT', '/processors/' + component['id'], body)

    def run_status(self, entity, state):
        body = dict(revision=entity['revision'], state=state, disconnectedNodeAcknowledged=False)
        return self.request('PUT', '/processors/' + entity['component']['id'] + '/run-status', body)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    install = commands.add_parser('install')
    install.add_argument('--sha256', required=True)
    install.add_argument('--commit', required=True)
    install.add_argument('--prefix', default='commerce_crawler')
    install.add_argument('--handoff-since')
    for name in ('plan', 'hold', 'check-idle', 'swap', 'nifi-update', 'verify', 'release-hold', 'rollback',
                 'nifi-start', 'nifi-stop'):
        commands.add_parser(name)
    commands.add_parser('set-enabled').add_argument('value', choices=('true', 'false'))
    args = parser.parse_args(argv)
    try:
        import pwd
        user = pwd.getpwnam(USER)
        uid = (user.pw_uid, user.pw_gid)
    except (ImportError, KeyError):
        uid = None
    deploy = Deploy(uid=uid)
    try:
        if args.command == 'install':
            result = deploy.install(args.sha256, args.commit, args.prefix, args.handoff_since)
        elif args.command == 'set-enabled':
            result = deploy.set_enabled(args.value == 'true')
        else:
            result = getattr(deploy, args.command.replace('-', '_'))()
    except Refused as exc:
        print(json.dumps(dict(command=args.command, status='REFUSED', reason=exc.args[0])))
        return 2
    except Exception as exc:
        print(json.dumps(dict(command=args.command, status='FAILED', error=type(exc).__name__)))
        return 1
    print(json.dumps(dict(command=args.command, **result), ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

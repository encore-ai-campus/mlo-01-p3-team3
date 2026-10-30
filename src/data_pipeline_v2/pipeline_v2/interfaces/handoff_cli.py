"""Crawl run -> Master ingest handoff, one NiFi TIMER tick on the collector VM (no daemon).

    run_pipeline.py ingest-handoff --config handoff.json

The collector leaves <runs>/handoff/<job_id>.json (schema_version 1) for a completed run. A tick
takes the handoff lock, claims at most `max_jobs` handoffs with an O_EXCL <job_id>.claimed, seals the
run with ingest-prepare (holding the run's writer.lock until sealed), sends the snapshot to the Master
with the configured transfer command and runs the configured remote command, whose forced command
runs ingest-plan then ingest and prints their JSON lines. Only a loaded ingest into an environment
the config names as production writes <run_dir>/pipeline_loaded.json (the collector's prune permit);
then the handoff, its claim and failure record and the local snapshot are removed.

A failure leaves the handoff file and records the attempt in <job_id>.failed; the next tick retries
until `max_attempts`. A claim left by a dead tick (pid gone on this host, or a heartbeat older than
`stale_hours` from another host) counts as a failed attempt and is re-claimed. Re-running is safe:
the snapshot id is fixed by the run's content and the ingest folds observations by observation key.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess

from ..legacy.console import emit
from ..legacy.contracts import now
from ..legacy.errors import PipelineError
from ..legacy.files import atomic_json, confined, lock, read_json, sha_file
from .ingest_cli import completed_run, prepare_run, run_locks

COMMANDS = {'ingest-handoff'}
MARKER = 'pipeline_loaded.json'
HANDOFF_FIELDS = ('job_id', 'run_dir', 'media_manifest', 'created_at', 'checks', 'crawler_commit', 'options')


def load_config(path):
    return load_config_dict(read_json(path))


def load_config_dict(config):
    required = ('runs_root', 'work_dir', 'transfer', 'remote_ingest', 'production_environments')
    if (not isinstance(config, dict) or any(k not in config for k in required)
            or not all(isinstance(config[k], list) and config[k] and all(isinstance(a, str) for a in config[k])
                       for k in ('transfer', 'remote_ingest'))
            or not isinstance(config['production_environments'], list)):
        raise PipelineError('HANDOFF_CONFIG_INVALID')
    config = dict(dict(max_jobs=1, max_attempts=3, stale_hours=6, timeout_seconds=6 * 3600), **config)
    for key in ('max_jobs', 'max_attempts', 'stale_hours', 'timeout_seconds'):
        if type(config[key]) is not int or config[key] < 1:
            raise PipelineError('HANDOFF_CONFIG_INVALID')
    return config


def command(template, **values):
    """Fill {snapshot}, {snapshot_id} and {job_id} in each argument; the command is never a shell line."""
    return [part.format(**values) for part in template]


def run_command(argv, timeout):
    done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    return done.returncode, done.stdout


def remote_result(stdout, snapshot_id):
    """The ingest's final JSON line for this snapshot. ingest-plan and progress lines come first."""
    result = None
    for line in stdout.splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict) and value.get('result') == 'failed':
            raise PipelineError('REMOTE_' + str(value.get('error_code') or 'FAILED'))
        if isinstance(value, dict) and value.get('mode') == 'ingest' and 'loaded' in value:
            result = value
    if result is None:
        raise PipelineError('REMOTE_RESULT_MISSING')
    if result.get('snapshot_id') != snapshot_id:
        raise PipelineError('REMOTE_SNAPSHOT_MISMATCH')
    return result


def sealed_inputs(snapshot):
    return {name[len('input/'):]: info['sha256'] for name, info in read_json(snapshot / 'snapshot.json')['files'].items()
            if name.startswith('input/')}


def current_inputs(run, media):
    """sha256 of the run's source files under the names prepare seals them. The permit lets the collector
    delete the run, so it must describe the files that were loaded, not a run resumed or retried since."""
    sources = {name: run / name for name in ('product_raw.jsonl', 'products.jsonl', 'run_report.json', 'gallery_report.json')}
    if media is not None:
        sources['media_manifest.jsonl'] = media
    return {name: sha_file(path) for name, path in sources.items() if path.is_file()}


def marker(job, result, production, inputs):
    return {'schema_version': 1, 'job_id': job, 'snapshot_id': result['snapshot_id'], 'inputs': inputs,
            'ingestion_run_id': result['ingestion_run_id'], 'target': 'production', 'environment_id': production,
            'loaded_at': now(), 'result': result['result'], 'products': result['products'],
            'raw_confirmed': result['raw_confirmed'], 'failed': result['failed'],
            'image_relations_unavailable': result['image_relations_unavailable'],
            'gallery_missing': result['gallery_missing']}


def alive(pid):
    if type(pid) is not int or pid <= 0:
        return False
    if os.name == 'nt':  # os.kill(pid, 0) would terminate the process on Windows
        import ctypes
        kernel = ctypes.windll.kernel32
        handle = kernel.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        code = ctypes.c_ulong()
        try:
            return bool(kernel.GetExitCodeProcess(handle, ctypes.byref(code))) and code.value == 259  # STILL_ACTIVE
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except (PermissionError, OSError):
        return True
    return True


class Handoff:
    def __init__(self, config, runner=run_command, clock=None, host=None):
        self.config, self.runner = config, runner
        self.root = Path(config['runs_root']).resolve()
        self.queue = self.root / 'handoff'
        self.work = Path(config['work_dir']).resolve()
        self.host = host or socket.gethostname()
        self.clock = clock
        if self.work.is_relative_to(self.root) or self.root.is_relative_to(self.work):
            raise PipelineError('HANDOFF_WORK_NOT_SEPARATE')  # a stale snapshot is removed with rmtree

    def paths(self, job):
        return (self.queue / f'{job}.json', self.queue / f'{job}.claimed', self.queue / f'{job}.failed')

    def failures(self, job):
        path = self.paths(job)[2]
        return read_json(path) if path.is_file() else {'job_id': job, 'attempts': 0, 'history': []}

    def record_failure(self, job, error):
        record = self.failures(job)
        record['attempts'] += 1
        record['history'] = (record['history'] + [{'at': now(), 'error': error}])[-10:]
        record['last_error'] = error
        atomic_json(self.paths(job)[2], record)
        return record

    def stale(self, claim):
        if claim.get('host') == self.host:
            return not alive(claim.get('pid'))
        from datetime import datetime, timezone, timedelta
        try:
            beat = datetime.fromisoformat(str(claim.get('heartbeat')).replace('Z', '+00:00'))
        except ValueError:
            return True
        current = self.clock() if self.clock else datetime.now(timezone.utc)
        return current - beat > timedelta(hours=self.config['stale_hours'])

    def claim(self, job):
        """O_EXCL claim; None if another live tick holds it, 'EXHAUSTED' after max_attempts failures.
        A dead tick's claim is one failed attempt."""
        _, claimed, _ = self.paths(job)
        if claimed.exists():
            try:
                previous = read_json(claimed)
            except (OSError, ValueError, PipelineError):
                previous = {}
            if not self.stale(previous):
                return None
            self.record_failure(job, 'CLAIM_STALE')
            claimed.unlink(missing_ok=True)
        if self.failures(job)['attempts'] >= self.config['max_attempts']:
            return 'EXHAUSTED'
        body = {'job_id': job, 'pid': os.getpid(), 'host': self.host, 'started_at': now(), 'heartbeat': now(),
                'attempt': self.failures(job)['attempts'] + 1}
        try:
            with claimed.open('x', encoding='utf-8') as stream:
                stream.write(json.dumps(body))
                stream.flush()
                os.fsync(stream.fileno())
        except FileExistsError:
            return None
        return body

    def beat(self, job, body, phase):
        body.update(heartbeat=now(), phase=phase)
        atomic_json(self.paths(job)[1], body)

    def document(self, path):
        doc = read_json(path)
        if (not isinstance(doc, dict) or doc.get('schema_version') != 1 or any(k not in doc for k in HANDOFF_FIELDS)
                or doc['job_id'] != path.stem):
            raise PipelineError('HANDOFF_INVALID')
        run = confined(self.root, doc['run_dir']) if not Path(doc['run_dir']).is_absolute() else Path(doc['run_dir']).resolve()
        if not run.is_relative_to(self.root) or not run.is_dir():
            raise PipelineError('HANDOFF_RUN_OUTSIDE_ROOT')
        media = None
        if doc['media_manifest'] is not None:
            media = Path(doc['media_manifest'])
            media = (media if media.is_absolute() else run / media).resolve()
            if not media.is_relative_to(run) or not media.is_file():
                raise PipelineError('HANDOFF_MEDIA_OUTSIDE_RUN')
        return doc, run, media

    def finish(self, job, snapshot):
        for path in self.paths(job):
            path.unlink(missing_ok=True)
        if snapshot is not None:
            shutil.rmtree(snapshot, ignore_errors=True)

    def process(self, path):
        job = path.stem
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}', job):
            return {'job_id': job, 'status': 'FAILED', 'error_code': 'HANDOFF_NAME_INVALID', 'retry': False}
        body = self.claim(job)
        if body is None:
            return None
        if body == 'EXHAUSTED':
            # Left for an operator: fix the cause, then delete <job_id>.failed to allow new attempts.
            return {'job_id': job, 'status': 'EXHAUSTED', 'last_error': self.failures(job).get('last_error')}
        snapshot = None
        try:
            doc, run, media = self.document(path)
            done = run / MARKER
            if done.is_file():
                with run_locks(run, media):
                    permit = read_json(done)
                    if permit.get('job_id') == job and permit.get('inputs') == current_inputs(run, media):
                        self.finish(job, None)  # an earlier tick wrote the permit and died before cleaning up
                        return {'job_id': job, 'status': 'ALREADY_LOADED'}
                    # The run changed after its permit (e.g. an image retry) and was handed off again:
                    # the permit no longer describes it, so withdraw it before resealing.
                    done.unlink()
            snapshot = self.work / job
            if snapshot.exists():
                shutil.rmtree(snapshot)  # a partial or unsent seal; resealing gives the same snapshot id
            self.work.mkdir(parents=True, exist_ok=True)
            self.beat(job, body, 'PREPARE')
            checked, prepared = prepare_run(run, snapshot, media)
            if checked != job:
                raise PipelineError('HANDOFF_JOB_MISMATCH')
            values = dict(snapshot=str(snapshot), snapshot_id=prepared['snapshot_id'], job_id=job)
            self.beat(job, body, 'TRANSFER')
            code, _ = self.runner(command(self.config['transfer'], **values), self.config['timeout_seconds'])
            if code != 0:
                raise PipelineError('TRANSFER_FAILED')
            self.beat(job, body, 'INGEST')
            code, stdout = self.runner(command(self.config['remote_ingest'], **values), self.config['timeout_seconds'])
            result = remote_result(stdout, prepared['snapshot_id'])
            production = result.get('target') if result.get('target') in self.config['production_environments'] else None
            if result.get('loaded') is not True or production is None:
                raise PipelineError('NOT_LOADED' if production else 'NOT_PRODUCTION_TARGET')
            # The run's source files are no longer needed once the ingest confirmed every raw document,
            # provided they are still the sealed ones; checked and written while owning the run again.
            self.beat(job, body, 'MARK')
            with run_locks(run, media):
                inputs = sealed_inputs(snapshot)
                if completed_run(run, media) != job or current_inputs(run, media) != inputs:
                    raise PipelineError('RUN_CHANGED_AFTER_SEAL')
                atomic_json(done, marker(job, result, production, inputs))
                self.finish(job, None)  # inside the lock, so a re-handoff written by the run's owner is not lost
            shutil.rmtree(snapshot, ignore_errors=True)
            return {'job_id': job, 'status': 'LOADED', 'snapshot_id': prepared['snapshot_id'], 'result': result['result']}
        except Exception as exc:
            error = exc.code if isinstance(exc, PipelineError) else type(exc).__name__
            if error == 'RUN_LOCKED':
                # Another owner (an image step importing this run's metadata, a prune) holds the run;
                # waiting is not a failed attempt.
                self.paths(job)[1].unlink(missing_ok=True)
                if snapshot is not None:
                    shutil.rmtree(snapshot, ignore_errors=True)
                return {'job_id': job, 'status': 'WAIT_LOCKED'}
            record = self.record_failure(job, error)
            self.paths(job)[1].unlink(missing_ok=True)
            return {'job_id': job, 'status': 'FAILED', 'error_code': error, 'attempts': record['attempts'],
                    'retry': record['attempts'] < self.config['max_attempts']}

    def tick(self):
        if not self.queue.is_dir():
            return {'result': 'idle', 'jobs': []}
        try:
            with lock(self.queue / '.handoff.lock'):
                jobs = []
                for path in sorted(self.queue.glob('*.json')):
                    if sum(j.get('counted', True) for j in jobs) >= self.config['max_jobs']:
                        break
                    outcome = self.process(path)
                    if outcome is not None:
                        jobs.append(outcome)
                    if outcome is not None and outcome['status'] in {'EXHAUSTED', 'WAIT_LOCKED'}:
                        jobs[-1]['counted'] = False
        except PipelineError as exc:
            if exc.code == 'WRITER_ACTIVE':
                return {'result': 'busy', 'jobs': []}
            raise
        failed = any(j['status'] in {'FAILED', 'EXHAUSTED'} for j in jobs)
        status = {j['status'] for j in jobs}
        result = ('failed' if failed else 'done' if status & {'LOADED', 'ALREADY_LOADED'}
                  else 'waiting' if 'WAIT_LOCKED' in status else 'idle')
        return {'result': result, 'jobs': jobs}


def main(argv, runner=None):
    parser = argparse.ArgumentParser(description='완료된 크롤 실행을 봉인해 Master에서 적재하고 적재 완료 표시를 남김')
    commands = parser.add_subparsers(dest='command', required=True)
    handoff = commands.add_parser('ingest-handoff', help='NiFi TIMER 1회: 인계 파일 처리')
    handoff.add_argument('--config', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = Handoff(load_config(args.config), runner or run_command).tick()
        emit(result)
        return 2 if result['result'] == 'failed' else 0
    except Exception as exc:
        emit({'result': 'failed', 'error_code': exc.code if isinstance(exc, PipelineError) else type(exc).__name__})
        return 2

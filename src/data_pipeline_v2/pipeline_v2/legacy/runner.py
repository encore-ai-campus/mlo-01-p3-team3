"""Snapshot batch orchestration; each observation is independently recoverable.

v2 copy: no event publish. v2 reads raw_products and image state from Mongo itself, so an
observation is complete once its raw document is confirmed (see legacy/README.md).

Observations run on `workers` threads. One observation costs ~35 sequential round trips (majority
journaled Mongo writes, lease renewals, object GET/PUT/read-back), so a single thread waits on the
network almost all the time (server 2026-11-03: 0.5 s per observation, CPU load 0.1). Every
observation is fenced by its own lease and touches only its own ledger row, raw document and audit
files; the only shared external key is a content-addressed image, which _KeyedObjects serializes so
a second observation of the same image sees it stored, exactly as it would after the first one in a
serial run. Each observation counts into its own tally; the tallies, errors and progress lines are
merged in snapshot order, so the report and progress output are the same as a serial run's."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading
import time
from uuid import uuid4

from .contracts import digest, now
from .errors import PipelineError
from .files import atomic_json, rows
from .snapshot import verify
from .ports import IngestionLedger, ImageStore
from .retry import retryable, error_code
from .infrastructure.ingestion_audit import FileAudit
from .ingestion.attempts import Attempts
from .ingestion.observation import check_registration, process

COUNTERS = ("raw_confirmed", "raw_created", "objects_written", "observations_reused", "stages_reused", "raw_reused",
            "image_relations_reused", "image_relations_available", "image_relations_unavailable",
            "gallery_missing", "object_conflicts", "failed")
REPORT_INTERVAL_SECONDS = 1.0


class _KeyedObjects:
    """One object key at a time. Different observations can share a content-addressed image; the
    second waits for the first and then finds it stored (written=False), as in a serial run."""

    def __init__(self, objects):
        self._objects, self._guard, self._locks = objects, threading.Lock(), {}

    def _lock(self, key):
        with self._guard:
            return self._locks.setdefault(key, threading.Lock())

    def ensure(self, key, source, checksum, size):
        with self._lock(key):
            return self._objects.ensure(key, source, checksum, size)

    def verify_stored(self, key, checksum, size):
        with self._lock(key):
            return self._objects.verify_stored(key, checksum, size)

    def __getattr__(self, name):
        return getattr(self._objects, name)


def ingest(snapshot_dir, settings, ledger: IngestionLedger, objects: ImageStore, audit_dir,
           progress=None, sleep=time.sleep, hook=None, repair_raw=False, workers=1, confirmed=None):
    """confirmed: optional sink with add(row) and flush(). Every observation whose raw document is
    confirmed (written now or reused from an earlier run) is added in snapshot order as it is merged,
    and flush() runs when the ingest ends however it ends, so a publisher can follow the confirmed
    raw documents while the ingest is still running (interfaces/ingest_cli.ConfirmedParts)."""
    snapshot_dir, audit_dir = Path(snapshot_dir).resolve(), Path(audit_dir).resolve()
    if type(workers) is not int or workers < 1:
        raise PipelineError("INGEST_WORKERS_INVALID")
    if audit_dir.is_relative_to(snapshot_dir) or snapshot_dir.is_relative_to(audit_dir):
        raise PipelineError("AUDIT_DIRECTORY_NOT_SEPARATE")
    record_proofs = {}
    manifest = verify(snapshot_dir, record_proofs)  # before opening any mutating backend
    run_id = str(uuid4())
    if confirmed is not None and hasattr(confirmed, "run_id"):
        confirmed.run_id = run_id
    report = {"ingestion_run_id": run_id, "snapshot_id": manifest["snapshot_id"], "started_at": now(),
              "products": manifest["product_count"], **{name: 0 for name in COUNTERS},
              "errors": [], "result": "running"}
    audit_dir.mkdir(parents=True, exist_ok=True)
    report_path = audit_dir / "runs" / (run_id + ".json")

    def point(stage):
        if hook:
            hook(stage)

    audit = FileAudit(audit_dir)
    perform = Attempts(settings, ledger, audit, run_id, sleep).perform
    shared_objects = _KeyedObjects(objects) if workers > 1 else objects

    def observe(row):
        """Process one observation into its own tally; progress lines wait for the ordered merge."""
        # products is read by process() for its progress total; only COUNTERS and errors are merged.
        tally, events = {**{name: 0 for name in COUNTERS}, "errors": [], "products": report["products"]}, []

        def notify(stage, key=None, **extra):
            events.append((stage, key, extra))

        process(row, snapshot_dir=snapshot_dir, settings=settings, ledger=ledger,
                objects=shared_objects, audit=audit, manifest=manifest,
                report=tally, perform=perform, point=point, notify=notify,
                repair_raw=repair_raw)
        return row, tally, events

    saved_at = [0.0]

    def merge(result):
        row, tally, events = result
        # Only a clean observation goes into a part: one whose raw is confirmed but that also hit an
        # object conflict or an error would block the snapshot's loaded record, so it must not be
        # published ahead of it either. A later run that resolves it parts it then.
        if (confirmed is not None and tally["raw_confirmed"] and not tally["errors"]
                and not tally["object_conflicts"] and not tally["failed"]):
            confirmed.add(row)
        for name in COUNTERS:
            report[name] += tally[name]
        report["errors"].extend(tally["errors"])
        if progress:
            for stage, key, extra in events:
                if "raw_confirmed" in extra:
                    extra = {**extra, "raw_confirmed": report["raw_confirmed"]}
                progress({"stage": stage, "observation_key": key, **extra})
        # Evidence of progress only; recovery reads the ledger, so one save per second is enough.
        if time.monotonic() - saved_at[0] >= REPORT_INTERVAL_SECONDS:
            atomic_json(report_path, report)
            saved_at[0] = time.monotonic()

    try:
        with ledger.exclusive():
            ledger.snapshot(manifest)
            processed_keys = set()
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ingest") as pool:
                window = deque()
                try:
                    for row in rows(snapshot_dir / "observations.jsonl"):
                        key = row["observation_key"]
                        if key in processed_keys or record_proofs.get(key) != digest(row):
                            raise PipelineError("SNAPSHOT_CHANGED_DURING_INGEST")
                        processed_keys.add(key)
                        window.append(pool.submit(observe, row))
                        # A bounded window keeps memory flat; the head is merged first to keep order.
                        while len(window) > 2 * workers or (window and window[0].done()):
                            merge(window.popleft().result())
                    while window:
                        merge(window.popleft().result())
                except BaseException:
                    for future in window:
                        future.cancel()
                    raise
            if len(processed_keys) != len(record_proofs):
                raise PipelineError("SNAPSHOT_CHANGED_DURING_INGEST")
        report["result"] = "partial" if (report["failed"] or report["errors"] or report["image_relations_unavailable"]
                                          or report["gallery_missing"]) else "completed"
    except KeyboardInterrupt:
        report["result"] = "interrupted"
        raise
    except BaseException:
        report["result"] = "failed"
        raise
    finally:
        if confirmed is not None:
            try:
                # The confirmed raw documents stay valid whether or not the rest of the run went through.
                confirmed.flush()
            except Exception as exc:
                # Never loaded without its parts: the publisher's final load is the loaded keys minus
                # the parts, so a lost part would only be published late, but the run must say so.
                report["errors"].append({"error_code": "CONFIRMED_PARTS_WRITE_FAILED"})
                if report["result"] in ("completed", "partial"):
                    report["result"] = "failed"
                    report["finished_at"] = now()
                    atomic_json(report_path, report)
                    raise PipelineError("CONFIRMED_PARTS_WRITE_FAILED") from exc
        report["finished_at"] = now()
        atomic_json(report_path, report)
    return report

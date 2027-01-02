"""Scoped board-sweep admission and durable retry, independent of monitor acknowledgement.

Only the named monitor sweep opts in. No timer, board writer, cancellation or worker-lifetime
policy lives here. All board/ledger observations are read-only; the only writer is our own
profile-local retry database. Incomplete/unknown observations fail closed.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from hermes_constants import get_hermes_home
from hermes_time import now as _hermes_now

SWEEP_NAME = "kanban-board-sweep"
WRITER_NAME = "kanban-block-watch"

if TYPE_CHECKING:
    from cron.monitor import MonitorOutcome


@dataclass(frozen=True)
class Snapshot:
    board: str
    conflicts: tuple[str, ...]
    revision: str | None


@dataclass
class Admission:
    early: tuple | None = None
    monitor: MonitorOutcome | None = None


def is_sweep(job: dict) -> bool:
    from cron.monitor import job_has_monitor

    return (
        job.get("name") == SWEEP_NAME
        and job_has_monitor(job)
        and not job.get("no_agent")
    )


def board_path() -> Path:
    from hermes_cli.kanban_db import kanban_db_path

    return kanban_db_path().resolve()


def _readonly(path: Path):
    # mode=ro never creates or migrates the source. No recovery or liveness mutation here.
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1)
    conn.execute("PRAGMA query_only=ON")
    return conn


def observe(job: dict) -> Snapshot:
    home = get_hermes_home().resolve()
    # Same supported control-character decoding as jobs._parse_jobs_file, but NEVER auto-repair.
    data = json.loads(
        (home / "cron" / "jobs.json").read_text(encoding="utf-8-sig"), strict=False
    )
    jobs = data.get("jobs") if isinstance(data, dict) else data
    if not isinstance(jobs, list) or any(not isinstance(j, dict) for j in jobs):
        raise ValueError("unreadable writer inventory")
    writers = [j.get("id") for j in jobs if j.get("name") == WRITER_NAME]
    if len(writers) != 1 or not isinstance(writers[0], str) or not writers[0]:
        raise ValueError("writer identity missing or ambiguous")
    with closing(_readonly(home / "cron" / "executions.db")) as db:
        conflicts = tuple(
            row[0]
            for row in db.execute(
                "SELECT id FROM executions WHERE job_id=? AND status IN ('claimed','running') "
                "AND id<>? ORDER BY id",
                (writers[0], str(job.get("execution_id") or "")),
            )
        )
    path = board_path()
    if conflicts:
        # A known writer hold must not pay for a board census or wait on its board transaction.
        return Snapshot(str(path), conflicts, None)
    digest = hashlib.sha256()
    with closing(_readonly(path)) as db:
        # Audit state, not worker quiescence: leases, heartbeats and process bindings
        # may advance throughout a stable scan. Terminal history is not an audit target.
        db.execute("BEGIN")
        telemetry_fields = {
            "claim_lock",
            "claim_expires",
            "worker_pid",
            "worker_started_at",
            "last_heartbeat_at",
            "current_run_id",
            "session_id",
        }
        tasks = db.execute(
            "SELECT * FROM tasks WHERE status NOT IN ('done','archived') ORDER BY id"
        )
        columns = [
            i
            for i, column in enumerate(tasks.description)
            if column[0] not in telemetry_fields
        ]
        digest.update(b"tasks")
        for row in tasks:
            digest.update(
                json.dumps(
                    [row[i] for i in columns], ensure_ascii=True, separators=(",", ":")
                ).encode()
            )
            digest.update(b"\n")
        # Retain semantic history, including change-and-change-back, but never hash
        # execution telemetry. Unknown event kinds remain fail-closed evidence barriers.
        events = db.execute(
            "SELECT e.* FROM task_events e JOIN tasks t ON t.id=e.task_id "
            "WHERE t.status NOT IN ('done','archived') "
            "AND e.kind NOT IN ('heartbeat','worker_bound','worker_registered','spawned',"
            "'claimed','claim_extended','reclaimed','timed_out','stale','reconciled','gave_up',"
            "'terminal_worker_reaped','archive_worker_termination','respawn_guarded',"
            "'skipped_nonspawnable','reclaim_deferred','claim_rejected','owner_admitted') ORDER BY e.id"
        )
        digest.update(b"task_events")
        for row in events:
            digest.update(
                json.dumps(row, ensure_ascii=True, separators=(",", ":")).encode()
            )
            digest.update(b"\n")
    return Snapshot(str(path), conflicts, digest.hexdigest())


def next_tick(job: dict) -> str:
    from cron.jobs import compute_next_run

    value = compute_next_run(
        job.get("schedule") or {}, last_run_at=_hermes_now().isoformat(), timezone=job
    )
    if not value:
        raise ValueError("no existing next tick")
    return value


def _stamp(value: str) -> str:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("tick must carry a timezone")
    return parsed.astimezone(UTC).isoformat()


class Store:
    """SQLite CAS record. Keep a tombstone after completion to reject same-tick re-admission."""

    def __init__(self):
        from cron.jobs import _ensure_cron_dir

        home = get_hermes_home().resolve()
        _ensure_cron_dir(home / "cron")
        self.path = home / "cron" / "sweep-retry.db"
        with closing(self.connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS retries (job_id TEXT PRIMARY KEY, "
                "version INTEGER NOT NULL, execution_id TEXT NOT NULL, tick TEXT NOT NULL, "
                "pending INTEGER NOT NULL, payload TEXT NOT NULL)"
            )

    def connect(self):
        db = sqlite3.connect(self.path, timeout=0.1)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        return db

    def read(self, job_id):
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT * FROM retries WHERE job_id=?", (job_id,)
            ).fetchone()
            return dict(row) if row is not None else None

    def claim(self, job_id, execution_id, tick, payload, expected_version):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT * FROM retries WHERE job_id=?", (job_id,)
            ).fetchone()
            version = old["version"] if old else 0
            if version != expected_version or (old and old["tick"] >= tick):
                return None
            payload = dict(
                payload,
                attempt=(
                    json.loads(old["payload"])["attempt"] + 1
                    if old and old["pending"]
                    else 1
                ),
            )
            db.execute(
                "INSERT INTO retries VALUES (?, ?, ?, ?, 1, ?) "
                "ON CONFLICT(job_id) DO UPDATE SET version=excluded.version, "
                "execution_id=excluded.execution_id, tick=excluded.tick, pending=1, "
                "payload=excluded.payload",
                (
                    job_id,
                    version + 1,
                    execution_id,
                    tick,
                    json.dumps(payload, sort_keys=True),
                ),
            )
        saved = self.read(job_id)
        if (
            saved is None
            or saved["version"] != version + 1
            or saved["execution_id"] != execution_id
            or saved["pending"] != 1
        ):
            raise RuntimeError("retry commit readback failed")
        return saved

    def annotate(self, job_id, version, execution_id, **updates):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM retries WHERE job_id=?", (job_id,)
            ).fetchone()
            if (
                row is None
                or row["version"] != version
                or row["execution_id"] != execution_id
                or row["pending"] != 1
            ):
                raise RuntimeError("retry ownership changed")
            payload = json.dumps(
                dict(json.loads(row["payload"]), **updates), sort_keys=True
            )
            db.execute("UPDATE retries SET payload=? WHERE job_id=?", (payload, job_id))
        saved = self.read(job_id)
        if saved != dict(row, payload=payload):
            raise RuntimeError("retry update readback failed")
        return saved

    def clear(self, job_id, version, execution_id):
        with closing(self.connect()) as db, db:
            changed = db.execute(
                "UPDATE retries SET pending=0 WHERE job_id=? AND version=? "
                "AND execution_id=? AND pending=1",
                (job_id, version, execution_id),
            ).rowcount
        saved = self.read(job_id)
        return bool(
            changed
            and saved
            and saved["version"] == version
            and saved["execution_id"] == execution_id
            and saved["pending"] == 0
        )


def _receipt(job, reason, saved=None, snapshot=None, *, error=None):
    from cron.scheduler import SILENT_MARKER

    payload = json.loads(saved["payload"]) if saved else {}
    receipt = dict(
        payload,
        audit_complete=False,
        reason=reason,
        retry_armed=bool(saved and saved["pending"] == 1),
        job_id=job.get("id"),
        originating_execution=payload.get("originating_execution"),
        observation_time=_hermes_now().isoformat(),
        source_card_writes=0,
        conflicting_executions=list(snapshot.conflicts) if snapshot else [],
        board_revision=snapshot.revision if snapshot else payload.get("board_revision"),
        error=error,
    )
    text = json.dumps(receipt, sort_keys=True)
    return (error is None, text, SILENT_MARKER if error is None else "", error)


def prepare(job: dict, monitor) -> Admission:
    """Called inside the existing guarded fire; one attempt per existing scheduled instant."""
    job.pop("_sweep_admission", None)
    store = saved = before = None
    try:
        store = Store()
        old = store.read(job["id"])
        retry = bool(old and old["pending"])
        tick = _stamp(
            str(job.get("_scheduled_instant") or job.get("next_run_at") or "")
        )
        execution_id = str(job.get("execution_id") or "")
        if not execution_id:
            raise ValueError("missing sweep execution identity")
        eligible = next_tick(job)
        # A duplicate/older fire must never overwrite the current owner, even after completion.
        if old and old["tick"] >= tick:
            return Admission(early=_receipt(job, "already_attempted_tick", old))
        if (
            old
            and retry
            and tick < _stamp(json.loads(old["payload"])["next_eligible_tick"])
        ):
            return Admission(early=_receipt(job, "not_yet_eligible", old))
        observation_error = None
        try:
            before = observe(job)
        except (
            OSError,
            ValueError,
            sqlite3.Error,
            RuntimeError,
            KeyError,
            TypeError,
        ) as exc:
            observation_error = type(exc).__name__
        payload = dict(
            originating_execution=(
                json.loads(old["payload"])["originating_execution"]
                if old and retry
                else execution_id
            ),
            monitor_hash=(job.get("monitor_state") or {}).get("last_output_hash"),
            reason=(
                "writer_or_board_unreadable"
                if observation_error
                else "conflicting_writer"
                if before and before.conflicts
                else "audit_incomplete"
            ),
            next_eligible_tick=eligible,
            board_revision=before.revision if before else None,
            board=before.board if before else None,
            observation_time=_hermes_now().isoformat(),
            observation_error=observation_error,
            conflicting_executions=list(before.conflicts) if before else [],
        )
        # Reserve BEFORE monitor acknowledgement, so a crash can't consume the only change.
        saved = store.claim(
            job["id"], execution_id, tick, payload, old["version"] if old else 0
        )
        if saved is None:
            return Admission(
                early=_receipt(job, "superseded", error="retry ownership changed")
            )
        if observation_error:
            return Admission(
                early=_receipt(job, "writer_or_board_unreadable", saved, error=None)
            )
        if before is None:
            raise RuntimeError("missing observation")
        if before.conflicts:
            return Admission(early=_receipt(job, "conflicting_writer", saved, before))
        outcome = monitor(job, force=retry)
        if not outcome.ok:
            return Admission(
                early=_pending(
                    job, "monitor_failed", saved, before, error="sweep monitor failed"
                )
            )
        after = observe(job)
        if after != before:
            return Admission(early=_pending(job, "snapshot_changed", saved, after))
        if not outcome.changed and not retry:
            # A fresh identical observation with NO prior pending audit preserves normal suppression.
            if not store.clear(job["id"], saved["version"], execution_id):
                raise RuntimeError("no-change reservation settlement failed")
            return Admission(monitor=outcome)
        # Persist the freshly observed monitor hash, never reuse a stale injected snapshot.
        store.annotate(
            job["id"],
            saved["version"],
            execution_id,
            monitor_hash=outcome.output_hash,
            board_revision=after.revision,
            board=after.board,
        )
        job["_sweep_admission"] = dict(
            version=saved["version"],
            execution_id=execution_id,
            board_revision=after.revision,
            board=after.board,
        )
        outcome.context_block = (outcome.context_block or "") + (
            "\n\n## Read-only sweep audit contract\n"
            "Do not wait for a writer or mutate source cards. If the audit is incomplete, say so. "
            "For a complete audit, finish with ONLY a JSON object containing audit_complete=true, "
            f"board_revision={json.dumps(after.revision)}, and source_card_writes=0. "
            "The scheduler independently rechecks the board and writer before clearing the retry.\n"
        )
        return Admission(monitor=outcome)
    except (
        OSError,
        ValueError,
        sqlite3.Error,
        RuntimeError,
        KeyError,
        TypeError,
    ) as exc:
        # No armed claim on a write/readback error. Any committed record remains pending on disk.
        return Admission(
            early=_receipt(job, "retry_state_error", error=type(exc).__name__)
        )


def _pending(job, reason, saved, snapshot=None, *, error=None):
    """Commit the incomplete reason under the current owner BEFORE emitting its receipt."""
    saved = Store().annotate(
        job["id"], saved["version"], saved["execution_id"], reason=reason
    )
    return _receipt(job, reason, saved, snapshot, error=error)


def finish(job: dict, result: dict):
    """Only a verified complete audit may clear its own version; failures leave retry durable."""
    token = job.get("_sweep_admission")
    if not token:
        return None
    store = None
    try:
        store = Store()
        saved = store.read(job["id"])
        if (
            not saved
            or saved["version"] != token["version"]
            or saved["execution_id"] != token["execution_id"]
        ):
            return _receipt(job, "superseded", error="retry ownership changed")
        snapshot = observe(job)
        if (
            snapshot.conflicts
            or snapshot.revision != token["board_revision"]
            or snapshot.board != token["board"]
        ):
            return _pending(job, "snapshot_changed", saved, snapshot)
        try:
            audit = json.loads(result.get("final_response") or "")
        except (json.JSONDecodeError, TypeError):
            audit = None
        if (
            result.get("completed") is not True
            or result.get("failed")
            or result.get("error")
            or not isinstance(audit, dict)
            or audit.get("audit_complete") is not True
            or audit.get("board_revision") != snapshot.revision
            or type(audit.get("source_card_writes")) is not int
            or audit["source_card_writes"] != 0
        ):
            return _pending(job, "audit_unverified", saved, snapshot)
        if not store.clear(job["id"], token["version"], token["execution_id"]):
            raise RuntimeError("audit settlement readback failed")
        return None

    except (
        OSError,
        ValueError,
        sqlite3.Error,
        RuntimeError,
        KeyError,
        TypeError,
    ) as exc:
        return _receipt(job, "retry_state_error", error=type(exc).__name__)

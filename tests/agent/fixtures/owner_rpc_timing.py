"""Offline timing fixture: real worker RPC/journal and SQLite, private in-memory wire.

Run from the repo root: python -m tests.agent.fixtures.owner_rpc_timing --output trace.json
No daemon, discovery, credentials, inference or live profile is used. This is NOT a
production profiler: authentication, sockets and process identity are outside its scope.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from dataclasses import asdict
import json
from pathlib import Path
import queue
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import uuid

from agent.runtime_session_store import (
    RuntimeSessionStore,
    WorkerPersistenceError,
    WorkerRPC,
    _OwnerLink,
)
from gateway.session_managed_worker import _settle_lost
from persistence_assembly import open_persistence, profile_scope
from tests.fixtures.storage_seed import seed_session

STAGES = (
    "control_queued",
    "control_handled",
    "persist_received",
    "db_dispatch_start",
    "db_dispatch_end",
    "reply_queued",
    "reply_sent",
    "worker_receive",
    "journal_ack",
    "receipt_wait_start",
    "receipt_timeout",
)
WATCHDOG_SECONDS = 10
RECEIPT_SECONDS = 0.01  # test-only: production still calls receive(20)


class TimingWire:
    """One private duplex wire; owner work is scheduled on the scenario's event loop."""

    def __init__(self, loop, db, trace, *, delayed):
        self.loop, self.db, self.trace, self.delayed = loop, db, trace, delayed
        self.incoming = queue.Queue()
        self.committed = threading.Event()
        self.release = asyncio.Event()
        self.sent = threading.Event()
        self.tasks = []
        self.sends = 0
        self.closed = False

    def mark(self, stage):
        self.trace["stages_ns"][stage] = time.monotonic_ns()

    def send(self, raw):
        if self.closed:
            raise OSError("private_wire_closed")
        request = json.loads(raw)
        self.sends += 1
        self.mark("control_queued")
        self.loop.call_soon_threadsafe(self._schedule, request)

    def _schedule(self, request):
        self.mark("control_handled")
        queued = time.monotonic_ns()
        self.loop.call_soon(
            lambda: self.trace.update(event_loop_lag_ns=time.monotonic_ns() - queued)
        )
        self.tasks.append(asyncio.create_task(self._handle(request)))

    async def _handle(self, request):
        assert request["method"] == "worker.persist"
        self.mark("persist_received")

        def dispatch():
            self.mark("db_dispatch_start")
            result = self.db.worker_executions.persist_operation(**request["params"])
            self.mark("db_dispatch_end")  # API returned: its transaction has committed
            return result

        try:
            result = await asyncio.to_thread(dispatch)
            self.mark("reply_queued")
            self.committed.set()
            if self.delayed:
                await asyncio.wait_for(self.release.wait(), WATCHDOG_SECONDS)
            self.mark("reply_sent")
            self.incoming.put(json.dumps({"id": request["id"], "result": result}))
        finally:
            # Unblock the test watchdog even when the owner fails; awaiting the task
            # below still propagates its exception rather than turning it into evidence.
            self.sent.set()

    def recv(self):
        raw = self.incoming.get(timeout=WATCHDOG_SECONDS)
        if raw is None:
            raise OSError("private_wire_closed")
        self.mark(
            "worker_receive"
        )  # reader received bytes, not a caller acknowledgement
        return raw

    def close(self):
        self.closed = True
        self.incoming.put(None)


class BudgetLink(_OwnerLink):
    """Shorten only this fixture's post-commit wait; never patch production's literal."""

    def receive(self, timeout):
        assert timeout == 20
        assert self.ws.committed.wait(WATCHDOG_SECONDS), "owner did not commit"
        self.ws.mark("receipt_wait_start")
        if not self.ws.delayed:
            return super().receive(WATCHDOG_SECONDS)
        try:
            return super().receive(RECEIPT_SECONDS)
        except TimeoutError:
            self.ws.mark("receipt_timeout")
            # The late reply is causally AFTER timeout, not a scheduler/sleep race.
            self.ws.loop.call_soon_threadsafe(self.ws.release.set)
            assert self.ws.sent.wait(WATCHDOG_SECONDS), "owner did not release reply"
            raise


class PrivateRPC(WorkerRPC):
    """Bypass discovery/auth only; keep production send/receive/no-resend/drop logic."""

    def __init__(self, home, wire):
        super().__init__(home)
        self.wire = wire
        self.links = []

    def _connection(self):
        if self.link is None:
            self.link = BudgetLink(self.wire)
            self.links.append(self.link)
        return self.link


class TimedJournal(RuntimeSessionStore):
    def _save(self, journal):
        super()._save(journal)
        if hasattr(self, "trace") and not journal["pending"]:
            self.trace["stages_ns"]["journal_ack"] = time.monotonic_ns()


async def scenario(home: Path, *, delayed: bool):
    """Return allowlisted timing + boolean/count proof, never the request or result."""
    home.mkdir(mode=0o700)
    db = open_persistence(profile_scope(home=home))
    store = rpc = wire = None
    try:
        seed_session(db, "private-session", "test")
        epoch = db.runtime.begin_epoch(instance_id="offline-timing")
        admission = db.admissions.admit(
            epoch=epoch,
            principal_id="private-principal",
            session_id="private-session",
            request_id="first",
            payload={"text": "synthetic"},
        )[0]
        row = db.admissions.claim(epoch=epoch, session_id="private-session")
        follower = db.admissions.admit(
            epoch=epoch,
            principal_id="private-principal",
            session_id="private-session",
            request_id="next",
            payload={"text": "synthetic"},
        )[0]
        scope = asdict(
            db.worker_executions.reserve_for_admission(
                epoch=epoch,
                admission_id=admission.admission_id,
                principal_id="private-principal",
                profile_id="private",
                pid=4242,
                birth=1.0,
                secret="offline-only-reservation-secret",
                owner=None,
            )
        )
        # Never export the admission-derived execution id: map it to an opaque run id.
        trace = {
            "execution_id": uuid.uuid4().hex,
            "sequence": 1,
            "operation": "usage.main",
            "delayed": delayed,
            "event_loop_lag_ns": None,
            "stages_ns": dict.fromkeys(STAGES),
            "injected_receipt_budget_ns": int(RECEIPT_SECONDS * 1e9)
            if delayed
            else None,
        }
        wire = TimingWire(asyncio.get_running_loop(), db, trace, delayed=delayed)
        rpc = PrivateRPC(home, wire)
        assignment = {
            k: scope[k] for k in ("epoch", "execution_id", "session_id", "generation")
        }
        store = TimedJournal(rpc, assignment, home / "private-outbox")
        store.trace = trace
        outcome = "success"
        try:
            await asyncio.wait_for(
                asyncio.to_thread(
                    store.queue_token_counts, "private-session", input_tokens=7
                ),
                WATCHDOG_SECONDS,
            )
        except TimeoutError as exc:
            if str(exc) != "worker_receipt_timeout":
                raise
            outcome = "timeout"
        await asyncio.gather(*wire.tasks)  # surface owner exceptions before any verdict
        disk = json.loads(store.path.read_text())
        sends_before_guard = wire.sends
        sticky = False
        if delayed and outcome == "timeout":
            try:
                await asyncio.to_thread(store.flush_token_counts)
            except WorkerPersistenceError as exc:
                sticky = str(exc) == "worker_receipt_timeout"
            try:
                await asyncio.to_thread(
                    store.queue_token_counts, "private-session", input_tokens=11
                )
            except WorkerPersistenceError:
                pass
            # Same private bound-owner loss path as execute_managed. This is NOT an
            # inference replay: no model or child process exists in this fixture.
            await _settle_lost(
                SimpleNamespace(persistence=db),
                {"admission_id": row.admission_id},
                scope,
                None,
            )
        with sqlite3.connect(f"file:{home / 'state.db'}?mode=ro", uri=True) as conn:
            receipts = conn.execute(
                "SELECT COUNT(*) FROM worker_receipts WHERE execution_id=? AND sequence=1",
                (scope["execution_id"],),
            ).fetchone()[0]
            tokens = conn.execute(
                "SELECT input_tokens FROM sessions WHERE id=?", ("private-session",)
            ).fetchone()[0]
        disk_after = json.loads(store.path.read_text())
        trace["proof"] = {
            "outcome": outcome,
            "send_count": wire.sends,
            "receipt_count": receipts,
            "mutation_applied_once": tokens == 7,
            "pending_count": len(disk_after["pending"]),
            "journal_unchanged_by_guard": disk_after == disk == store.journal,
            "sticky_error": sticky and store.failure == "worker_receipt_timeout",
            "no_implicit_resend": wire.sends == sends_before_guard == 1,
            "link_dropped": rpc.link is None,
            "admission_status": db.admissions.get(
                admission_id=row.admission_id
            ).status.value,
            "follower_status": db.admissions.get(
                admission_id=follower.admission_id
            ).status.value,
        }
        if delayed:
            from persistence.core.errors import UnknownExecution

            trace["proof"]["fifo_paused"] = False
            try:
                db.admissions.claim(epoch=epoch, session_id="private-session")
            except UnknownExecution:
                trace["proof"]["fifo_paused"] = True
        return trace
    finally:
        if wire is not None:
            wire.release.set()
        if store is not None:
            # close must still release its private outbox lock when the error is sticky.
            with contextlib.suppress(WorkerPersistenceError):
                store.close()
        if rpc is not None:
            rpc.close()
            for link in rpc.links:
                link.reader.join(WATCHDOG_SECONDS)
                assert not link.reader.is_alive(), "private reader leaked"
        if wire is not None:
            await asyncio.gather(*wire.tasks)
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="owner-rpc-timing-") as root:
        traces = [
            asyncio.run(scenario(Path(root) / name, delayed=delayed))
            for name, delayed in (("normal", False), ("delayed", True))
        ]
    args.output.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "scope": "offline-in-memory-wire",
                "requests": traces,
            },
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    main()

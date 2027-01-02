"""ALF-15200: scoped sweep admission, durable next-tick retry, no board writes."""

import importlib
import json
import sqlite3
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

NOW = datetime(2026, 12, 27, 8, 0, tzinfo=UTC)


@pytest.fixture
def sweep(tmp_path, monkeypatch):
    from cron import sweep_retry as s
    from cron.monitor import MonitorOutcome

    home = tmp_path / "profile"
    (home / "cron").mkdir(parents=True)
    monkeypatch.setattr(s, "get_hermes_home", lambda: home)
    monkeypatch.setattr(s, "_hermes_now", lambda: NOW)
    monkeypatch.setattr(s, "next_tick", lambda job: "2026-12-27T08:05:00+00:00")
    job = dict(
        id="sweep",
        name="kanban-board-sweep",
        execution_id="own",
        monitor_script="scan.py",
        schedule={"kind": "cron", "expr": "*/5 * * * *"},
        _scheduled_instant=NOW.isoformat(),
    )
    snapshot = s.Snapshot("board", (), "revision-1")
    monkeypatch.setattr(s, "observe", lambda job: snapshot)
    calls = []

    def monitor(job, *, force=False):
        calls.append(force)
        return MonitorOutcome(
            ok=True, changed=True, context_block="fresh", output_hash="hash"
        )

    return SimpleNamespace(
        s=s, job=job, home=home, snapshot=snapshot, calls=calls, monitor=monitor
    )


@pytest.mark.parametrize(
    "event_kind",
    ["heartbeat", "worker_bound", "worker_registered", "claimed", "claim_extended"],
)
def test_lifecycle_event_does_not_invalidate_stable_audit(
    sweep, monkeypatch, event_kind
):
    """F1: real SQLite telemetry between both admission and settlement reads."""
    x = sweep
    real_observe = importlib.reload(x.s).observe
    monkeypatch.setattr(x.s, "get_hermes_home", lambda: x.home)
    monkeypatch.setattr(x.s, "_hermes_now", lambda: NOW)
    monkeypatch.setattr(x.s, "next_tick", lambda job: "2026-12-27T08:05:00+00:00")
    board = x.home / "board.db"
    monkeypatch.setattr(x.s, "board_path", lambda: board)
    with sqlite3.connect(board) as db:
        db.execute(
            "CREATE TABLE tasks (id TEXT, status TEXT, body TEXT, "
            "last_heartbeat_at INTEGER, claim_expires INTEGER, current_run_id INTEGER)"
        )
        db.execute("INSERT INTO tasks VALUES ('park', 'scheduled', 'hold', 1, 2, 3)")
        db.execute(
            "CREATE TABLE task_events (id INTEGER PRIMARY KEY, task_id TEXT, "
            "kind TEXT, payload TEXT, created_at INTEGER)"
        )
    (x.home / "cron" / "jobs.json").write_text(
        json.dumps({"jobs": [{"id": "writer", "name": "kanban-block-watch"}, x.job]})
    )
    with sqlite3.connect(x.home / "cron" / "executions.db") as db:
        db.execute("CREATE TABLE executions (id TEXT, job_id TEXT, status TEXT)")
    monkeypatch.setattr(x.s, "observe", real_observe)

    def telemetry():
        with sqlite3.connect(board) as db:
            db.execute(
                "INSERT INTO task_events (task_id, kind, payload, created_at) "
                "VALUES ('park', ?, '{\"pid\":42}', 4)",
                (event_kind,),
            )
            db.execute(
                "UPDATE tasks SET last_heartbeat_at=4, claim_expires=5, current_run_id=6"
            )

    def monitor(job, *, force=False):
        telemetry()
        return x.monitor(job, force=force)

    admitted = x.s.prepare(x.job, monitor)
    assert admitted.early is None, admitted.early
    revision = x.job["_sweep_admission"]["board_revision"]
    telemetry()
    result = {
        "completed": True,
        "final_response": json.dumps(
            {
                "audit_complete": True,
                "board_revision": revision,
                "source_card_writes": 0,
            }
        ),
    }
    assert x.s.finish(x.job, result) is None
    assert x.s.Store().read("sweep")["pending"] == 0
    # Terminal task history is unrelated; meaningful park state still invalidates.
    stable = real_observe(x.job)
    with sqlite3.connect(board) as db:
        db.execute("INSERT INTO tasks VALUES ('old', 'done', 'history', 1, 2, 3)")
        db.execute("INSERT INTO task_events (task_id, kind) VALUES ('old', 'edited')")
    assert real_observe(x.job) == stable
    with sqlite3.connect(board) as db:
        db.execute("UPDATE tasks SET body='new hold' WHERE id='park'")
    assert real_observe(x.job) != stable
    with sqlite3.connect(board) as db:
        db.execute("UPDATE tasks SET body='hold' WHERE id='park'")
        db.execute("INSERT INTO task_events (task_id, kind) VALUES ('park', 'edited')")
    changed_back = real_observe(x.job)
    assert changed_back != stable
    with sqlite3.connect(board) as db:
        db.execute("UPDATE tasks SET status='ready' WHERE id='park'")
    assert real_observe(x.job) != changed_back


def test_conflicting_writer_yields_before_monitor_and_excludes_own(sweep, monkeypatch):
    x = sweep
    monkeypatch.setattr(
        x.s, "observe", lambda job: x.s.Snapshot("board", ("writer-1",), "r1")
    )
    outcome = x.s.prepare(x.job, x.monitor)
    assert outcome.early[0] is True
    receipt = json.loads(outcome.early[1])
    assert receipt["audit_complete"] is False
    assert receipt["retry_armed"] is True
    assert receipt["conflicting_executions"] == ["writer-1"]
    assert receipt["next_eligible_tick"] == "2026-12-27T08:05:00+00:00"
    assert x.calls == []
    assert x.s.Store().read("sweep")["pending"] == 1


def test_two_ticks_and_duplicate_same_tick_do_not_busy_wait(sweep, monkeypatch):
    x = sweep
    monkeypatch.setattr(
        x.s, "observe", lambda job: x.s.Snapshot("board", ("writer",), "r")
    )
    assert x.s.prepare(x.job, x.monitor).early
    before = x.s.Store().read("sweep")
    assert x.s.prepare(dict(x.job, execution_id="duplicate"), x.monitor).early
    assert x.s.Store().read("sweep") == before
    later = dict(
        x.job, execution_id="next", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )
    assert x.s.prepare(later, x.monitor).early
    assert json.loads(x.s.Store().read("sweep")["payload"])["attempt"] == 2
    assert x.calls == []


def test_unchanged_pending_admits_fresh_monitor_then_verified_clear(sweep):
    x = sweep
    admitted = x.s.prepare(x.job, x.monitor)
    assert admitted.early is None
    assert x.calls == [False]
    later = dict(
        x.job, execution_id="retry", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )
    assert x.s.prepare(later, x.monitor).early is None
    assert x.calls == [False, True]
    result = {
        "completed": True,
        "final_response": json.dumps(
            {
                "audit_complete": True,
                "board_revision": "revision-1",
                "source_card_writes": 0,
            }
        ),
    }
    assert x.s.finish(later, result) is None
    assert x.s.Store().read("sweep")["pending"] == 0


def test_mid_read_revision_change_yields(sweep, monkeypatch):
    x = sweep
    snapshots = iter([x.snapshot, x.s.Snapshot("board", (), "revision-2")])
    monkeypatch.setattr(x.s, "observe", lambda job: next(snapshots))
    result = x.s.prepare(x.job, x.monitor)
    assert json.loads(result.early[1])["reason"] == "snapshot_changed"
    assert x.s.Store().read("sweep")["pending"] == 1


@pytest.mark.parametrize(
    "result",
    [
        {"completed": False, "final_response": ""},
        {"completed": True, "final_response": "audit maybe complete"},
        {
            "completed": True,
            "final_response": '{"audit_complete":true,"board_revision":"stale","source_card_writes":0}',
        },
        {"completed": True, "error": "interrupted", "final_response": "{}"},
    ],
)
def test_incomplete_or_unverified_result_never_clears(sweep, result):
    x = sweep
    x.s.prepare(x.job, x.monitor)
    early = x.s.finish(x.job, result)
    assert json.loads(early[1])["audit_complete"] is False
    assert x.s.Store().read("sweep")["pending"] == 1


def test_restart_two_profiles_and_late_settle_preserve_new_owner(sweep, monkeypatch):
    x = sweep
    x.s.prepare(x.job, x.monitor)
    old = dict(x.job)
    later = dict(
        x.job, execution_id="next", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )
    x.s.prepare(later, x.monitor)
    old_token = old["_sweep_admission"]
    assert not x.s.Store().clear(
        "sweep", old_token["version"], old_token["execution_id"]
    )
    assert x.s.Store().read("sweep")["execution_id"] == "next"
    store = x.s.Store()
    assert store.read("sweep")["pending"] == 1
    other = x.home.parent / "other"
    (other / "cron").mkdir(parents=True)
    monkeypatch.setattr(x.s, "get_hermes_home", lambda: other)
    assert x.s.Store().read("sweep") is None


def test_persistence_failure_has_no_false_armed_receipt(sweep, monkeypatch):
    x = sweep
    monkeypatch.setattr(
        x.s, "observe", lambda job: x.s.Snapshot("board", ("writer",), "r")
    )

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(x.s.Store, "claim", fail)
    result = x.s.prepare(x.job, x.monitor)
    assert result.early[0] is False
    assert json.loads(result.early[1])["retry_armed"] is False
    assert x.calls == []


def test_normal_suppression_and_other_jobs_unchanged(sweep):
    from cron.monitor import MonitorOutcome

    x = sweep

    def unchanged(job, *, force=False):
        assert not force
        return MonitorOutcome(ok=True, changed=False, output_hash="hash")

    assert x.s.prepare(x.job, unchanged).monitor.changed is False
    assert x.s.Store().read("sweep")["pending"] == 0
    assert not x.s.is_sweep(dict(x.job, name="other"))


def test_readonly_census_preserves_110_park_classifications(sweep, monkeypatch):
    x = sweep
    board = x.home / "board.db"
    classes = ["hold"] * 56 + ["dependency"] * 29 + ["wake"] * 19 + ["ledger"] * 6
    with sqlite3.connect(board) as db:
        db.execute("CREATE TABLE tasks (id TEXT, status TEXT, body TEXT)")
        db.execute("CREATE TABLE task_events (id INTEGER, task_id TEXT, kind TEXT)")
        db.executemany(
            "INSERT INTO tasks VALUES (?, ?, ?)",
            [(str(n), "scheduled", c) for n, c in enumerate(classes)],
        )
    (x.home / "cron" / "jobs.json").write_text(
        json.dumps({"jobs": [{"id": "writer", "name": "kanban-block-watch"}, x.job]})
    )
    ledger = x.home / "cron" / "executions.db"
    with sqlite3.connect(ledger) as db:
        db.execute("CREATE TABLE executions (id TEXT, job_id TEXT, status TEXT)")
        db.executemany(
            "INSERT INTO executions VALUES (?, ?, ?)",
            [
                ("own", "writer", "running"),
                ("done", "writer", "completed"),
                ("unrelated", "other", "running"),
            ],
        )
    monkeypatch.setattr(x.s, "board_path", lambda: board)
    # Restore the real observation seam, not the fixture's fake.
    real_observe = importlib.reload(x.s).observe
    monkeypatch.setattr(x.s, "get_hermes_home", lambda: x.home)
    monkeypatch.setattr(x.s, "board_path", lambda: board)
    before = board.read_bytes()
    observed = real_observe(x.job)
    assert observed.conflicts == ()
    assert board.read_bytes() == before
    with sqlite3.connect(board) as db:
        assert db.execute(
            "SELECT body, COUNT(*) FROM tasks GROUP BY body"
        ).fetchall() == [("dependency", 29), ("hold", 56), ("ledger", 6), ("wake", 19)]
        assert db.execute("SELECT COUNT(*) FROM task_events").fetchone()[0] == 0
    with sqlite3.connect(ledger) as db:
        db.execute(
            "INSERT INTO executions VALUES ('active-writer', 'writer', 'running')"
        )
    real_readonly = x.s._readonly

    def no_census_during_hold(path):
        assert path != board, "known writer hold must not read the board"
        return real_readonly(path)

    monkeypatch.setattr(x.s, "_readonly", no_census_during_hold)
    assert real_observe(x.job).conflicts == ("active-writer",)
    assert board.read_bytes() == before


def test_real_monitor_forced_retry_reuses_fresh_bytes_not_stale_snapshot(
    sweep, monkeypatch
):
    from cron import monitor as m

    x = sweep
    text = "fresh current board bytes"
    digest = m.hash_monitor_output(text)
    x.job["monitor_state"] = {"last_output_hash": digest}
    monkeypatch.setattr(m, "_run_monitor_source", lambda job: (True, text))
    monkeypatch.setattr(m, "_read_last_output", lambda job_id: "stale snapshot bytes")

    def no_hash_rewrite(*args):
        pytest.fail(
            "forced identical observation must not rewrite monitor acknowledgement"
        )

    monkeypatch.setattr(m, "_persist_monitor_state", no_hash_rewrite)
    monkeypatch.setattr(
        x.s, "observe", lambda job: x.s.Snapshot("board", ("writer",), "revision-1")
    )
    assert x.s.prepare(x.job, m.check_monitor).early
    monkeypatch.setattr(x.s, "observe", lambda job: x.snapshot)
    later = dict(
        x.job, execution_id="next", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )
    outcome = x.s.prepare(later, m.check_monitor)
    assert outcome.early is None
    assert outcome.monitor.changed is False
    assert f"```\n{text}\n```" in outcome.monitor.context_block
    saved = x.s.Store().read("sweep")
    assert json.loads(saved["payload"])["monitor_hash"] == digest
    assert json.loads(saved["payload"])["originating_execution"] == "own"


def test_scheduler_gate_admits_pending_unchanged_and_preserves_manual_prompt(
    sweep, monkeypatch
):
    from cron.scheduler import _apply_monitor_gate
    from cron import monitor as m

    x = sweep
    monkeypatch.setattr(m, "check_monitor", x.monitor)
    early, prompt, context = _apply_monitor_gate(
        x.job, "sweep", x.job["name"], "manual"
    )
    assert (
        early is None
        and prompt == "manual"
        and context is not None
        and "fresh" in context
    )
    later = dict(
        x.job, execution_id="next", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )

    def unchanged(job, *, force=False):
        assert force
        return m.MonitorOutcome(
            ok=True, changed=False, context_block="new bytes", output_hash="h2"
        )

    monkeypatch.setattr(m, "check_monitor", unchanged)
    early, prompt, context = _apply_monitor_gate(
        later, "sweep", later["name"], "manual"
    )
    assert (
        early is None
        and prompt == "manual"
        and context is not None
        and "new bytes" in context
    )


def test_unreadable_writer_yields_structured_durable_reason(sweep, monkeypatch):
    x = sweep

    def unreadable(job):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(x.s, "observe", unreadable)
    outcome = x.s.prepare(x.job, x.monitor)
    receipt = json.loads(outcome.early[1])
    saved = json.loads(x.s.Store().read("sweep")["payload"])
    assert receipt["retry_armed"] and receipt["audit_complete"] is False
    assert saved["reason"] == "writer_or_board_unreadable"
    assert saved["observation_error"] == "OperationalError"
    assert not x.calls


def test_clear_requires_current_owner_even_when_old_audit_claims_success(sweep):
    x = sweep
    x.s.prepare(x.job, x.monitor)
    old = dict(x.job)
    later = dict(
        x.job, execution_id="next", _scheduled_instant="2026-12-27T08:05:00+00:00"
    )
    x.s.prepare(later, x.monitor)
    result = {
        "completed": True,
        "final_response": json.dumps(
            {
                "audit_complete": True,
                "board_revision": "revision-1",
                "source_card_writes": 0,
            }
        ),
    }
    assert x.s.finish(old, result)[0] is False
    assert x.s.Store().read("sweep")["execution_id"] == "next"
    assert x.s.Store().read("sweep")["pending"] == 1


def test_atomic_claim_has_only_one_winner(sweep):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    x = sweep
    store = x.s.Store()
    gate = Barrier(2)

    def claim(execution):
        gate.wait(timeout=5)
        return store.claim("sweep", execution, NOW.isoformat(), {"attempt": 1}, 0)

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, ["one", "two"]))
    assert sum(row is not None for row in claims) == 1
    assert store.read("sweep")["execution_id"] in ("one", "two")


def test_completed_tombstone_prevents_same_tick_and_false_armed_claim(sweep):
    x = sweep
    x.s.prepare(x.job, x.monitor)
    result = {
        "completed": True,
        "final_response": json.dumps(
            {
                "audit_complete": True,
                "board_revision": "revision-1",
                "source_card_writes": 0,
            }
        ),
    }
    assert x.s.finish(x.job, result) is None
    before = x.s.Store().read("sweep")
    duplicate = x.s.prepare(dict(x.job, execution_id="duplicate"), x.monitor)
    assert json.loads(duplicate.early[1])["retry_armed"] is False
    assert x.s.Store().read("sweep") == before
    assert x.calls == [False]


@pytest.mark.parametrize(
    "stamp", ["2026-12-27T08:00:00+00:00", "2026-12-27T09:00:00+01:00"]
)
def test_tick_identity_is_canonical_utc(sweep, stamp):
    from cron.occurrences import scheduled_instant

    assert sweep.s._stamp(stamp) == scheduled_instant(stamp)


def test_naive_tick_fails_closed_before_monitor_or_claim(sweep):
    x = sweep
    outcome = x.s.prepare(
        dict(x.job, _scheduled_instant="2026-12-27T08:00:00"), x.monitor
    )
    assert outcome.early[0] is False
    assert json.loads(outcome.early[1])["retry_armed"] is False
    assert x.s.Store().read("sweep") is None
    assert x.calls == []


def test_commit_readback_failure_keeps_record_but_reports_unarmed(sweep, monkeypatch):
    x = sweep
    real_read = x.s.Store.read
    reads = []

    def unreadable_after_commit(store, job_id):
        reads.append(job_id)
        return real_read(store, job_id) if len(reads) == 1 else None

    monkeypatch.setattr(x.s.Store, "read", unreadable_after_commit)
    outcome = x.s.prepare(x.job, x.monitor)
    assert outcome.early[0] is False
    assert json.loads(outcome.early[1])["retry_armed"] is False
    assert x.calls == []
    assert real_read(x.s.Store(), "sweep")["pending"] == 1


def test_changed_after_agent_keeps_retry_and_durable_reason(sweep, monkeypatch):
    x = sweep
    x.s.prepare(x.job, x.monitor)
    monkeypatch.setattr(
        x.s, "observe", lambda job: x.s.Snapshot("board", ("new-writer",), "r2")
    )
    result = {
        "completed": True,
        "final_response": json.dumps(
            {
                "audit_complete": True,
                "board_revision": "revision-1",
                "source_card_writes": 0,
            }
        ),
    }
    receipt = json.loads(x.s.finish(x.job, result)[1])
    assert receipt["reason"] == "snapshot_changed"
    saved = x.s.Store().read("sweep")
    assert (
        saved["pending"] == 1
        and json.loads(saved["payload"])["reason"] == "snapshot_changed"
    )


@pytest.fixture
def owner_admission_board(sweep, monkeypatch):
    """F2: unrelated worker admission uses the real read-only SQLite projection."""
    x = sweep
    real_observe = importlib.reload(x.s).observe
    monkeypatch.setattr(x.s, "get_hermes_home", lambda: x.home)
    monkeypatch.setattr(x.s, "_hermes_now", lambda: NOW)
    monkeypatch.setattr(x.s, "next_tick", lambda job: "2026-12-27T08:05:00+00:00")
    board = x.home / "board.db"
    monkeypatch.setattr(x.s, "board_path", lambda: board)
    with sqlite3.connect(board) as db:
        db.execute("CREATE TABLE tasks (id TEXT, status TEXT, body TEXT)")
        db.execute("INSERT INTO tasks VALUES ('unrelated', 'running', 'stable work')")
        db.execute(
            "CREATE TABLE task_events (id INTEGER PRIMARY KEY, task_id TEXT, "
            "kind TEXT, payload TEXT, created_at INTEGER)"
        )
    (x.home / "cron" / "jobs.json").write_text(
        json.dumps({"jobs": [{"id": "writer", "name": "kanban-block-watch"}, x.job]})
    )
    with sqlite3.connect(x.home / "cron" / "executions.db") as db:
        db.execute("CREATE TABLE executions (id TEXT, job_id TEXT, status TEXT)")
    monkeypatch.setattr(x.s, "observe", real_observe)
    x.board = board
    return x


def test_owner_admitted_preserves_unchanged_suppression(owner_admission_board):
    from cron.monitor import MonitorOutcome

    x = owner_admission_board

    def unchanged(job, *, force=False):
        assert not force
        x.calls.append(force)
        with sqlite3.connect(x.board) as db:
            db.execute(
                "INSERT INTO task_events (task_id, kind, payload, created_at) "
                "VALUES ('unrelated', 'owner_admitted', ?, 4)",
                (
                    json.dumps(
                        dict(
                            db=str(x.board),
                            session_id="other",
                            request_id="admit",
                            pid=42,
                            birth=1,
                        )
                    ),
                ),
            )
        return MonitorOutcome(ok=True, changed=False, output_hash="hash")

    outcome = x.s.prepare(x.job, unchanged)
    assert outcome.early is None, outcome.early
    assert outcome.monitor.changed is False
    assert "_sweep_admission" not in x.job  # No agent re-run on the suppressed tick.
    assert x.calls == [False]
    assert x.s.Store().read("sweep")["pending"] == 0
    with sqlite3.connect(x.board) as db:
        assert db.execute("SELECT kind FROM task_events").fetchall() == [
            ("owner_admitted",)
        ]


def test_owner_admitted_preserves_verified_settlement(owner_admission_board):
    x = owner_admission_board
    assert x.s.prepare(x.job, x.monitor).early is None
    revision = x.job["_sweep_admission"]["board_revision"]
    with sqlite3.connect(x.board) as db:
        db.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES ('unrelated', 'owner_admitted', ?, 4)",
            (
                json.dumps(
                    dict(
                        db=str(x.board),
                        session_id="other",
                        request_id="admit",
                        pid=42,
                        birth=1,
                    )
                ),
            ),
        )
    result = {
        "completed": True,
        "final_response": json.dumps(
            dict(audit_complete=True, board_revision=revision, source_card_writes=0)
        ),
    }
    settled = x.s.finish(x.job, result)
    assert settled is None, settled
    assert x.s.Store().read("sweep")["pending"] == 0
    with sqlite3.connect(x.board) as db:
        assert db.execute("SELECT kind FROM task_events").fetchall() == [
            ("owner_admitted",)
        ]

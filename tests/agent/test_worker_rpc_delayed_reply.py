"""Post-commit lost receipts are unknown, not failed mutations or successful turns.

This characterizes existing safety behavior. It is not a production timeout fix.
The fixture injects a short post-commit budget; production still uses receive(20).
"""

import asyncio
import json

import pytest

from tests.agent.fixtures.owner_rpc_timing import STAGES, scenario


def assert_delayed_contract(trace):
    proof, stages = trace["proof"], trace["stages_ns"]
    assert proof["outcome"] == "timeout", "a late receipt must not claim success"
    assert proof["receipt_count"] == 1 and proof["mutation_applied_once"], (
        "commit must occur exactly once"
    )
    assert proof["send_count"] == 1 and proof["no_implicit_resend"], (
        "never blind-resend an in-flight call"
    )
    assert proof["pending_count"] == 1 and proof["sticky_error"], (
        "retain pending journal and sticky error"
    )
    assert proof["journal_unchanged_by_guard"], (
        "guard must preserve the frozen on-disk entry"
    )
    assert proof["link_dropped"], "receipt timeout must drop the connection"
    assert proof["admission_status"] == "unknown", "bound loss must settle unknown"
    assert proof["follower_status"] == "queued" and proof["fifo_paused"], (
        "unknown must pause inference FIFO"
    )
    order = (
        "control_queued",
        "control_handled",
        "persist_received",
        "db_dispatch_start",
        "db_dispatch_end",
        "reply_queued",
        "receipt_wait_start",
        "receipt_timeout",
        "reply_sent",
        "worker_receive",
    )
    assert all(type(stages[name]) is int for name in order)
    assert [stages[name] for name in order] == sorted(stages[name] for name in order)
    assert (
        stages["receipt_timeout"] - stages["receipt_wait_start"]
        >= trace["injected_receipt_budget_ns"]
    )
    assert stages["journal_ack"] is None, (
        "late receipt is not a durable journal acknowledgement"
    )


def test_committed_delayed_reply_retains_pending_and_settles_unknown(tmp_path):
    trace = asyncio.run(scenario(tmp_path / "delayed", delayed=True))
    assert_delayed_contract(trace)


def test_prompt_reply_acknowledges_journal_and_records_complete_trace(tmp_path):
    trace = asyncio.run(scenario(tmp_path / "normal", delayed=False))
    proof, stages = trace["proof"], trace["stages_ns"]
    assert proof["outcome"] == "success"
    assert proof["receipt_count"] == 1 and proof["mutation_applied_once"]
    assert proof["pending_count"] == 0 and not proof["sticky_error"]
    order = (
        "control_queued",
        "control_handled",
        "persist_received",
        "db_dispatch_start",
        "db_dispatch_end",
        "reply_queued",
        "reply_sent",
        "worker_receive",
        "journal_ack",
    )
    assert all(type(stages[name]) is int for name in order)
    assert [stages[name] for name in order] == sorted(stages[name] for name in order)
    assert stages["receipt_timeout"] is None


@pytest.mark.parametrize(
    "bad_field,bad_value,reason",
    [
        ("outcome", "success", "must not claim success"),
        ("send_count", 2, "never blind-resend"),
        ("pending_count", 0, "retain pending"),
        ("sticky_error", False, "retain pending"),
        ("admission_status", "failed", "settle unknown"),
        ("fifo_paused", False, "pause inference"),
    ],
)
def test_verdict_rejects_unsafe_claims(tmp_path, bad_field, bad_value, reason):
    """Verdict negative controls, NOT a historical runtime fail-first demonstration."""
    trace = asyncio.run(scenario(tmp_path / "control", delayed=True))
    assert_delayed_contract(trace)
    trace["proof"][bad_field] = bad_value
    with pytest.raises(AssertionError, match=reason):
        assert_delayed_contract(trace)


def test_swallowing_real_timeout_as_success_is_rejected(tmp_path, monkeypatch):
    """Exercise the whole pipeline with an unsafe in-memory claim-path mutation."""
    from tests.agent.fixtures.owner_rpc_timing import PrivateRPC

    original = PrivateRPC.__call__

    def unsafe_success(self, method, **params):
        try:
            return original(self, method, **params)
        except TimeoutError:
            return {}  # deliberately WRONG: tell the real journal to acknowledge

    monkeypatch.setattr(PrivateRPC, "__call__", unsafe_success)
    trace = asyncio.run(scenario(tmp_path / "unsafe-success", delayed=True))
    assert trace["proof"]["receipt_count"] == 1
    assert (
        trace["proof"]["pending_count"] == 0
    )  # actual durable ack, not edited evidence
    with pytest.raises(AssertionError, match="must not claim success"):
        assert_delayed_contract(trace)


def test_trace_has_only_fixed_metadata_and_numeric_timing(tmp_path):
    trace = asyncio.run(scenario(tmp_path / "privacy", delayed=True))
    assert set(trace) == {
        "execution_id",
        "sequence",
        "operation",
        "delayed",
        "event_loop_lag_ns",
        "stages_ns",
        "injected_receipt_budget_ns",
        "proof",
    }
    assert len(trace["execution_id"]) == 32 and int(trace["execution_id"], 16) >= 0
    assert trace["sequence"] == 1 and trace["operation"] == "usage.main"
    assert type(trace["event_loop_lag_ns"]) is int and trace["event_loop_lag_ns"] >= 0
    assert set(trace["stages_ns"]) == set(STAGES)
    assert all(
        value is None or type(value) is int for value in trace["stages_ns"].values()
    )
    assert set(trace["proof"]) == {
        "outcome",
        "send_count",
        "receipt_count",
        "mutation_applied_once",
        "pending_count",
        "journal_unchanged_by_guard",
        "sticky_error",
        "no_implicit_resend",
        "link_dropped",
        "admission_status",
        "follower_status",
        "fifo_paused",
    }
    assert all(type(value) in (str, bool, int) for value in trace["proof"].values())
    encoded = json.dumps(trace)
    for private in (
        "synthetic",
        "private-session",
        "private-principal",
        "offline-only-reservation-secret",
        "payload",
        "messages",
        "api_key",
        "token",
        "secret",
        "result",
    ):
        assert private not in encoded

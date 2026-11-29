# Offline owner-RPC timing fixture

This fixture characterizes the existing safety path. It does **not** repair the
production timeout or identify the cause of an incident.

From the repository root, with the project's Python environment:

```sh
python -m tests.agent.fixtures.owner_rpc_timing --output owner-rpc-trace.json
scripts/run_tests.sh tests/agent/test_worker_rpc_delayed_reply.py \
  tests/agent/test_worker_rpc_connection_reuse.py \
  tests/agent/test_runtime_session_store.py \
  tests/gateway/test_managed_worker_unknown_status.py
```

The command writes two request traces: a prompt reply and a reply held until the
short receipt wait expires. It creates a private temporary SQLite ledger and
outbox, and removes both on exit. It never uses a daemon, live worker, provider,
network socket, profile discovery or credential. The scenario invokes the real
`WorkerRPC.__call__`, `_OwnerLink` reader/receive, `RuntimeSessionStore` journal,
SQLite `persist_operation` and bound-owner `_settle_lost` path. Only discovery
and the wire are replaced. Process identity and authentication are not tested.

## Timing and privacy

Each row has a fresh opaque execution ID and sequence number. The trace ID maps
privately to a real reserved ledger execution; it does not export the admission
ID embedded in that ledger ID. Operation names come from this fixed synthetic
scenario, not untrusted input. The output contains fixed metadata, stage times,
counts, booleans and fixed outcome strings. No requests, payloads, result bodies,
prompts, tokens, secrets or exception strings are serialized.

`stages_ns` uses one process's monotonic clock. Subtract the named endpoints to
get spans:

| Span | Start → end |
| --- | --- |
| Control scheduling | control_queued → control_handled |
| Dispatch queue | persist_received → db_dispatch_start |
| SQLite API call, including its commit | db_dispatch_start → db_dispatch_end |
| Reply hold | reply_queued → reply_sent |
| Private wire/read | reply_sent → worker_receive |
| Local acknowledgement | worker_receive → journal_ack |

`event_loop_lag_ns` is one `call_soon` scheduling probe per request. It is not a
continuous loop monitor or a production latency estimate. `worker_receive` means
the background reader saw the reply; it does **not** mean the RPC caller accepted
it. A null `journal_ack` on the delayed request is intentional. A null timeout on
the prompt-reply request is also intentional, not missing capture.

The delayed fixture waits for the real owner commit before it calls the real
receive method with a 10 ms **test-only** budget. The owner releases its reply only
after the timeout event. This uses events, not sleeps or a latency race. The
production call still passes `20` seconds; this fixture does not test discovery,
authentication, or a full production wall-clock deadline. Ten-second watchdogs
bound broken fixtures; they are not correctness or performance thresholds.

## Safety assertions and limits

The delayed request has one send, one stored receipt and one applied mutation.
The worker retains its on-disk pending entry and sticky error. A new implicit
write is refused. Bound-owner settlement marks its admission `unknown`, retains
the follower as queued and makes claiming it raise `UnknownExecution`. There is
no inference implementation in the fixture; the FIFO refusal proves that this
owner-store boundary cannot claim the follower. End-to-end managed-child status
publication remains covered by the existing Linux-only gateway tests, not by
this in-process fixture.

The prompt-reply control records a real durable journal acknowledgement. Negative
controls reject unsafe verdict fields. An additional in-memory RPC mutation
swallows the real timeout as success: the real journal then wrongly clears its
entry, and the same safety predicate rejects it. This is executable mutation
**discrimination**, not evidence that the pinned production revision was broken
or that a historical production repair was made. Both normal and delayed cases
are expected to pass against the unchanged pinned runtime.

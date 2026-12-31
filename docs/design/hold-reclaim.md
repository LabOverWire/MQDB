# Reclaiming silently-abandoned exclusive holds

## Problem

An application (e.g. ticketing seat holds) builds an *exclusive hold* on mqdb: a row
with a `unique(seatId)` constraint, one hold per seat. Two buyers racing to claim the
same seat is already solved — the unique guard rejects one with a hard 409 (see
`docs/design/cluster-unique-hardening.md`). The unsolved case is **silent
abandonment**: a holder crashes / closes the tab / loses the network and never returns.
No status change is ever written, so the hold lingers and the seat is stuck forever.

This is a **liveness** problem, orthogonal to the **safety** (no-oversell) problem the
unique-hardening work solved. Detecting "the owner is gone" is an *absence*, and an
absence produces no write for the unique machinery to arbitrate. Only two things can
observe it: **time** (a lease/TTL) or **connection state** (presence). The feature adds
the missing detection axis and hands the actual seat hand-off back to the existing
unique fence.

## Design (app-side janitor)

mqdb provides three primitives; the application runs a trusted (admin-authenticated)
*janitor* service. The janitor subscribes to presence, holds the `client_id → hold`
binding, applies a short grace (cancelled if the holder returns), then releases the
abandoned hold with a fenced (CAS) delete. Reclaimers then race a fresh unique-guarded
create — exactly one wins.

### The load-bearing invariant (TLA-proven)

Modeled in `specs/AbandonedHoldReclaim.tla` (+ `.cfg`, `_noreassert.cfg`, `_nocas.cfg`).
The reap is correct **iff both** hold:

1. **Terminal per-attempt CAS.** The janitor's release is conditioned on the hold not
   having changed since it observed (a compare on `_version`), and this check is
   *terminal* — a mismatch is a non-retryable error, not something the write loop
   retries past.
2. **Reassert-on-reconnect.** A returning holder performs a **write** (re-asserting the
   hold: bump `_version`, refresh `_bound_client_id` / a lease timestamp) within the
   grace window. That write is what makes the janitor's CAS fail.

The model shows: with both, `InvNoFalseRelease` holds over the full state space;
dropping either one false-releases a live holder. **Presence connect-event cancellation
is only a latency optimization — the correctness fence is the reassert-write + CAS.**

Oversell stays inherited-safe: reclaim is release-then-guarded-create through the
existing unique fence, and guard-release is in the same storage batch as the row remove,
so there is never a two-live-holds window.

## The three mqdb primitives

### A. Correct TTL backstop `[P0 — real bug, ship first]`

Presence is best-effort; the TTL sweep is the mandatory backstop for every missed
disconnect and every hard crash. Today it is broken in two (agent) / four (cluster) ways.

- **Agent** (`crates/mqdb-agent/src/database/background.rs`, `ttl_cleanup_task`): the
  sweep does a bare `batch.remove(key)` missing both `release_unique_guards`
  (`crud.rs:381`) — so an expired unique hold leaks its guard and the seat is
  **permanently unsellable** — and `expect_value` (`crud.rs:374`) — so a hold renewed
  between the scan and the commit is deleted on the stale snapshot (**data loss**). Fix:
  add both, using the *scanned bytes* for `expect_value` (vault byte-exactness), and
  switch to per-entity batches (the precondition is all-or-nothing).
- **Cluster** (`cluster_agent/event_loop.rs::handle_ttl_cleanup` →
  `cluster/db/data_store.rs::cleanup_expired_ttl`): worse — a raw in-memory
  `entities.remove` with **no ChangeEvent, no replication, no guard release, no FK
  cascade**. The missing ChangeEvent means the change-feed reclaim signal never fires in
  cluster mode. Fix: rewrite to take a write lock, gate on `is_primary_for_partition`,
  and route each expired row through the real delete path (`db_delete_prepare` +
  `db_commit` + `release_unique_for_deleted_record` + `publish_and_deliver_change_event`)
  with a version precondition.
- Optional (defer): lazy read-time expiry (`read()` returns not-found for expired) plus
  create-path opportunistic reap (evict an expired holder on unique-collision) so a seat
  unblocks before the sweep. A short sweep interval covers the common case without this.

Known limitations of the agent sweep (PR 1a), deliberate / pre-existing:
- **FK actions and grants (since #253 and #501).** The reap now runs the delete path with
  no sender and the scanned bytes as its precondition, so it applies FK cascade and
  set-null, clears the share grants of the reaped row and of every row the cascade
  removes, and leaves a row that a `restrict` reference, or a `set_null` reference on a schema-typed field, still holds until the next sweep
  after that reference is gone. Before, it did none of this, which orphaned the children
  of an expired FK parent and let a row recreated under the same id inherit the old
  grants.
- **Per-row batches on purpose.** Each expired row is reaped in its own batch so a single
  concurrently-renewed row (failing `expect_value`) doesn't abort the rest — this trades one
  commit for N. A grouped-commit fast path for the no-contention case is a possible later
  optimization.
- **Guard-release failure skips the row.** If `release_unique_guards` errors (a malformed
  unique value), the reap is skipped rather than removing the row without releasing its
  guard (skipping is the safer of the two); the row is retried on the next sweep. A
  permanent failure would retry (and re-log) each interval.

Cluster sweep (PR 1b) additional semantics:
- **Generic reap, no FK cascade.** `reap_expired_ttl` reaps any entity carrying
  `_expires_at`, not only leaf `holds`, and (unlike the agent since #501) does not run
  FK cascade/set-null/restrict. TTL on a non-leaf FK parent therefore breaks referential
  integrity silently (pre-existing; the old raw-remove sweep also skipped cascade). Use
  TTL only on leaf entities until the cascade follow-up.
- **Primary-gated + capped.** Only the data-partition primary reaps; the delete replicates
  to replicas (so replicas must not also reap — that would be N redundant deletes). A
  replica that misses the fire-and-forget replicated delete keeps the expired row until it
  is re-replicated or the partition fails over to it and it sweeps — the same reliability
  class as any async-replicated write. At most `TTL_REAP_MAX_PER_PASS` (1024) rows are
  reaped per pass so a mass expiry can't hold the controller write lock long enough to
  stall heartbeats/Raft; the remainder drains on subsequent sweeps.

### B. Client CAS (`expected_version`, terminal, both paths)

- Shared: add `expected_version: Option<u64>` to `Request::Update`/`Request::Delete`
  (`mqdb-core/src/transport.rs`) and carve it out of the payload in `build_request`
  (else it merges as a data field). Add a non-`Conflict` error variant
  (`PreconditionFailed`) + code.
- **The retry-loop trap:** the existing update/delete loops retry on `Conflict`,
  re-read, and write anyway — a naive pre-loop CAS is silently defeated. The check must
  live *inside* the per-attempt body, compared against the fresh read, and return the
  non-retryable error.
- Agent: `crates/mqdb-agent/src/database/crud.rs` (`try_update_once`/`try_delete_once`).
- Cluster: `crates/mqdb-cluster/src/cluster/node_controller/db_ops.rs`
  (`handle_json_update_local` right after `db_get`, **before** the unique-reserve round
  that drops the lock; delete before `db_delete_prepare`). Reuse the existing
  `__mqdb_fk_expected` terminal-mismatch precedent.
- Parity: payload parsing is shared (mqdb-core); enforcement is duplicated across the two
  paths and must be added to both.

### C. Presence feed (both modes)

Topic `$DB/_presence/{client_id}`, retained, QoS 0, opt-in via `--presence` /
`MQDB_PRESENCE` (default off). Payload `{client_id, user_id, event, unexpected, ts}`.
Treat as a **hint** — dropped under load (bounded queue), flap-reordered; `ts`
authoritative. Fires on **both** clean and unexpected disconnect, unlike LWT which is
`unexpected`-gated. The `mqdb-` internal-client skip is kept, so internal clients are
invisible in the feed.

Retained means one retained message per distinct `client_id`, overwritten in place.
Bounded by the client population; a deployment minting a fresh random `client_id` per
session will accumulate entries, and the `ReadOnly` rule blocks operators from clearing
one with an empty payload — only the internal publisher can overwrite it.

Two failure modes are asymmetric and worth stating plainly. A dropped `disconnect` only
defers reclaim to the TTL backstop, but a dropped `connect` leaves a live client retained
as disconnected. Likewise a **session takeover** fires the displaced connection's
disconnect *after* the new connection's connect (mqtt5 registers the new connection during
its connect handshake, before `fire_connect_event`, and `fire_disconnect_event` runs on every
connection exit, a takeover included), so the handler counts live connections per `client_id` and reports
`disconnect` only when the last one closes. Presence is also unscoped: every subscriber
sees every client id, user id and connection timing.

Agent (done): `presence.rs` holds the shared payload plus a `PresenceEventHandler`
implementing `BrokerEventHandler` (the agent had none — `config.event_handler` was always
`None`), wired via `config.event_handler` before `MqttBroker::with_config`. It pushes onto
a bounded channel drained by `spawn_presence_task`, which writes each message retained
straight into the broker's router, so `--max-retained-messages` never drops it.
`handle_message` skips the presence prefix so the agent's own `$DB/#` subscriber does not
re-parse presence as a DB op.

Topic protection: `$DB/_presence/# ReadOnly` is **mandatory**, for two reasons. It blocks
every client — admins included, since `ReadOnly` has no `is_admin` exemption — from
forging a presence message, leaving only the internal-service username bypass; and it
short-circuits `is_internal_entity_topic`, which would otherwise deny a non-admin
janitor's *subscribe* outright because `_presence` is `_`-prefixed.

Cluster (done): **do not** copy the LWT template. Two verified constraints shape it:
- `on_client_publish` swallows any `$DB/` topic outside
  `{_health,_admin,_sub,_resp}` (`PublishAction::Handled`), and a broker-injected
  `queue_local_publish` *does* re-enter that handler (on QUIC it publishes as
  `mqdb-admin-<node>`, which the `mqdb-forward-` bypass does not match). So `_presence`
  was added to that allow-list. Retained local publishes, presence included, now skip
  the admin client and go straight into the broker's router, so they no longer re-enter
  the handler and the retained limits never drop them. No internal publish reaches the
  allow-list entry any more; it now only short-circuits publishes by the internal service
  account, the one identity topic protection lets publish to `$DB/_presence/#`.
- `TopicTrie::match_topic` returns nothing for any `$`-prefixed topic, so a
  `$DB/_presence/#` subscriber can never be resolved as a cross-node target. Cross-node
  delivery therefore **broadcasts** presence to every node, each publishing locally (the
  broker's own matcher is spec-correct and does match `$DB/_presence/#`), rather than
  routing via `route_and_forward_publish`. A happy side effect: every node ends up holding
  the retained set, so a janitor sees the full picture from whichever node it attaches to.
- The janitor must **not** be named `mqdb-*`: that prefix is reserved for MQDB's internal
  clients, so the connect is refused when authentication is configured, and the cluster
  never registers that prefix's subscriptions cluster-wide.

Cluster limitations, all verified against a live 3-node cluster:
- **A presence broadcast is one hop.** `transport.broadcast` walks only the sender's
  connected peers and is never relayed, so cluster-wide presence requires a **full peer
  mesh**. This is pre-existing and not presence-specific — wildcard and topic-subscription
  broadcasts use the same call, and plain cross-node pub/sub fails on the same topology.
  Verified: on a hub-and-spoke cluster (nodes 2 and 3 each peered only to node 1) a janitor
  on node 3 receives nothing for a client on node 2, and neither does a plain subscriber.
  Every `mqdb dev start-cluster` topology happens to form a full mesh, which is why the E2E
  does not catch it.
- **A node only honours presence it opted into.** `handle_presence_broadcast` returns early
  unless the receiving node was started with `--presence`.
- **Presence retained state is never replicated.** `on_retained_set` skips the presence
  prefix alongside `$SYS/` and `_mqdb/`, because the broadcast already puts the message on
  every node; replicating it too would make N nodes race writes to the same key and let
  arrival order pick the winner.
- **A dead node's clients stay retained as connected**, since presence is only emitted by
  the node a client is attached to. Those holds are reclaimed by the TTL backstop, not by
  presence.
- The retained local publish is a bounded `try_send`, so under a connect storm a presence
  message can be dropped and the retained value left stale.

## Phasing

| PR | Scope | Notes |
|----|-------|-------|
| 1a ✅ | TTL backstop fix — **agent** | `background.rs`: guard release + `expect_value` on scanned bytes + per-entity batches. Standalone data-loss + seat-lockout bug. |
| 1b ✅ | TTL backstop fix — **cluster** | Rewire `handle_ttl_cleanup` through the replicated delete path (primary-gated, guard release, change event, version precondition) — a larger change than 1a, split out to isolate risk. |
| 2 ✅ | Client CAS — both paths + new error | `_expected_version` reserved payload key, terminal `PreconditionFailed` (412); agent `update_with_expected`/`delete_with_expected` + both cluster write paths; retry-loop-doesn't-defeat-CAS counter-tests. |
| 3a ✅ | Presence feed — **agent** | `presence.rs` handler + `spawn_presence_task` + `$DB/_presence/# ReadOnly`; opt-in `--presence`. |
| 3b ✅ | Presence feed — **cluster** | `PresenceBroadcast` to all nodes (the `$`-topic wildcard bail makes routing unusable) + `_presence` pass-through; `mqdb dev test --presence`. |
| app | Janitor + reassert-on-reconnect contract + short keepalive | Out of mqdb (application). |

The TTL fix is split into 1a (agent) and 1b (cluster) because the cluster sweep does a
raw in-memory `entities.remove` with no replication — a correct fix must route each
expired row through the replicated delete path (primary-gated), which is a substantially
larger change than the agent's batch tweak.

## Open decisions (recommendations; confirm before PR 3)

1. **Per-connection vs per-user binding.** Per-connection false-reclaims a user who still
   has another live connection. **Rec: per-user** (`_bound_user_id` + user-level presence
   aggregation).
2. **mqtt-lib `user_id`.** ✅ RESOLVED & LANDED — the workspace depends on the published
   `mqtt5` crate (`0.39.2` when this landed, ahead of PR 3; now `0.45`), replacing the git
   dependency. Both `ClientConnectEvent` and `ClientDisconnectEvent` carry
   `pub user_id: Option<Arc<str>>` (mirrors `ClientPublishEvent::user_id`; the authenticated
   username, `None` for anonymous). Read as `event.user_id.as_deref()`. `ClientDisconnectEvent`
   also has `client_id: Arc<str>` + `unexpected: bool`, so the presence payload
   `{client_id, user_id, event, unexpected, ts}` is fully available (generate `ts`). This
   unblocks the per-user binding in decision 1.
3. **Crash-detection latency.** Sub-second reclaim holds only for **graceful** disconnects;
   a hard crash is detected at the MQTT keepalive timeout. **Rec: short keepalive on hold
   connections + document** the crash-path bound.

## Verification

- **TLA (done):** `specs/AbandonedHoldReclaim.tla` — safe with CAS + reassert;
  false-releases without either.
- **Tests per phase:** TTL guard-release + version-precondition (both modes); CAS terminal
  + not-defeated-by-retry + agent/cluster parity; presence emit + cross-node delivery +
  internal-client skip.
- **Live E2E:** `mqdb dev` cluster — presence cross-node, CAS reject, end-to-end TTL
  reclaim.

## Why this is different from the double-sale work

The unique-hardening program proved a **safety** invariant (`NoOversell`: at most one
committed unique claim per value, across failover / reconfig / correlated loss). It is
triggered entirely by writes. A silently-vanished holder writes nothing, so that
machinery never fires — and the very durability that makes a claim survive failover is
what makes a dead claim stick. This feature adds the missing **liveness/detection** axis
(presence + TTL) and a **fenced release** (CAS), then routes the seat hand-off back
through the unique fence it already trusts. It reuses the double-sale guarantee; it does
not replace or weaken it.

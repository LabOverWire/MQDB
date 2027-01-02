# MQDB - Message-Oriented Reactive Database

A high-performance reactive database with native MQTT integration, point-to-point delivery, and consumer groups. Built in Rust with support for both native and WASM targets.

MQDB ships as a single `mqdb` binary. The core is permissively licensed and advanced features are unlocked by a license token — there are no separate editions or downloads:

- **Open-source core (Apache-2.0):** the `mqdb-core`, `mqdb-agent`, and `mqdb-wasm` crates — a standalone embedded MQTT broker with full database, authentication, and consumer groups.
- **Licensed features:** vault transparent encryption requires a Pro or Enterprise license; distributed clustering (Raft consensus, QUIC transport, partition rebalancing, cross-node replication) requires an Enterprise license. Both run from the same binary once a valid `--license` token is supplied.

See the [License](#license) section for the full per-crate breakdown.

## Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Reactive Subscriptions](#reactive-subscriptions)
- [Point-to-Point Delivery](#point-to-point-delivery)
- [Secondary Indexes](#secondary-indexes)
- [Sorting and Pagination](#sorting-and-pagination)
- [Relationships](#relationships)
- [Constraints & Data Integrity](#constraints--data-integrity)
- [TTL (Time-To-Live)](#ttl-time-to-live)
- [MQTT Agent](#mqtt-agent)
- [Vault Encryption](#vault-encryption)
- [Observability](#observability)
- [Distributed Clustering](#distributed-clustering)
- [CLI Tool](#cli-tool)
- [Testing](#testing)
- [Examples](#examples)
- [Contributing](#contributing)
- [License](#license)

## Features

Per-entity atomicity with constraint enforcement and correlation ID dedup.

- Schemas with type validation, required fields, and default values
- Unique constraints (single and composite), not-null constraints
- Foreign keys with CASCADE, RESTRICT, and SET NULL delete policies
- Owner-aware cascade: cross-owned and ownerless entities survive deletion with FK set to null

Secondary indexes accelerate equality lookups. Ten filter operators cover the rest.

- Multi-field sorting with offset/limit pagination
- `In`, `Like` (glob), `IsNull`, `IsNotNull` and six comparison operators
- Relationship loading with nested entity expansion

Reactive from the ground up — every write produces an observable event.

- Persistent wildcard subscriptions (`+`, `#`) that survive restarts
- Real-time event streaming over async channels
- Outbox pattern with retry, exponential backoff, and dead letter queue

Shared subscriptions distribute work across consumers.

- Broadcast (all receive), load-balanced (round-robin), and ordered (partition-sticky) modes
- Consumer group rebalancing with heartbeat-based stale detection

TTL-based expiration cleans up stale entities automatically. Pluggable storage backends — Fjall (LSM-tree) for native, in-memory for WASM, async for network storage options.

## Architecture

### Core Components

| Component | Role |
|-----------|------|
| Storage Layer | Pluggable backend (Fjall / Memory / Async) with atomic batch operations |
| Reactive Core | Subscription registry with prefix/wildcard matching and event dispatching |
| Entity Layer | JSON-to-KV translation with schema-less storage |
| Index Manager | Secondary indexes for efficient queries |
| Event Dispatcher | Mode-aware routing (Broadcast / LoadBalanced / Ordered) |
| Consumer Groups | Partition assignment with automatic rebalancing |
| Outbox | Atomic event persistence with retry and dead letter queue |
| Dedup Store | Correlation ID-based idempotency |

### Key Encoding Scheme

```
data/{entity}/{id}              → entity data
idx/{entity}/{field}/{value}/{id} → secondary index entries
sub/{subscription_id}           → subscription metadata
dedup/{correlation_id}          → cached responses for idempotency
meta/{key}                      → system metadata (sequences, etc.)
meta/index/{entity}             → index definitions (survive restarts)
_outbox/{operation_id}          → pending events for delivery
_dead_letter/{operation_id}     → failed events after max retries
```

## Quick Start

```rust
use mqdb_agent::Database;
use mqdb_core::{Filter, FilterOp};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Database::open("./data/mydb").await?;

    let user = json!({
        "name": "Alice",
        "email": "alice@example.com",
        "status": "active"
    });

    let created = db.create("users".into(), user).await?;
    println!("Created: {}", created);

    let id = created["id"].as_str().unwrap();
    let retrieved = db.read("users".into(), id.to_string(), vec![]).await?;
    println!("Retrieved: {}", retrieved);

    let updates = json!({"name": "Alice Smith"});
    let updated = db.update("users".into(), id.to_string(), updates).await?;
    println!("Updated: {}", updated);

    db.delete("users".into(), id.to_string()).await?;
    println!("Deleted");

    Ok(())
}
```

## Reactive Subscriptions

```rust
let mut receiver = db.event_receiver();

let sub_id = db.subscribe("users/#".into(), Some("users".into())).await?;

tokio::spawn(async move {
    while let Ok(event) = receiver.recv().await {
        println!("Change: {:?} on {}/{}", event.operation, event.entity, event.id);
        if let Some(data) = event.data {
            println!("Data: {}", data);
        }
    }
});

let user = json!({"name": "Bob", "email": "bob@example.com"});
db.create("users".into(), user).await?;
```

### Wildcard Patterns

| Pattern | Matches | Example |
|---------|---------|---------|
| `users/+` | Single level | `users/123` |
| `users/#` | Multiple levels | `users/123`, `users/123/profile` |
| `+/123` | Any entity with id `123` | `orders/123`, `users/123` |

## Point-to-Point Delivery

MQDB supports shared subscriptions for distributing events across multiple consumers.

### Subscription Modes

| Mode | Behavior |
|------|----------|
| **Broadcast** (default) | All subscribers receive all events |
| **LoadBalanced** | Round-robin distribution across consumers in a group |
| **Ordered** | Partition-based routing — same entity:id always goes to same consumer |

```rust
use mqdb_core::SubscriptionMode;

let result = db.subscribe_shared(
    "orders/#".into(),
    Some("orders".into()),
    "order-processors".into(),
    SubscriptionMode::Ordered,
).await?;

println!("Subscription ID: {}", result.id);
println!("Assigned partitions: {:?}", result.assigned_partitions);

db.heartbeat(&result.id).await?;

db.unsubscribe(&result.id).await?;
```

### Consumer Groups

Consumer groups automatically rebalance partitions when members join or leave:

```rust
let groups = db.list_consumer_groups().await;
for group in groups {
    println!("{}: {} members, {} partitions",
        group.name, group.member_count, group.total_partitions);
}

if let Some(details) = db.get_consumer_group("order-processors").await {
    for member in details.members {
        println!("  {}: partitions {:?}", member.id, member.partitions);
    }
}
```

## Secondary Indexes

```rust
db.add_index("users".into(), vec!["email".into(), "status".into()]).await;

let filter = Filter::new("status".into(), FilterOp::Eq, json!("active"));
let active_users = db.list("users".into(), vec![filter], vec![], None, vec![]).await?;

for user in active_users {
    println!("{}: {}", user["name"], user["email"]);
}
```

### Filter Operations

| Operator | Meaning | Notes |
|----------|---------|-------|
| `Eq` | Equal | |
| `Neq` | Not equal | |
| `Lt` / `Lte` | Less than (or equal) | |
| `Gt` / `Gte` | Greater than (or equal) | |
| `In` | Value in array | |
| `Like` | Glob pattern | Uses `*` wildcard |
| `IsNull` | Field is null | |
| `IsNotNull` | Field is not null | |

### Extended Filtering

```rust
use mqdb_core::{Filter, FilterOp};

let filter = Filter::new("email".into(), FilterOp::Like, json!("*@example.com"));
let results = db.list("users".into(), vec![filter], vec![], None, vec![]).await?;

let in_filter = Filter::new("status".into(), FilterOp::In, json!(["active", "pending"]));
let results = db.list("users".into(), vec![in_filter], vec![], None, vec![]).await?;
```

## Sorting and Pagination

```rust
use mqdb_core::{SortOrder, Pagination};

let sort = vec![
    SortOrder::desc("created_at".into()),
    SortOrder::asc("name".into())
];
let pagination = Pagination::new(10, 0);

let users = db.list("users".into(), vec![], sort, Some(pagination), vec![]).await?;
```

## Relationships

```rust
db.add_relationship("posts".into(), "author".into(), "users".into()).await;

let post = json!({
    "title": "Hello World",
    "author_id": "user123"
});
db.create("posts".into(), post).await?;

let post_with_author = db.read("posts".into(), "1".to_string(), vec!["author".into()]).await?;
println!("Author: {}", post_with_author["author"]["name"]);

let posts = db.list("posts".into(), vec![], vec![], None, vec!["author".into()]).await?;
```

An include loads one level: the record named by `{field}_id`, nested under `field`. A request through `execute_with_sender`, which the broker uses for `$DB/...` topics, includes a related record only when a direct read of that record by the same sender would be answered: the same `--ownership`, share and `--ownership-derive` rules apply, and so do the entities `execute_with_sender` refuses to read for everyone, such as `_shares`. Otherwise the field is left out, exactly as when the related record does not exist. Admins, the internal service user and requests without a sender see every related record they can read directly. `Database::read` and `Database::list` take no sender and apply none of these checks. Cluster mode has no relationships.

## Constraints & Data Integrity

MQDB provides a comprehensive constraint system for maintaining data integrity.

### Schemas with Type Validation

```rust
use mqdb_core::schema::{Schema, FieldDefinition, FieldType};

let schema = Schema::new("users")
    .add_field(FieldDefinition::new("name", FieldType::String).required())
    .add_field(FieldDefinition::new("age", FieldType::Number))
    .add_field(FieldDefinition::new("status", FieldType::String).default(json!("active")));

db.add_schema(schema).await?;
```

### Unique Constraints

```rust
db.add_unique_constraint("users".into(), vec!["email".into()]).await?;

db.add_unique_constraint("posts".into(), vec!["user_id".into(), "slug".into()]).await?;
```

Unique enforcement is atomic and never oversells (two records sharing one unique value), even under
concurrency and failover. In agent mode the reservation and record write are one compare-and-swap over
an `expect_absent` guard key; a composite constraint reserves one guard per record for the tuple of its
values, so only the full tuple must be unique. Cluster mode accepts single-field unique constraints
only; there the claim is epoch-fenced and quorum-durable: a reserve
succeeds only once a majority of the value's quorum group holds it, a newly promoted primary seals the
partition (promising its epoch at a majority and learning any reservation it missed) before serving,
and a record-driven reconciler repairs claims lost to failover. The design is verified in TLA+
(`specs/ClusterUniqueQuorum.tla`, `specs/UniqueGuard.tla`); see `docs/design/cluster-unique-hardening.md`.
While a partition is briefly unsealed after a promotion, a unique create fails closed with a retryable
`503` rather than a spurious conflict.

Adding a unique constraint checks the records already stored, in both modes, and refuses the add with
`400` `unique constraint violation: <entity>.<field> value '<value>' already exists` when two records
share a value. In cluster mode the node that receives the add asks every partition primary and every
live node for the records of the partitions it is primary for, and checks them before it stores the
constraint. Copies a node keeps of partitions it is not primary for, such as those left behind after a
rebalance, are not counted. It refuses with `500` when a node does not answer within 10 seconds (an answer
too large for one cluster frame counts as no answer, and so does the answer of a node running an older
version, so during a rolling upgrade every unique add fails after 10 seconds until all nodes are
upgraded) or when some partition has no node answering as its primary (a primary that is down or moving
during the check), and with `413` when a node holds
10,000 or more records of the entity, because such a list is cut at that size and cannot prove the
values distinct. The check compares stored values, so it does not see duplicates among vault-encrypted
fields, whose stored values differ even for the same plaintext.
Each node claims the values of the records it is primary for as soon as it receives the constraint,
instead of at the next 10-second reconcile. The add answers before those claims land, so a create
sent right after the answer can still reuse a stored value for a short time (well under a second in
our tests); the reconcile then logs the duplicate as an oversell. A create that runs while the add is
in flight can also store a duplicate, as in agent mode (#393).

### Not-Null Constraints

```rust
db.add_not_null("users".into(), "email".into()).await?;
```

### Foreign Keys

```rust
use mqdb_core::OnDeleteAction;

db.add_foreign_key(
    "posts".into(),
    "author_id".into(),
    "users".into(),
    "id".into(),
    OnDeleteAction::Cascade,
).await?;
```

| Delete Policy | Behavior |
|---------------|----------|
| `OnDeleteAction::Cascade` | Automatically delete referencing entities |
| `OnDeleteAction::Restrict` | Prevent deletion if references exist |
| `OnDeleteAction::SetNull` | Set foreign key field to null |

When ownership is configured, cascade deletes are owner-aware:

- **Owned entities** (owned by the deleting user) are deleted normally.
- **Cross-owned entities, and entities whose owner field is missing or null,** are excluded from the cascade and have their FK field set to null instead. A missing/null owner is treated as protected, matching the direct delete/update path that already forbids a non-owner from removing such a record.
- **Entities in a type with no ownership configured** are always cascade-deleted.
- **NotNull FK constraint:** in agent mode, if a to-be-null'd FK field carries a NotNull constraint the entire delete is blocked. Cluster mode set-nulls unconditionally — NotNull is not evaluated during cluster cascade.
- **Admin users, and any delete with an empty sender,** bypass ownership and perform a full blind cascade.

### Constraint Examples

| Example | Demonstrates |
|---------|-------------|
| `constraints_01_schemas.rs` | Type validation and default values |
| `constraints_02_unique.rs` | Single and composite unique constraints |
| `constraints_03_not_null.rs` | Required field enforcement |
| `constraints_04_fk_cascade.rs` | Cascade deletion (multilevel) |
| `constraints_05_fk_restrict.rs` | Prevent deletion with references |
| `constraints_06_fk_set_null.rs` | Optional relationships |
| `constraints_07_combined.rs` | All constraints working together |

## TTL (Time-To-Live)

```rust
use mqdb_core::config::DatabaseConfig;

let config = DatabaseConfig::new("./data/mydb")
    .with_ttl_cleanup_interval(Some(60));
let db = Database::open_with_config(config).await?;

let session = json!({
    "user_id": "user123",
    "token": "abc123",
    "ttl_secs": 3600
});

db.create("sessions".into(), session).await?;
```

In agent mode the sweep removes an expired record as a delete with no sender does. Its FK `on_delete` actions run: `cascade` removes the records that reference it, `set_null` clears their field, and a record still referenced through a `restrict` foreign key, or through a `set_null` foreign key whose field a schema types, stays until that reference is gone, retried on each sweep, as a delete would be refused. Its share grants, and those of every record the cascade removes, are cleared. The sweep publishes a delete event for each removed record and an update event for each record whose field it cleared.

## MQTT Agent

MQDB includes an embedded MQTT broker that exposes database operations via MQTT topics.

### Starting the Agent

```rust
use mqdb_agent::{Database, MqdbAgent};

let db = Database::open("./data/mydb").await?;
let agent = MqdbAgent::new(db)
    .with_bind_address("0.0.0.0:1884".parse()?)
    .with_password_file("passwd.txt".into())
    .with_acl_file("acl.txt".into());

// Blocking: runs the agent until shutdown
agent.run().await?;

// Non-blocking: returns a handle and a readiness signal
let (handle, mut ready_rx, shutdown_tx) = agent.start().await?;
ready_rx.changed().await?; // wait until broker + handler are ready
```

### MQTT Topic Structure

#### CRUD Operations

| Topic | Action |
|-------|--------|
| `$DB/{entity}/create` | Create entity (include `"id"` in payload for client-provided ID) |
| `$DB/{entity}/{id}` | Read entity (payload: `{"projection": ["field1"]}` for partial response) |
| `$DB/{entity}/{id}/update` | Update entity |
| `$DB/{entity}/{id}/delete` | Delete entity |
| `$DB/{entity}/list` | List entities (payload: filters, sort, projection) |
| `$DB/{entity}/events/#` | Subscribe to change events |

A create on an id that already exists is refused with 409 `entity already exists`, in agent and cluster mode, for every sender, admin users included. The record is left as it was and no change event is emitted, so a client that retries a create after losing the response gets this 409 and can read the record back. To change a record, use update.

A client-provided record id must be usable as a single topic level, because every read, update and delete addresses the record by `$DB/{entity}/{id}`. A create gets a 400 in agent and cluster mode, with a message naming the reason, when the id is empty, is longer than 512 bytes, contains `/`, `+`, `#` or a NUL character, or is one of the reserved ids `create`, `list`, `shared` and `events`. `$DB/{entity}/create`, `/list` and `/shared` are the collection operations, and `$DB/{entity}/events` belongs to the change event namespace, which clients cannot publish to. Matching is exact and case-sensitive: the entity name `events` and ids such as `events-1`, `Create` or `update` work like any other. The same rule applies to `Database::create` when MQDB is embedded as a library, which also refuses an entity name containing `/`. A record stored under such an id by an older version, or restored from a backup with `Database::restore_logical`, is handled as follows: one with a `/`, `+`, `#` or NUL character, or the id `events`, cannot be read, updated or deleted by its topic, but `list` still returns it whenever it matches the filter. One with an empty id or an id longer than 512 bytes behaves the same in agent mode, whose topic parser refuses both, while cluster mode, whose topic parser checks neither, still reads, updates and deletes it by topic: an empty id at `$DB/{entity}/`, `$DB/{entity}//update` and `$DB/{entity}//delete`, a long id at `$DB/{entity}/{id}`, `$DB/{entity}/{id}/update` and `$DB/{entity}/{id}/delete` like any other. One with the id `create`, `list` or `shared` can be updated and deleted, but a read of it is taken as that collection operation, so delete it rather than read it. An admin removes any of these records, in agent and cluster mode, with `$DB/_admin/record/{entity}/delete` and the payload `{"id": "<stored id>"}` (#455). The entity name must be one a topic accepts (letters, digits, `_` and `-`, at most 128 bytes). It runs the same delete as `$DB/{entity}/{id}/delete`, so indexes, unique values, foreign key actions, share grants and the change event are handled the same way, a cluster sends it to the record's primary, and it answers the same way: `{"status":"ok","data":{"deleted":true,"id":"<stored id>"}}`, or the same error, 404 for an id with no record. A payload that is not JSON or has no string `id` gets a 400. It is protected like every other `$DB/_admin/` topic. A change event whose topic would carry such an id, one holding `+`, `#` or NUL, is not published, whichever way the record is created, updated or deleted, cascades included; scoped events, whose topics carry an escaped scope value instead of the id, are published as usual, and everything else about the write happens as usual. `Database::restore_logical` does not check record ids, so old backups still restore, but it refuses a record whose entity name contains `/` with the same error as `Database::create`: the restore stops at that record and returns the error, and the records before it in the file stay restored.

A record's id is its key and cannot be changed. An update ignores an `id` field in its payload, in agent and cluster mode, and stores nothing from it: the reply and later reads show the key as `id`.

#### Sharing Operations

A create from a non-admin sets the owner field to the sender when the payload leaves it out, and a create that carries any other value gets a 403 (`the ownership field 'x' must match the sender`) and stores nothing, in agent and cluster mode. A value equal to the sender is accepted. A non-admin's create whose payload is not a JSON object gets a 400 (`validation error: create payload must be a JSON object`; in cluster mode an empty payload gets `invalid JSON payload`) and stores nothing. Admins and the internal service can still create a record with any owner or none.

An update can't change a record's owner field unless it comes from an admin: an owner or `edit` grantee gets a 403 and nothing is applied, while a value equal to the stored one is allowed. In agent mode an admin with an unlocked vault gets the 403 too, and an `edit` grantee with an unlocked vault gets a 400 for any update.

An owner can share any ownership-enabled entity (the motivating case is diagrams) with a named user at `view` or `edit`. Grants are stored in a server-managed `_shares` entity that is **not** reachable via generic CRUD — mutate them only through these topics. Agent and cluster mode both support them (see the cluster notes below); the embedded WASM build rejects these operations. Design: [docs/design/diagram-sharing.md](docs/design/diagram-sharing.md); manual tests: [docs/testing/17-sharing.md](docs/testing/17-sharing.md).

| Topic | Action |
|-------|--------|
| `$DB/{entity}/{id}/share` | Grant access (payload: `{"grantee","permission","cascade"}`; permission is `view` or `edit`, cascade defaults to `true`) |
| `$DB/{entity}/{id}/unshare` | Revoke a grant (payload: `{"grantee","cascade"}`) |
| `$DB/{entity}/{id}/shares` | List a resource's grants (owner/admin only) |
| `$DB/{entity}/shared` | List resources shared with the caller |

`share`/`unshare` cascade by default over self-references (a diagram and the diagrams it links to); a direct share sets the level while a cascade only raises an existing grant. A cascade reaches only records the sharer may share: an existing record the sharer owns, or any existing record when the sharer is an admin or the request has no authenticated sender. Other referenced records, including dangling references, are skipped and not followed further, and `share` reports them as `resources_skipped`. A cascade visits at most 256 records, skipped ones included; when it drops a reference for that reason, `share` reports `cascade_truncated: true`. A cascading `unshare` clears the records a cascade share reaches, then follows references through other users' records too, in a second walk with its own 256-record bound; by a non-admin it removes only the grants that same sharer gave on another user's record and leaves the others alone, and on the sharer's own records it reaches that way it removes the grantee's grants as on any of them. A cascade share takes over a grant someone else gave the grantee on a record it reaches, keeping the higher level, so that user's unshare no longer removes it. Any cascading `unshare` clears any grant left on a reference whose record no longer exists. Read requires `view`, update requires `edit`; delete stays owner-only, and a direct delete clears the resource's grants, as does an FK `cascade` for every record it removes, and so does a TTL expiry. In OAuth deployments `grantee` is an email resolved to the registered user's canonical id; sharing with an as-yet-unregistered email stores a **pending** grant (inert until that user first signs in, at which point it is filled automatically and access is granted without re-sharing). With password/SCRAM auth `grantee` is the username.

**In a cluster.** A grant is stored on its resource's partition, so `share`, `unshare`, `shares` and the share checks on read and update run on the node that holds that partition's primary; a node that is not the primary forwards the request there. While a partition is changing primary, reads, updates, deletes, `share`, `unshare` and `shares` on it can fail with a 503 that the client must retry, and `shares` and the read and update checks can be answered by a node whose copy of the grants is not current. `shared` sends a `_shares` list to every node and returns the matching resources. An OAuth email grantee is resolved to the canonical id across partitions. A direct delete, an FK `cascade` delete and a TTL expiry clear the record's grants. Not yet in cluster mode:

- A pending grant is stored but stays inert, because it is not filled when its user signs in ([#122](https://github.com/LabOverWire/MQDB/issues/122)).
- A cascade grants only referenced records held by the shared record's primary. It skips a reference held by another primary (logging a warning and counting it in `resources_skipped`) and does not follow references beyond it, even to records back on the original primary; the other references are still followed ([#122](https://github.com/LabOverWire/MQDB/issues/122)).
- `unshare` revokes only the named record and never cascades ([#247](https://github.com/LabOverWire/MQDB/issues/247)).
- A `share` payload that omits `cascade` does not cascade ([#248](https://github.com/LabOverWire/MQDB/issues/248)); the `mqdb share` CLI always sends the field.
- Child-entity derivation (`--ownership-derive`, [#210](https://github.com/LabOverWire/MQDB/issues/210)) and scoped events (`--scoped-events`, [#211](https://github.com/LabOverWire/MQDB/issues/211)), both described below, are agent mode only.

**Child-entity derivation.** Child records (e.g. a diagram's nodes/edges) can inherit access from their parent via `--ownership-derive` (env `MQDB_OWNERSHIP_DERIVE`), a comma-separated map of `child=fk_field>parent_entity` (e.g. `nodes=diagramId>diagrams,edges=diagramId>diagrams`). A derived child's read requires `view` on the parent, a list returns only the children the sender could read, and create/update/delete require `edit`. A non-admin's update that would change the parent reference gets 403 (`the derived parent field 'diagramId' cannot be changed`) and nothing is applied, even when it also changes other fields; a value equal to the stored one is allowed, compared as JSON. So only an admin moves a child, an `on_delete: set_null` foreign key on the parent reference can still clear it when the parent is deleted, and an editor cannot move a child into a diagram they cannot edit. A parent entity may itself be derived, as in `ports=nodeId>nodes,nodes=diagramId>diagrams`: access to a port then follows the chain to the first entity that has an `--ownership` field, and that record decides with the same owner, share and admin rules. A chain that ends at an entity with neither an owner field nor a derivation leaves a child that carries its parent reference unrestricted. In a chain that reaches an owned entity, a missing record, or a missing or non-string parent reference on a record above the requested child, answers 404 as a missing parent does. In either kind of chain, the requested child's own missing reference answers 400. A map with a cycle, such as `a=x>b,b=y>a` or `folders=parentId>folders`, is refused at startup. Without a mapping a child entity is unrestricted (default), so derivation is opt-in per deployment.

**Event confidentiality.** By default change events broadcast on `$DB/{entity}/events/#` to every authenticated subscriber. Enabling `--scoped-events` (env `MQDB_SCOPED_EVENTS`) routes events for ownership-enabled and derived entities to per-recipient topics `$DB/u/{recipient}/events/{entity}/{id}` — the owner plus its share grantees (children resolve recipients through the parent, or through the first record up the chain whose entity has an `--ownership` field in a derivation chain). The broker only lets a user subscribe to their own `$DB/u/{me}/events/#`. Global entities keep the broadcast topic. **This is a breaking change for subscribers** (subscribe to `$DB/u/{me}/events/#` instead of `$DB/{entity}/events/#`), so it is opt-in; enable it on the broker and the client together. Granting or revoking access itself emits a `_shares` event to the affected grantee's namespace (so a client learns of gained or lost access without polling); when an admin shares or unshares on an owner's behalf, the owner is notified too.

**Scoped event access.** With `--event-scope {scope}=field`, a record's change events go to `$DB/{scope}/{value}/events/{op}` (the scope record) or `$DB/{scope}/{value}/{entity}/events/{op}` (its children) instead of `$DB/{entity}/events/#`. When `{scope}` has `--ownership` or `--ownership-derive`, a non-admin may subscribe to a filter that reaches those topics only with `view` access to the scope record, checked the same way as a read. That covers the owner and view or edit grantees. The record must already exist, so create it before subscribing. A filter that crosses scope values, such as `$DB/{scope}/+/#`, `$DB/{scope}/#` or `$DB/#`, is admin-only, and `$share/{group}/` makes no difference. `{value}` always takes one topic level: `%`, `/`, `+`, `#` and NUL are written as `%25`, `%2F`, `%2B`, `%23` and `%00`, and the value `events` as `%65vents`, so a record `a/b` is watched with `$DB/{scope}/a%2Fb/#`. The event payload keeps the original value. Non-admins cannot publish to any of these topics.

The check runs when a client subscribes and when a persistent session resumes. A subscription already live when access is revoked keeps receiving events until the client reconnects or unsubscribes. A scope entity with no ownership of its own has no check, even if its children have owners. In cluster mode the publish refusal and the topic encoding apply, but the subscribe check does not: any user can subscribe to a scope's events there.

`$DB/{scope}/{value}/#` also reaches the requests that name that record, such as `$DB/{scope}/{value}/update`, so a user with `view` access receives other users' request payloads for that one record. To receive events only, use `$DB/{scope}/{value}/events/#` and `$DB/{scope}/{value}/+/events/#`. Other request filters on the scope entity are refused, see Request topics under Topic Protection, including `$DB/+/{value}/#`, `$DB/{scope}/create/#`, `$DB/{scope}/list/#` and `$DB/{scope}/shared/#`. In cluster mode there is no view check, so `$DB/{scope}/{value}/#` is refused for non-admins when `{scope}` has ownership. Use the two `events` filters there.

#### Admin Operations

| Topic | Action |
|-------|--------|
| `$DB/_admin/schema/{entity}/set` | Set schema |
| `$DB/_admin/schema/{entity}/get` | Get schema |
| `$DB/_admin/constraint/{entity}/add` | Add constraint |
| `$DB/_admin/constraint/{entity}/list` | List constraints |
| `$DB/_admin/backup` | Create backup |
| `$DB/_admin/backup/list` | List backups |
| `$DB/_admin/restore` | Not served online; returns an error pointing to `mqdb restore --db` |
| `$DB/_admin/consumer-groups` | List consumer groups |
| `$DB/_admin/consumer-groups/{name}` | Show consumer group details |
| `$DB/_admin/record/{entity}/delete` | Delete the record stored under the payload's `id`, for ids no topic can address (see the record id rules under CRUD operations) |

#### Subscription Management

| Topic | Action |
|-------|--------|
| `$DB/_sub/subscribe` | Create subscription (supports shared subscriptions) |
| `$DB/_sub/{id}/heartbeat` | Send heartbeat for shared subscription |
| `$DB/_sub/{id}/unsubscribe` | Remove subscription |

These topics are agent mode only. A cluster answers them with a 403 `subscription endpoints not supported in cluster mode` error.

### ACL Configuration

ACL rules control per-user topic access. MQDB supports direct user rules, RBAC roles, and role assignment.

```
# Direct user rules
user admin topic $DB/# permission readwrite

# Role-based access control (RBAC)
role editor topic $DB/users/# permission readwrite
role editor topic $DB/orders/# permission readwrite

role viewer topic $DB/+/list permission write
role viewer topic $DB/+/read permission write
role viewer topic $DB/# permission deny

# Assign roles to users
assign alice editor
assign bob viewer

# Wildcard rules (apply to all users)
user * topic $DB/+/events/# permission read
user * topic +/responses permission readwrite
```

Permission values: `readwrite`, `read` (subscribe only), `write` (publish only), `deny`.

### Topic Protection

MQDB enforces hardcoded protection on internal topics that cannot be overridden by ACL configuration. This prevents misconfigured ACLs from exposing internal machinery.

#### Protection Tiers

| Tier | Topics | Behavior |
|------|--------|----------|
| BlockAll | `_mqdb/#`, `$DB/_reply/#`, `$DB/_idx/#`, `$DB/_unique/#`, `$DB/_fk/#`, `$DB/_query/#`, `$DB/p+/#` | All access denied |
| ReadOnly | `$SYS/#`, `$DB/+/events/#`, `$DB/u/#`, and any topic under `$DB/{scope}/` with an `events` level with `--event-scope {scope}=...` | Subscribe allowed, publish denied. Subscribing to a scope's events is further limited, see Scoped event access |
| WriteOnly | `$DB/_sub/#`, `$DB/_auth/#`, `$DB/_vault/#` | Publish allowed, subscribe denied for every client, admins included |
| AdminRequired | `$DB/_admin/#`, `$DB/_verify/#` (see below), `$DB/_oauth_tokens/#`, `$DB/_identities/#`, `$DB/_identity_links/#` | Requires admin user or explicit ACL grant |

Entities starting with `_` (e.g., `_sessions`, `_mqtt_subs`) require admin access. Exceptions: any authenticated user may publish to `$DB/_vault/*` and `$DB/_auth/*`, but nobody can subscribe to them because their payloads carry passwords and passphrases. `$DB/_health` is accessible to any authenticated user, and `$DB/_sub/*` is a user-callable request channel (the `mqdb subscribe` command) — any authenticated user may publish subscribe/heartbeat/unsubscribe requests, but only the server consumes them, so subscribing to `$DB/_sub/*` is denied to prevent request snooping. For `AdminRequired` topics, non-admin users with an explicit ACL grant for the specific topic are also allowed access. This enables operator-provisioned service accounts (e.g., an email verifier with ACL grants for `$DB/_verify/#`) without requiring full admin privileges. With no `--acl` file there is no such grant, so `$DB/_verify/#` is open only to admins and the internal service.

Every tier applies the same way to a shared subscription: `$share/{group}/{filter}` is checked as `{filter}`.

Filters that reach `$DB/_auth/*` or `$DB/_vault/*` through a wildcard, such as `$DB/#`, `$DB/+/#`, `$DB/+/+` and `$DB/+/unlock`, are refused for every client, admins included. So are filters that reach `$DB/_reply/*` through a wildcard, such as `$DB/+/http/#` and `$DB/+/vault/+`. Admins can subscribe to `$DB/{entity}/#` for each entity they need. A non-admin is also refused any filter with a wildcard entity level unless it has an `events` level, such as `$DB/+/create` or `$DB/+/+/update`, because it would reach internal entities and verification messages. `$DB/+/events/#` stays open. These checks do not depend on `--ownership`.

Client ids starting with `mqdb-` are reserved for MQDB's own clients, which connect as the internal service account. Any other user connecting with such an id is refused with `Client Identifier not valid`. The CLI's `mqdb-cli-` ids are the exception. With no authentication configured, there is no service account and the prefix is not reserved.

**Request topics.** With `--ownership` or `--ownership-derive`, a non-admin cannot subscribe to a filter that reaches a request topic of an entity with ownership, so one user cannot read another's request payloads. Request topics are `$DB/{entity}/create`, `/list`, `/shared`, `/{id}`, and `/{id}/update`, `/delete`, `/share`, `/unshare`, `/shares`. The check covers wildcards that reach them, such as `$DB/{entity}/+` and `$DB/{entity}/#`, with or without `$share/{group}/`, and an ACL grant does not lift it. Admin users and the internal service are exempt. To watch changes, subscribe to `$DB/{entity}/events/#` instead of `$DB/{entity}/#`. Requests of an entity with no ownership stay open when the filter names that entity, and an agent or cluster with no ownership has no such check. A filter that reaches only event topics or other levels stays open, so a client can use `$DB/{entity}/{id}/replies/#` or, under an entity with no ownership, `$DB/clients/{id}/#` as its own response topic in agent mode. Cluster mode does not deliver replies sent to a `$DB/` response topic. In both modes a request is refused, without a reply, when its sender may not publish to its response topic under the ACL and topic protection. Reply topics themselves are not protected: any user can subscribe to `resp/#` and read replies.

`$DB/u/#` is the reserved per-user scoped-events namespace (`--scoped-events`). Publishing is service-only — blocked for all external users regardless of the flag — so only the internal event publisher writes there. Subscribing is allowed by the ReadOnly tier, and when scoped events are enabled a user may only subscribe to their own `$DB/u/{me}/events/#`. Because the top-level `u` segment is reserved, `u` cannot be used as a regular entity name.

#### Admin User Configuration

```bash
mqdb agent start --db /path/to/db --admin-users alice,bob

mqdb cluster start --node-id 1 --db /path/to/db --admin-users alice,bob \
    --quic-cert server.pem --quic-key server.key --license /path/to/license.key
```

Admin users have access to `$DB/_admin/*` topics (schema, constraints, backup), `$DB/_oauth_tokens/*` topics, and internal entities (`_sessions`, `_mqtt_subs`, etc.).

#### Internal Service Bypass

Internal MQDB components authenticate using a dynamically generated, node-local service username (`mqdb-internal-<UUID>`) and password created at startup. This identity is unique to each node and is automatically registered with its local broker. Topic protection checks the authenticated user identity (not client ID) to grant these internal components unrestricted access to cluster topics. This mechanism is secure because the credentials are random, ephemeral, and node-local, preventing external clients from spoofing internal access.

#### Protection Flow

```
Client Request
     │
     ▼
┌─────────────────────────────────┐
│  Topic Protection Layer         │ ← Hardcoded blocks (cannot override)
└─────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────┐
│  ACL Layer                      │ ← User-configured permissions
└─────────────────────────────────┘
```

### Authentication

Production deployments should always configure an authentication method. Without one, the broker accepts anonymous connections. The `mqdb dev start-cluster` command handles this automatically by generating a password file with default credentials (`admin` / `admin`).

MQDB supports multiple authentication methods, configurable via agent/cluster start flags:

**Password file** (`--passwd`): Simple username:password file (Argon2 hashed via `mqdb passwd`).

**SCRAM-SHA-256** (`--scram-file`): Challenge-response authentication without transmitting passwords. Generate credentials with `mqdb scram`.

**JWT** (`--jwt-algorithm`, `--jwt-key`): Token-based authentication using the MQTT password field. Supports HS256, RS256, ES256 algorithms with optional issuer/audience validation.

**Federated JWT** (`--federated-jwt-config`): Multiple JWT issuers with per-issuer keys and validation rules, configured via a JSON file.

**Email/password** (`--email-auth`): Built-in email/password registration and login via the HTTP API. Requires `--http-bind`. Includes a provider-agnostic email verification protocol — MQDB publishes verification challenges over MQTT, and external verifier clients (email sender, SMS gateway, etc.) subscribe, deliver proof out-of-band, and report delivery receipts.

**Rate limiting** (enabled by default): Protects against brute-force attacks. Configurable via `--rate-limit-max-attempts`, `--rate-limit-window-secs`, `--rate-limit-lockout-secs`. Disable with `--no-rate-limit`.

```bash
# Agent with password + ACL auth
mqdb agent start --bind 0.0.0.0:1883 --db ./data/mydb --passwd passwd.txt --acl acl.txt

# Agent with SCRAM + ACL auth
mqdb agent start --bind 0.0.0.0:1883 --db ./data/mydb --scram-file scram.txt --acl acl.txt

# Agent with JWT auth
mqdb agent start --bind 0.0.0.0:1883 --db ./data/mydb \
    --jwt-algorithm hs256 --jwt-key secret.key --jwt-issuer myapp --acl acl.txt

# Agent with federated JWT (multiple issuers)
mqdb agent start --bind 0.0.0.0:1883 --db ./data/mydb \
    --federated-jwt-config jwt_providers.json --acl acl.txt

# Agent with email/password registration and verification
mqdb agent start --bind 0.0.0.0:1883 --db ./data/mydb \
    --http-bind 0.0.0.0:3000 --email-auth \
    --jwt-algorithm hs256 --jwt-key secret.key --passwd passwd.txt
```

### Auth HTTP API

When `--http-bind` is set, the following HTTP endpoints are available:

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/auth/register` | Register with email and password (requires `--email-auth`) |
| POST | `/auth/login` | Login with email and password (requires `--email-auth`) |
| POST | `/auth/ticket` | Exchange session cookie for a short-lived MQTT JWT |
| GET | `/auth/session` | Check current session status |
| POST | `/auth/logout` | Destroy the session |
| POST | `/auth/password/change` | Change password (requires `--email-auth`, verified email) |
| POST | `/auth/password/reset/start` | Start password reset (requires `--email-auth`, unauthenticated) |
| POST | `/auth/password/reset/submit` | Submit reset code + new password (requires `--email-auth`, unauthenticated) |
| POST | `/auth/verify/start` | Start email verification challenge (requires `--email-auth`) |
| POST | `/auth/verify/submit` | Submit verification code (requires `--email-auth`) |
| GET | `/auth/verify/status` | Check email verification state (requires `--email-auth`) |
| GET | `/oauth/authorize` | Start OAuth flow (requires OAuth provider config) |
| GET | `/oauth/callback` | OAuth callback |
| POST | `/oauth/refresh` | Refresh OAuth token |

All auth endpoints use cookie-based sessions. The `/auth/ticket` endpoint exchanges a valid session for a JWT that can be used to authenticate MQTT connections.

A successful `POST /auth/password/change` keeps the caller's session and destroys every other HTTP session for the same user; their JWTs' `jti` claims are added to the revocation store so any reissued MQTT ticket is rejected. `POST /auth/password/reset/submit` does the same for every session of the target user (no caller session at reset time).

### Password Change & Reset MQTT API

Password change and reset are also available over MQTT 5.0 request-response for JWT-authenticated users. The MQTT path destroys every HTTP session for the affected user and revokes their JTIs, matching the HTTP-path behavior.

| Topic | Payload | Description |
|-------|---------|-------------|
| `$DB/_auth/password/change` | `{"current_password": "...", "new_password": "..."}` | Change password (requires verified email) |
| `$DB/_auth/password/reset/start` | `{"email": "user@example.com"}` | Start password reset (sends verification code) |
| `$DB/_auth/password/reset/submit` | `{"challenge_id": "...", "code": "...", "new_password": "..."}` | Submit reset code + new password |

## Vault Encryption

> **Server-side only.** This section describes the `mqdb-vault` crate, which provides selective field-level encryption for the agent and cluster. The client-side `mqdb-wasm` crate has a **separate** encryption feature (`Database.openEncrypted`) that wraps the entire IndexedDB-backed database. They share crypto primitives but solve different problems — see [crates/mqdb-wasm/README.md](crates/mqdb-wasm/README.md#client-side-encryption-vs-server-side-vault) for the comparison.

Per-user transparent encryption at rest. Each user derives an AES-256-GCM key from a passphrase. When the vault is unlocked, MQTT reads and writes transparently decrypt and encrypt owned entity fields. When locked, raw ciphertext is returned. Users without the vault key always see ciphertext, proving data is encrypted at rest.

All JSON leaf values at any depth are encrypted, including strings, numbers, booleans, and nulls inside nested objects and arrays. Non-string types are serialized before encryption and restored to their original types on decryption. Keys starting with `_` (system metadata) are skipped at all depths; the ownership field and `id` are skipped at the top level only.

Vault encryption requires the `--ownership` flag on at least one entity.

### Vault HTTP API

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/vault/enable` | Derive key from passphrase, encrypt all owned records |
| POST | `/vault/unlock` | Re-derive key, resume transparent decryption |
| POST | `/vault/lock` | Remove key from memory (reads return ciphertext) |
| POST | `/vault/change` | Change passphrase (re-encrypts all records with new key) |
| POST | `/vault/disable` | Decrypt all records and remove vault key permanently |
| GET | `/vault/status` | Check vault state (`vault_enabled`, `unlocked`) |

All HTTP vault endpoints require an authenticated session (cookie-based). Enable/unlock/change/disable require a JSON body with `passphrase` (and `old_passphrase`/`new_passphrase` for change).

### Vault MQTT API

Vault operations are also available over MQTT 5.0 request-response, using the `response_topic` publish property. User identity is resolved from the `x-mqtt-sender` user property (set automatically for JWT-authenticated connections).

| Topic | Payload | Description |
|-------|---------|-------------|
| `$DB/_vault/enable` | `{"passphrase": "..."}` | Derive key, encrypt all owned records |
| `$DB/_vault/unlock` | `{"passphrase": "..."}` | Re-derive key, resume transparent decryption |
| `$DB/_vault/lock` | `{}` | Remove key from memory |
| `$DB/_vault/change` | `{"old_passphrase": "...", "new_passphrase": "..."}` | Re-encrypt all records with new key |
| `$DB/_vault/disable` | `{"passphrase": "..."}` | Decrypt all records, remove vault |
| `$DB/_vault/status` | `{}` | Check vault state |

The MQTT and HTTP vault paths share the same rate limiter for unlock attempts.

Vault works in both agent and cluster modes. In cluster mode, vault decrypt operations are forwarded to the node that owns the partition, with responses routed back transparently. MQTT vault admin topics are not supported in cluster mode.

### Example

```bash
mqdb agent start --db /tmp/vault-demo/db --bind 127.0.0.1:1883 \
    --http-bind 127.0.0.1:3000 --ws-bind 127.0.0.1:8083 \
    --passwd passwd.txt --jwt-algorithm hs256 --jwt-key jwt.key \
    --ownership notes=userId --no-rate-limit
```

See `examples/vault-mqtt/` for a single-node demo and `examples/vault-cluster/` for a multi-node E2E test.

## Observability

MQDB supports OpenTelemetry tracing via OTLP export. When enabled, every database operation (create, read, update, delete, list) and schema/constraint change produces a trace span with entity name, record ID, and operation type.

### Enabling OpenTelemetry

Build with the `opentelemetry` feature:

```bash
cargo build --release --bin mqdb --features opentelemetry
```

Start the agent with an OTLP collector endpoint:

```bash
mqdb agent start --db ./data/mydb --passwd passwd.txt \
    --otlp-endpoint http://localhost:4317 \
    --otel-service-name my-service \
    --otel-sampling-ratio 1.0
```

| Option | Description | Default |
|--------|-------------|---------|
| `--otlp-endpoint` | OTLP collector endpoint (enables tracing) | (none) |
| `--otel-service-name` | Service name in traces | `mqdb` |
| `--otel-sampling-ratio` | Sampling ratio 0.0-1.0 | `0.1` |

OTel is only active when `--otlp-endpoint` is provided. Without it, the agent behaves identically to a non-OTel build.

### Logging

With `RUST_LOG` unset, `agent start` and `cluster start` log at `warn` and above, and the other commands log errors only. `RUST_LOG` replaces that default whenever it is set, for example `RUST_LOG=info` or `RUST_LOG=mqdb=debug`. `agent start` writes its log to stdout; the other commands write theirs to stderr. With `--otlp-endpoint` in an `opentelemetry` build, the OpenTelemetry subscriber logs at `info` when `RUST_LOG` is unset. `mqdb dev start-cluster` starts its nodes with `RUST_LOG=info` unless `RUST_LOG` is set.

### Span Hierarchy

```
database_operation (entity, topic)
  └── execute_with_sender (op = create|read|update|delete|list)
        └── create / read / update / delete / list (entity, id)
```

The `database_operation` span links to the W3C `traceparent` from the incoming MQTT message, enabling end-to-end trace correlation from client through broker to database.

### Compatible Backends

Any OTLP-compatible collector works: Jaeger, Grafana Tempo, Datadog, Honeycomb, AWS X-Ray (via ADOT collector).

## Distributed Clustering

> Clustering requires the `cluster` feature on the `mqdb` CLI (enabled by default). To build without cluster code, use `--no-default-features` (and add `--features http-api` to keep the HTTP server).

MQDB supports distributed clustering with automatic failover and partition rebalancing. The cluster distributes data across 256 fixed partitions with a configurable replication factor (RF=2 by default). Raft consensus manages cluster topology and partition ownership. All inter-node communication flows over QUIC streams with mTLS mutual authentication.

### Starting a Cluster

```bash
# Generate TLS certificates for QUIC transport (includes both serverAuth and clientAuth EKU)
./scripts/generate_test_certs.sh

# Node 1 (first node becomes Raft leader)
./target/release/mqdb cluster start --node-id 1 --bind 127.0.0.1:1883 \
    --db /tmp/mqdb-node1 \
    --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
    --license /path/to/license.key

# Node 2 (peers with node 1)
./target/release/mqdb cluster start --node-id 2 --bind 127.0.0.1:1884 \
    --db /tmp/mqdb-node2 --peers "1@127.0.0.1:1883" \
    --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
    --license /path/to/license.key

# Node 3 (peers with BOTH existing nodes)
./target/release/mqdb cluster start --node-id 3 --bind 127.0.0.1:1885 \
    --db /tmp/mqdb-node3 --peers "1@127.0.0.1:1883,2@127.0.0.1:1884" \
    --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
    --license /path/to/license.key
```

> **Every node must end up peered with every other node.** Inter-node messages are delivered over
> direct peer connections and are never relayed, so a node with no direct link to another silently
> misses its subscriptions, presence and cross-node publishes, and cannot read data whose partition
> primary it is.
>
> A node dials the nodes in its `--peers` and the nodes that have dialled it, whose addresses it
> keeps in `peer_addrs` in its `--db` directory. It never dials a node it has only heard about, so
> list the nodes started before it, as above; the links to nodes started afterwards are created when
> *those* nodes dial in. A node keeps redialling a known peer that has no link, or that it holds
> dead, starting at once and backing off to every 5 seconds, then every minute once the peer has been
> gone for 5 minutes, so a restarted node re-links without a change to its `--peers`. A separate check
> once a minute also dials every known peer not heard from lately, so a long silent peer that still
> accepts connections can see up to two dials a minute. A peer that accepts a connection, has sent no
> heartbeat and is not held dead sees only that once a minute dial: a `--peers` node with no verdict,
> because only restored voters get one before a first heartbeat, and a restored voter not in
> `--peers`, whose verdict does not reach the list the fast redial reads. A restored voter in
> `--peers` gets its verdict and the fast redial. A learned address is replaced when the peer dials in from a new one, and any address is dropped if
> a different node answers on it, which is then dialled there instead. An address that turns out to
> be this node itself is dropped too, and that peer is relinked only when it dials in. A `--peers`
> address returns on the next start.
>
> A node restarted with its data counts every node named in its stored partition map or Raft log
> as a voter, whether or not that entry committed. It does not lead alone if any other node is
> named, and it starts no election until it has links to a majority of them. It answers data
> requests with a 503 until it has matched a leader's log up to that leader's commit point or taken
> a snapshot from it, or has become leader and committed an entry of its own term. If a majority of those nodes never returns
> it stays that way, and there is no option to force it to lead. Only a node whose stored state
> names no other node leads alone, after 10 seconds: a single-node cluster, or an empty data
> directory with no `--peers`. So point a node replacing a lost one at its peers.
>
> **Warning:** do not replace every node of a cluster and then restart them. In a test that replaced
> all three nodes one at a time and restarted the new ones, nothing was missing before the restart
> and most acked records read 404 after it, about 2250-2390 of 3500, unchanged 90 seconds later. The
> cause is inferred from the pattern, not traced: a replica keeps an imported snapshot only in memory
> (#287).
>
> A restarted node treats a named node it has not heard from within 30 seconds of starting as dead,
> so a node slower than that has its partitions moved to their replicas, and gets partitions back
> from the rebalance. Until its first heartbeat such a node is not a target: no failover, rebalance
> or forced rebalance gives it a role. A partition whose only other holder is such a node stays
> mapped until that node's first heartbeat, when the next failover pass promotes it, or until its
> 30 second verdict, when the partition waits for a holder to return. A member first named by a
> snapshot from the leader, or named again after its verdict, gets the same 30 seconds.
>
> A node back after that verdict usually holds no partitions. The rebalance on its return can give
> it nothing, and later periodic checks, 30 seconds apart, give it replicas and then primaries, so it
> serves its share later than a node that returned before the verdict, which keeps its partitions.
> The cluster answered for those partitions in the meantime. After a double death it may still hold
> kept replica entries, in which case its return plans nothing and the next periodic check promotes
> it.
>
> Failover and rebalance move a partition only to a live replica, meaning one heard from and not yet
> declared dead, which can be a node that has just died. That replica may itself have no copy yet.
> It waits for one while a source it knows of is alive, and while the map still names a replica, and
> otherwise takes the role empty. It also takes the role after 90 seconds on a source it never heard
> from, and 30 seconds after an import with an unfinished catchup with what arrived, even with the
> source alive. If both copies of a partition are gone it stays mapped to them, rather than move to
> a node with no mapped copy and answer 404. Requests for it get no response for about 30 seconds
> after the holders die, while the link to the dead primary is still up, and a 503 from then on. When
> its primary returns it serves at once if its copy is its own; if that copy came from a snapshot it
> waits like a node with no copy, including the 90 and 30 second limits above, for the replica or
> until the map no longer names a dead one. When its replica
> returns it is promoted at the next periodic check, up to 30 seconds later. Replication is
> asynchronous, so a replica promoted this way can lack writes its primary acked, and those writes
> are not merged back when the primary returns. If you know the holders are never coming back,
> `mqdb cluster rebalance` on the Raft leader gives those partitions to a live node, which starts
> them empty. Failover waits until 1.5 seconds have passed with no new death, so deaths detected
> closer together than that count as one. Nodes killed together can be detected up to about a second
> apart, which leaves about half a second of margin; if they split, the first failover promotes the
> second holder and drops the first from the map. A restored holder not yet heard from gets its 30
> second verdict on its own clock, so that margin does not apply to it. A partition that has lost one copy can stay on the other indefinitely (#327).
> If that holder dies at any later time, the partition stays unavailable until that holder returns,
> with the same wait if its copy came from a snapshot, or you run `mqdb cluster rebalance` on the
> Raft leader; the holder that left the map earlier does not help when it returns. A leader without
> links to a majority proposes no failover at all until it has them again.
>
> Do not reuse addresses with an old data directory under the same CA: a node dials the addresses in
> its `peer_addrs` with no `--peers`, so an old node can join another cluster (#329). With a new id
> it takes primaries there. With an id already in use it disrupts elections and acked records can
> read 404. A wrong-peer check only fires when the ids differ.
>
> A restarted node that cannot reach a majority of its stored voters stays at 503 and acks nothing
> until a majority returns, with no way to force it (#330). In a two-node cluster that means one
> node alone serves nothing. Partitions on a node still missing after a full restart wait for the
> 30 second rule above before they fail over. `mqdb cluster rebalance` on the Raft leader after a
> restart can answer ok
> and leave partitions at 503 for about 90 seconds while their new primaries wait for a silent
> source, after which they start empty.
>
> This does not stop every disruption. A returning node with links to a majority that excludes the
> leader can still raise the term and depose it (#314). Voter sets are not committed membership
> (#157): two nodes that were down while others joined can reach a majority of their old set.
>
> Run `mqdb cluster status` after starting or restarting a node — it reports any `UNLINKED` nodes.
> A link that dies without closing stays listed until it times out, about 30 seconds, so `UNLINKED`
> misses it for that long. The broker logs a warning every minute while the mesh is incomplete, and
> when a peer dial fails. These log at `WARN`, which a broker shows by default (see [Logging](#logging)).

### Cluster CLI Commands

```bash
# Start a cluster node
mqdb cluster start --node-id 1 --bind 0.0.0.0:1883 --db ./data/node1 \
    --quic-cert server.pem --quic-key server.key --license /path/to/license.key

# Check cluster status
mqdb cluster status

# Trigger partition rebalancing
mqdb cluster rebalance
```

### Cross-Node Pub/Sub

Subscriptions work transparently across nodes:

```bash
# Subscribe on Node 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "events/#" -i subscriber1

# Publish on Node 1 - subscriber on Node 2 receives it
mosquitto_pub -h 127.0.0.1 -p 1883 -t "events/test" -m "hello" -i publisher1
```

### Cluster Options

| Option | Description |
|--------|-------------|
| `--node-id` | Unique node ID (1-65535, required) |
| `--node-name` | Human-readable node name |
| `--bind` | MQTT listener address (default: 0.0.0.0:1883) |
| `--db` | Database directory path |
| `--peers` | All other cluster nodes, comma-separated (format: id@host:port). The cluster requires a full mesh: every node must be peered with every other node. |
| `--quic-cert` | TLS certificate for QUIC transport (must have serverAuth + clientAuth EKU) |
| `--quic-key` | TLS private key for QUIC transport |
| `--quic-ca` | CA certificate for mTLS peer verification (required for mTLS) |
| `--no-quic` | Disable QUIC and cluster communication (standalone mode) |
| `--no-persist-stores` | Disable store persistence (data lost on restart) |

### Cluster Transport

MQDB uses QUIC streams for all inter-node cluster communication — direct node-to-node with multiplexed streams, built-in flow control, and mTLS mutual authentication.

Each node exposes two QUIC endpoints that share the same certificate:

| Endpoint | Port | Purpose |
|----------|------|---------|
| MQTT broker QUIC listener | `--bind` port (e.g., 1883) | MQTT clients connecting over QUIC |
| Cluster inter-node transport | `--bind` port + 100 (e.g., 1983) | Heartbeats, Raft consensus, data replication |

When `--quic-ca` is provided, the cluster transport enables mTLS: each node verifies the peer's certificate against the CA before accepting or initiating a connection. The same `--quic-cert`/`--quic-key` serves both server and client roles. Without `--quic-ca`, the cluster falls back to one-way TLS with a warning.

```bash
# Start a 3-node cluster with mTLS (QUIC transport is the default)
mqdb dev start-cluster --nodes 3 --clean --license /path/to/license.key
```

### Data Persistence

Cluster nodes persist all data to disk by default: sessions, topic subscriptions, retained messages, QoS 1/2 in-flight state, and all `$DB/#` entity data. Storage uses an LSM-tree backend at `{db-path}/stores/`. On startup, nodes automatically recover persisted data and rebuild routing indexes.

Use `--no-persist-stores` for testing or ephemeral deployments where data doesn't need to survive restarts.

### Cluster Mode Features

| Feature | Status | Notes |
|---------|--------|-------|
| CRUD operations | Full | create, read, update, delete, list |
| Cross-node pub/sub | Full | Automatic routing with topic index broadcast |
| TTL expiration | Full | 60-second cleanup interval |
| Schema validation | Partial | Set with the same field map as agent mode and broadcast to every node; enforced on create and on updates the primary receives directly. Forwarded updates are not checked (#293) and defaults are not applied (#270) |
| Authentication | Full | Password, SCRAM, JWT, federated JWT, rate limiting |
| Backups | Partial | Per-node only (no cluster-wide snapshot); `mqdb restore` supports agent databases only |
| Unique constraints | Full | Distributed reserve-commit-release protocol across nodes |
| Foreign key constraints | Full | Distributed existence checks, owner-aware cascade/set-null with ack-wait, in-memory reverse index |
| NOT NULL constraints | — | Agent mode only; not yet available in cluster mode |
| Sharing | Partial | share/unshare/shares/shared work across nodes; the gaps are listed under [Sharing Operations](#sharing-operations) |
| Consumer Groups | Partial | Shared subscriptions work; group tracking is local |

## CLI Tool

The `mqdb` CLI provides command-line access to a running MQDB agent.

### Installation

```bash
# Full build with clustering and HTTP API (default)
cargo build --release --bin mqdb

# Agent-only with HTTP API (no cluster code)
cargo build --release --bin mqdb --no-default-features --features http-api

# Minimal agent (no cluster, no HTTP server)
cargo build --release --bin mqdb --no-default-features
```

**CLI feature flags** (defined in `crates/mqdb-cli/Cargo.toml`):

| Feature | Default | Effect |
|---------|---------|--------|
| `cluster` | yes | Enables `mqdb cluster *` commands and the distributed runtime. |
| `http-api` | yes | Enables the HTTP server used for OAuth, email/password auth, and the vault HTTP API. Without it, the HTTP server is not compiled in; `--http-bind` logs a warning and is ignored. |
| `opentelemetry` | no | Enables OTLP trace export (see [Observability](#observability)). |
| `dev-insecure` | no | Test-only shortcuts (anonymous mode, dev-login bypass). Never enable in production. |

### Environment Variables

Every CLI flag can be set via environment variable. This is the primary configuration method for Docker and ECS deployments. CLI flags take precedence over env vars when both are set.

**Client commands** (create, read, list, watch, etc.):

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_BROKER` | Broker address | `127.0.0.1:1883` |
| `MQDB_USER` | Username for authentication | — |
| `MQDB_PASS` | Password for authentication | — |

**Agent/cluster server** (`mqdb agent start`, `mqdb cluster start`):

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_BIND` | MQTT listener address | `127.0.0.1:1883` (agent), `0.0.0.0:1883` (cluster) |
| `MQDB_DB` | Database directory path | (required) |
| `MQDB_DURABILITY` | `immediate`, `periodic`, or `none` | `periodic` |
| `MQDB_DURABILITY_MS` | Fsync interval in ms | `10` |
| `MQDB_OWNERSHIP` | Ownership config (`entity=field` pairs) | — |
| `MQDB_OWNERSHIP_DERIVE` | Child-entity access derivation (`child=field>parent` pairs, agent mode only) | — |
| `MQDB_SCOPED_EVENTS` | Route change events to per-recipient topics for ownership-enabled entities (agent mode only) | `false` |
| `MQDB_PRESENCE` | Publish client connect/disconnect presence to `$DB/_presence/{client_id}` (retained, QoS 0; agent and cluster) | `false` |
| `MQDB_SPARKPLUG_AWARE` | Act as a Sparkplug Aware MQTT server: store each edge node's latest NBIRTH and DBIRTH and republish them retained on `$sparkplug/certificates/spBv1.0/...` (agent mode only) | `false` |
| `MQDB_MAX_RETAINED_MESSAGES` | Reject client retained publishes to new topics once this many retained messages are stored, counting the broker's `$SYS` topics, presence and Sparkplug certificates (agent mode only; `0` = no limit) | `0` |
| `MQDB_MAX_RETAINED_MESSAGE_SIZE` | Reject retained publishes with a larger payload, in bytes (agent and cluster; `0` = no limit) | `0` |
| `MQDB_EVENT_SCOPE` | Scope events by entity field | — |
| `MQDB_WS_BIND` | WebSocket bind address: MQTT over WebSocket on `/mqtt`; in agent mode a plain HTTP `GET /health` on the same port returns `200` for load balancer health checks | — |

**Authentication:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_PASSWD_FILE` | Path to password file | — |
| `MQDB_PASSWD` | Password file content (inline) | — |
| `MQDB_ACL_FILE` | Path to ACL file | — |
| `MQDB_ACL` | ACL file content (inline) | — |
| `MQDB_SCRAM_FILE` | Path to SCRAM credentials file | — |
| `MQDB_SCRAM` | SCRAM file content (inline) | — |
| `MQDB_JWT_ALGORITHM` | JWT algorithm: `hs256`, `rs256`, `es256` | — |
| `MQDB_JWT_KEY_FILE` | Path to JWT key file | — |
| `MQDB_JWT_KEY` | JWT key content (inline) | — |
| `MQDB_JWT_ISSUER` | JWT issuer claim | — |
| `MQDB_JWT_AUDIENCE` | JWT audience claim | — |
| `MQDB_JWT_CLOCK_SKEW` | JWT clock skew tolerance (seconds) | `60` |
| `MQDB_FEDERATED_JWT_CONFIG_FILE` | Path to federated JWT config | — |
| `MQDB_FEDERATED_JWT_CONFIG` | Federated JWT config JSON (inline) | — |
| `MQDB_CERT_AUTH_FILE` | Path to certificate auth file | — |
| `MQDB_CERT_AUTH` | Certificate auth content (inline) | — |
| `MQDB_ADMIN_USERS` | Comma-separated admin usernames | — |
| `MQDB_NO_RATE_LIMIT` | Disable auth rate limiting, including the HTTP `/auth/ticket` limit | `false` |

**Encryption and licensing:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_PASSPHRASE_FILE` | Path to encryption passphrase file | — |
| `MQDB_PASSPHRASE` | Encryption passphrase (inline) | — |
| `MQDB_VAULT_MIN_PASSPHRASE_LENGTH` | Minimum passphrase length for vault enable/change (0 = no minimum) | `0` |
| `MQDB_LICENSE_FILE` | Path to license key file | — |
| `MQDB_LICENSE` | License token (inline) | — |

**TLS/QUIC transport:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_QUIC_CERT_FILE` | Path to TLS certificate (PEM) | — |
| `MQDB_QUIC_CERT` | TLS certificate content (inline) | — |
| `MQDB_QUIC_KEY_FILE` | Path to TLS private key (PEM) | — |
| `MQDB_QUIC_KEY` | TLS private key content (inline) | — |
| `MQDB_QUIC_CA_FILE` | Path to CA certificate (cluster only) | — |
| `MQDB_QUIC_CA` | CA certificate content (inline, cluster only) | — |

**OAuth/Identity:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_HTTP_BIND` | HTTP server for OAuth | — |
| `MQDB_OAUTH_CLIENT_SECRET_FILE` | Path to OAuth client secret file | — |
| `MQDB_OAUTH_CLIENT_SECRET` | OAuth client secret (inline) | — |
| `MQDB_OAUTH_REDIRECT_URI` | OAuth redirect URI | auto |
| `MQDB_OAUTH_FRONTEND_REDIRECT` | Browser redirect after OAuth | — |
| `MQDB_COOKIE_SECURE` | Secure flag on session cookies | `false` |
| `MQDB_CORS_ORIGIN` | CORS allowed origin | — |
| `MQDB_TICKET_RATE_LIMIT` | Max `/auth/ticket` requests per minute per IP (ignored with `MQDB_NO_RATE_LIMIT`) | `10` |
| `MQDB_IDENTITY_KEY_FILE` | Path to identity encryption key | auto |
| `MQDB_IDENTITY_KEY` | Identity encryption key (inline) | auto |
| `MQDB_EMAIL_AUTH` | Enable email/password registration and login | `false` |

**Cluster-only:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_NODE_ID` | Unique node ID (1-65535) | (required) |
| `MQDB_NODE_NAME` | Human-readable node name | — |
| `MQDB_PEERS` | Peer nodes (`id@host:port,...`) | — |
| `MQDB_NO_QUIC` | Disable QUIC transport | `false` |
| `MQDB_BRIDGE_OUT` | Outgoing-only bridge direction | `false` |
| `MQDB_CLUSTER_PORT_OFFSET` | Cluster listener port offset | `100` |

**Observability:**

| Variable | Purpose | Default |
|----------|---------|---------|
| `MQDB_OTLP_ENDPOINT` | OTLP collector endpoint | — |
| `MQDB_OTEL_SERVICE_NAME` | Service name for traces | `mqdb` |
| `MQDB_OTEL_SAMPLING_RATIO` | Sampling ratio 0.0-1.0 | `0.1` |

**Inline content vs file paths:** For secrets and certificates, each `*_FILE` variable accepts a file path while the corresponding variable without `_FILE` accepts the raw content directly. The inline content variables are designed for container deployments where secrets are injected as environment variable values rather than mounted files. When both are set, the inline content takes precedence.

### Docker Deployment

All configuration is done via environment variables — no config files needed:

```bash
docker run -d \
  -e MQDB_DB=/data \
  -e MQDB_BIND=0.0.0.0:1883 \
  -e MQDB_PASSWD="admin:\$argon2id\$..." \
  -e MQDB_ADMIN_USERS=admin \
  -v mqdb-data:/data \
  -p 1883:1883 \
  mqdb:latest agent start
```

For secrets injected by ECS/Kubernetes, use the inline variables:

```bash
docker run -d \
  -e MQDB_DB=/data \
  -e MQDB_BIND=0.0.0.0:1883 \
  -e MQDB_JWT_ALGORITHM=hs256 \
  -e MQDB_JWT_KEY="$JWT_SECRET" \
  -e MQDB_PASSPHRASE="$VAULT_PASSPHRASE" \
  -e MQDB_LICENSE="$LICENSE_TOKEN" \
  -p 1883:1883 \
  mqdb:latest agent start
```

**Graceful shutdown.** `agent start` and `cluster start` handle `SIGINT` (Ctrl-C) and `SIGTERM` (`docker stop`, `systemctl stop`, Kubernetes pod termination): the node drains its tasks and shuts down cleanly instead of being killed mid-operation. Inline secrets (the `MQDB_*` variables above, without the `_FILE` suffix) are written to a process-scoped `${TMPDIR}/mqdb-env-secrets-{pid}/` directory with `0600` permissions and removed on shutdown. A `SIGKILL` (e.g. exceeding the orchestrator's termination grace period) cannot be intercepted, so leave enough grace time for a clean stop; any temp secret files left by a hard kill are reaped by the OS temp cleaner.

### Authentication in CLI Commands

When the broker requires authentication, every CLI command needs credentials. Pass them with `--user` and `--pass`, or set `MQDB_USER` and `MQDB_PASS` to avoid repeating them:

```bash
export MQDB_USER=admin
export MQDB_PASS=admin
```

The `mqdb dev start-cluster` command creates a password file with `admin` / `admin` automatically, so setting these two variables is enough for all development work. The command examples below omit credentials for readability.

### Commands

```bash
# Start agent with authentication
mqdb agent start --bind 0.0.0.0:1884 --db ./data/mydb --passwd passwd.txt --acl acl.txt

# CRUD operations
mqdb create users -d '{"name": "Alice", "email": "alice@example.com"}'
mqdb create users -d '{"id": "my-uuid", "name": "Bob", "email": "bob@example.com"}'
mqdb read users 1
mqdb read users 1 --projection name,email
mqdb update users 1 -d '{"name": "Alice Smith"}'
mqdb delete users 1
mqdb list users --filter "status=active" --sort "-created_at" --limit 10
mqdb list users --projection name,email

# Watch for changes
mqdb watch users

# Point-to-point subscriptions
mqdb subscribe "orders/#" --group workers --mode load-balanced
mqdb subscribe "orders/#" --group processors --mode ordered
mqdb subscribe "users/#"  # broadcast mode (default)

# Consumer group management
mqdb consumer-group list
mqdb consumer-group show workers

# Schema management
mqdb schema set users --file schema.json
mqdb schema get users

# Constraints
mqdb constraint add users --type unique --fields email
mqdb constraint add posts --type foreign_key --field author_id --target users --on-delete cascade
mqdb constraint list users

# Backup
mqdb backup create --name daily_backup
mqdb backup list
# Restore runs offline: stop the agent first
mqdb restore --db /path/to/db --name daily_backup

# Password management
mqdb passwd admin -b admin123 -f passwd.txt
mqdb passwd admin --delete -f passwd.txt

# SCRAM credential management
mqdb scram admin -b admin123 -f scram.txt
mqdb scram admin -b admin123 -f scram.txt -i 20000

# ACL management
mqdb acl add admin '$DB/#' readwrite -f acl.txt
mqdb acl remove admin -f acl.txt
mqdb acl role-add editor '$DB/users/#' readwrite -f acl.txt
mqdb acl role-remove editor -f acl.txt
mqdb acl assign alice editor -f acl.txt
mqdb acl unassign alice editor -f acl.txt
mqdb acl check alice '$DB/users/create' pub -f acl.txt
mqdb acl list -f acl.txt
mqdb acl user-roles alice -f acl.txt
```

### Filter Syntax

| Operator | Meaning |
|----------|---------|
| `field=value` | Equals |
| `field!=value` | Not equals |
| `field>value` / `field>=value` | Greater than (or equal) |
| `field<value` / `field<=value` | Less than (or equal) |
| `field~pattern` | Like (glob pattern) |
| `field?` | Is null |
| `field!?` | Is not null |

### Output Formats

```bash
mqdb list users --format json    # JSON output (default)
mqdb list users --format table   # Table format
mqdb list users --format csv     # CSV format
```

### Field Projection (Partial Responses)

Return only selected fields from `read` and `list` operations. The `id` field is always included.

```bash
mqdb read users abc123 --projection name,email
mqdb list users --projection name,email
mqdb list users --filter "city=NYC" --projection name
```

When a schema is defined, projection fields are validated against it. Without a schema, unknown fields are silently omitted.

Via MQTT, include `"projection"` in the request payload:

```json
{"projection": ["name", "email"]}
```

## Testing

```bash
# Run all tests (default features: cluster + http-api)
cargo test

# Run agent-only tests (no cluster tests)
cargo test --no-default-features --features http-api

cargo test --test integration_test
```

## Examples

### Basic Usage

| Example | Demonstrates |
|---------|-------------|
| `basic_usage.rs` | Complete CRUD operations and subscriptions |
| `benchmark.rs` | Performance testing |

### Constraint Examples

| Example | Demonstrates |
|---------|-------------|
| `constraints_01_schemas.rs` | Type validation and default values |
| `constraints_02_unique.rs` | Single and composite unique constraints |
| `constraints_03_not_null.rs` | Required field enforcement |
| `constraints_04_fk_cascade.rs` | Cascade deletion (multilevel) |
| `constraints_05_fk_restrict.rs` | Prevent deletion with references |
| `constraints_06_fk_set_null.rs` | Optional relationships |
| `constraints_07_combined.rs` | All constraints working together |

### Real-World Application

The `parking_lot.rs` example implements a complete parking lot management system with 5+ entities, comprehensive constraints (CASCADE/RESTRICT/SET_NULL foreign keys), reactive events via MQTT bridge, bidirectional DB-MQTT integration, full entry/exit flows with IoT simulation, real-time status updates, and TTL-based reservation expiration.

```bash
cargo run --example basic_usage
cargo run --example benchmark --release
cargo run --example constraints_01_schemas
cargo run --example constraints_07_combined
cargo run --example parking_lot
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines. All contributions require signing our [Contributor License Agreement](CLA.md).

## License

MQDB ships under a split license model:

- **Apache-2.0** for the permissive crates — `mqdb-core`, `mqdb-agent`, `mqdb-wasm`. Downstream projects can embed these as libraries without copyleft obligations. See [LICENSE-APACHE](LICENSE-APACHE).
- **AGPL-3.0-only** for the copyleft crates — `mqdb-vault` (Pro/Enterprise vault encryption), `mqdb-cluster` (distributed clustering), and the `mqdb-cli` binary. Building or linking with these creates a combined work governed by AGPL-3.0. See [LICENSE-AGPL](LICENSE-AGPL).

See [NOTICE](NOTICE) for a full per-crate breakdown.

For commercial licensing inquiries (including relicensing of AGPL crates), contact contact@laboverwire.ca.

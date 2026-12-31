# Frontend Integration: Ownership Enforcement

## What Changed (vs the Original Hypothesis)

The original discussion proposed **user-scoped topic namespacing** (`$DB/u/{userId}/...`) with ACL enforcement at the topic level. That approach was abandoned. Instead, MQDB now implements **server-side ownership enforcement** at the database layer. This is transparent to the frontend — the topic structure does not change.

### What the Frontend Does NOT Need to Do

- No topic restructuring (no `$DB/u/{userId}/...` prefix)
- No ACL file management per user
- No user provisioning hooks
- No changes to event subscription topics, unless the server enables `--scoped-events` (see [Event Subscriptions](#event-subscriptions))

### What the Frontend Needs to Do

1. **Leave `userId` out of creates, or set it to the signed-in user** (the server fills it in)
2. **Authenticate with real credentials** (not anonymous mode)
3. That's it. The server handles everything else.

---

## How It Works

When a user authenticates via MQTT CONNECT (password, SCRAM, JWT, or OAuth), the broker injects their identity as `x-mqtt-sender` (the authenticated user id; see [Authenticate with Real Credentials](#2-authenticate-with-real-credentials)) and `x-mqtt-client-id` (MQTT client ID) user properties on every PUBLISH they send. These are anti-spoof: the broker strips any client-supplied values before injecting the real ones. The database layer reads `x-mqtt-sender` for ownership enforcement and `x-mqtt-client-id` for echo suppression in change events (see `../architecture.md` Section 16 for the full property flow). The ownership layer uses `x-mqtt-sender` to:

- **List operations**: Automatically injects a mandatory filter `userId = {authenticated_user}`. Alice only sees her own diagrams. Bob only sees his. A child entity mapped with `--ownership-derive` (agent mode only) has no such field: its list returns the children a read would answer for that sender, so those of a parent the sender owns or holds a `view` or `edit` grant on. A child with no parent reference, or whose parent is missing, is left out, because a read of it fails. The check runs before limit, offset and projection.
- **Read/Update/Delete operations**: Reads the existing record and allows the request when `data.userId == sender`. Otherwise read is allowed with a `view` or `edit` share grant, update only with an `edit` grant, and delete never (agent: `transport_execute.rs` calls `crud.rs` `check_access` for read and update and the owner-only `check_ownership` for delete; cluster: `check_local_share_access` in `node_controller/sharing.rs` for reads and updates that arrive at the partition's primary, `check_forwarded_ownership` in `node_controller/db_ops.rs` for requests forwarded to it, and `check_cluster_ownership` in `db_handler/json_ops.rs` for deletes). A user without the required access gets 403. A record that does not exist returns 404 in both modes; in cluster mode that holds whenever the request is graded on the node holding the partition's primary role (a delete received on a replica is still graded against that replica's copy), and an update or delete, whether forwarded or not and whoever sends it, that reaches a node still waiting for that role gets a retryable 503. A delete of a missing record answers 404 before any FK side effect runs, for admins too. A non-empty update or delete payload that is not valid JSON, or that carries a malformed `_expected_version`, is refused with 400 before both of those checks. Read is **not** unrestricted.
- **Owner field on update**: An update that would change `userId` gets 403 (`the ownership field 'userId' cannot be changed`) and nothing is applied, even when it also changes other fields: `_version` stays and no change event is sent. This covers the owner and a user with an `edit` share. A value equal to the stored one is allowed, so a client can send a whole record back; values are compared as JSON, so `7` and `"7"` differ. Setting the field on a record that has none counts as a change, and so does setting `null` on a record that holds another value; `null` on a record already holding `null` is equal and allowed. Whoever lacks access gets the same 403 or 404 as for any other update, whatever value they send. The comparison runs on the partition's primary against the record being updated. An admin can change the field, and when `sender` is absent the check does not run. Agent mode differs for a user with an unlocked vault: the owner gets the same refusal, an admin gets it too and so cannot change the field until their vault is locked, and anyone else, an `edit` grantee included, gets 400 `forbidden` whatever value they send, while a non-admin's update of a missing record gets 400 instead of 404. Those two 400s are how the vault path answers any update from a non-owner, not only one that touches this field. There is no transfer topic yet ([ownership-transfer.md](ownership-transfer.md)).
- **Reference fields on update**: A cascading share follows the entity's self-references, so an `edit` grantee's update that would change one gets 403 (`the reference field 'parent_id' cannot be changed by a grantee`) and nothing is applied, even when it also changes other fields: `_version` stays and no change event is sent. The fields are the ones the cascade reads: in agent mode the relationships registered with `Database::add_relationship` and the foreign keys whose target is the same entity, in cluster mode those foreign keys. A value equal to the stored one is allowed, compared as JSON, and setting the field on a record that has none counts as a change. The sender counts as a grantee when the stored owner field is not the sender. Agent mode checks it in the same compare-and-set read that applies the update (`try_update_once` in `database/crud.rs`); cluster mode checks it on the partition's primary, for a forwarded update too (`refuse_grantee_reference_change` in `node_controller/sharing.rs`). The owner and admins can change these fields, and when `sender` is absent the check does not run.
- **Parent reference on update** (agent mode only): for a child entity mapped with `--ownership-derive`, such as `nodes=diagramId>diagrams`, an update that would change `diagramId` gets 403 (`the derived parent field 'diagramId' cannot be changed`) and nothing is applied, even when it also changes other fields: `_version` stays and no change event is sent. It covers everyone who may update the child: the parent's owner and its `edit` grantees, or every user when the parent entity has no owner field. A value equal to the stored one is allowed, compared as JSON as for the owner field. Whoever lacks `edit` on the current parent gets the same 403 or 404 as for any other update, and a child whose stored parent reference is null or missing, as an `on_delete: set_null` foreign key leaves it, answers 400 (`child ... is missing parent reference ...`) to any non-admin update. An admin can move a child to another parent, and when `sender` is absent the check does not run. Child entities are not vault-encrypted, so an unlocked vault changes nothing here.
- **Missing/null owner**: A record whose owner field is absent or null is **protected** — `None == Some(sender)` is false, so a non-admin without a share grant gets 403 (an admin can share such a record, and the grantee then has the granted access; delete stays admin-only). The not-owned treatment holds uniformly: the direct Read/Update/Delete path and the FK cascade path both treat a null/missing owner as not-owned (cascade set-nulls it instead of deleting). See [distributed-design.md → Owner-Aware Cascade](../distributed-design.md).
- **Create operations**: A non-admin's create gets `userId = sender` when the payload leaves `userId` out. A create that carries any other value, `null` and other JSON types included, gets 403 (`the ownership field 'userId' must match the sender`) and nothing is stored; a value equal to the sender is accepted. A payload that is not a JSON object (an array, string, number, boolean, `null` or an empty payload) gets 400 (`validation error: create payload must be a JSON object`) and nothing is stored; in cluster mode an empty payload gets the existing 400 `invalid JSON payload` instead. Agent mode checks it in `transport_execute.rs`, also on the plaintext copy an unlocked vault keeps for constraints and indexes; cluster mode checks it on the node that receives the create (`handle_json_create` in `db_handler/json_ops.rs`) and again on the primary for a forwarded one (`handle_json_create_local` in `node_controller/db_ops.rs`). An admin can create with any owner or none. A child entity mapped with `--ownership-derive` (agent mode only) needs `edit` access to its parent to be created.
- **Admin users**: Bypass all ownership checks. Admins see all records and can read/update/delete anything.
- **Internal operations**: When `sender` is absent (replication, outbox, internal handlers), all checks are bypassed.

### MQTT Topic Structure (Unchanged)

```
$DB/diagrams/create              → Create a diagram
$DB/diagrams/list                → List diagrams (filtered by ownership)
$DB/diagrams/{id}                → Read a diagram
$DB/diagrams/{id}/update         → Update a diagram (ownership checked)
$DB/diagrams/{id}/delete         → Delete a diagram (ownership checked)
$DB/diagrams/events/#            → Subscribe to diagram changes (unchanged unless --scoped-events is on)
```

By default all other entities (nodes, edges, topics, schemas, variables, groups) work exactly as before, with no ownership enforcement. Only entities configured with `--ownership` get ownership checks, plus child entities mapped to a parent with `--ownership-derive` (agent mode only; see [diagram-sharing.md](diagram-sharing.md#child-entity-enforcement)).

---

## Frontend Changes Required

### 1. Add `userId` to Diagram Creation

When creating a diagram, include the authenticated user's ID in the data payload:

```typescript
// Before (no ownership)
const payload = { title: "My Diagram" };

// After (with ownership)
const payload = { title: "My Diagram", userId: authenticatedUserId };
```

The `userId` field must match the sender identity: the CONNECT username for password auth, the SCRAM username (the `n=` attribute of the SCRAM exchange) for SCRAM, the JWT `sub` claim for `--jwt-algorithm` auth (including OAuth, where `sub` is the user's canonical id from `_identities`, not their email), or `<issuer prefix>:<sub>` for `--federated-jwt-config` auth (the prefix defaults to the issuer's host).

### 2. Authenticate with Real Credentials

Anonymous mode does not support ownership enforcement because there is no sender identity. The frontend must authenticate with one of:

- **Password auth**: MQTT CONNECT with `username` and `password`
- **SCRAM-SHA-256**: MQTT CONNECT with SCRAM exchange
- **JWT**: MQTT v5 enhanced authentication with method `JWT` and the token as the authentication data (a token sent as the CONNECT password is rejected)
- **OAuth**: Via the HTTP/OAuth flow that issues JWT tokens

The sender identity for ownership checks is the CONNECT username for password auth, the SCRAM username for SCRAM, the token's `sub` claim for `--jwt-algorithm` auth (including OAuth tickets), and `<issuer prefix>:<sub>` for `--federated-jwt-config` auth (the prefix defaults to the issuer's host).

### 3. Handle 403 Forbidden Responses

When a user without access reads, updates or deletes a record, the server returns (the message is `permission denied` in cluster mode):

```json
{
  "status": "error",
  "code": 403,
  "message": "forbidden"
}
```

The frontend should handle this gracefully — e.g., show a "you don't have permission" message. This should be rare if the UI only shows the user's own diagrams (which it will, since list is filtered).

### 4. No Changes to Child Entities

Child entities (nodes, edges, topics, schemas, variables, groups) do NOT need a `userId` field. By default their isolation rests only on diagram ids being hard to find, not on any server check:

1. User lists diagrams → only sees their own (ownership filter); diagrams shared with them come from `$DB/diagrams/shared`
2. User fetches nodes for a diagram → fetches by `diagramId` (one they own or were granted)
3. Other users can't discover diagram IDs (UUIDs, not enumerable)

This means no changes to node/edge/topic creation or event subscriptions. Child records themselves are not access-controlled: any authenticated user who knows a child's id can read, edit or delete it, unless the server maps the child entity with `--ownership-derive`, which grades child reads, lists and writes against the parent diagram. Child events stay on the shared topic unless the child is mapped with `--ownership-derive` and `--scoped-events` is also on; then they go only to the diagram's owner and grantees. Both flags are agent mode only.

---

## Server Configuration

The server is started with:

```bash
# Agent mode
mqdb agent start --db /path/to/db --bind 0.0.0.0:1883 \
    --passwd passwd.txt --admin-users admin \
    --ownership diagrams=userId

# Cluster mode
mqdb cluster start --node-id 1 --bind 0.0.0.0:1883 --db /path/to/db \
    --passwd passwd.txt --admin-users admin \
    --ownership diagrams=userId \
    --quic-cert server.pem --quic-key server.key
```

Key flags:
- `--ownership diagrams=userId` — enforces ownership on the `diagrams` entity using the `userId` field
- `--admin-users admin` — the `admin` user bypasses all ownership checks
- `--passwd passwd.txt` — password file for authentication (or use `--scram-file`, `--jwt-*`, OAuth)

Multiple entities can be configured: `--ownership "diagrams=userId,projects=ownerId"`

---

## Authentication Setup

### Creating Users

```bash
# Create password entries for users
mqdb passwd alice@gmail.com -b alice_password -f passwd.txt
mqdb passwd bob@gmail.com -b bob_password -f passwd.txt
mqdb passwd admin -b admin_password -f passwd.txt
```

### OAuth Flow (Production)

For Google OAuth:
1. Server starts with `--http-bind 0.0.0.0:8080 --oauth-client-secret <file> --jwt-algorithm hs256 --jwt-key <file of at least 32 bytes> --jwt-audience <Google client id>` (plus `--oauth-redirect-uri` if the callback is not `http://localhost:{port}/oauth/callback`). `--jwt-key` signs the tickets and is required; `--jwt-audience` supplies the Google client id.
2. Frontend sends the browser to `GET /oauth/authorize?provider=google`
3. `GET /oauth/callback` sets a session cookie, then `POST /auth/ticket` returns a short-lived JWT
4. Frontend connects with MQTT v5 enhanced authentication, method `JWT`, with that JWT as the authentication data
5. The `sub` claim (the canonical id, not the email) becomes the sender identity

---

## Admin Access

Admin users (specified via `--admin-users`) bypass all ownership restrictions:

| Operation | Regular User | Admin User |
|-----------|-------------|------------|
| List diagrams | Only own diagrams (diagrams shared with them come from `$DB/diagrams/shared`) | All diagrams |
| Read diagram | Own diagrams, or ones shared with them at `view` or `edit` (403 otherwise) | Any diagram |
| Create diagram | Owned by the sender (403 if `userId` names anyone else) | Any owner or none |
| Update diagram | Own diagrams, or ones shared with them at `edit` (403 otherwise) | Any diagram |
| Delete diagram | Only own diagrams (403 otherwise), even with an `edit` grant | Any diagram |

---

## Event Subscriptions

Recipient-scoped events shipped. For ownership-enabled entities, change events are routed to per-recipient topics `$DB/u/{user}/events/{entity}/{id}` (see `database/sharing.rs` `event_recipients` and `agent/tasks.rs`), enabled via the `--scoped-events` flag (`MQDB_SCOPED_EVENTS`, agent mode only; cluster: #211). Each subscriber subscribes to its own `$DB/u/{user}/events/#` namespace, and the built-in topic protection (`topic_protection.rs`) refuses a non-admin's subscription to another user's namespace. With `--scoped-events` on, the legacy shared `$DB/{entity}/events/#` topic remains only for entities with neither an owner field nor an `--ownership-derive` mapping; `diagrams` events no longer go there.

---

## Testing

### Quick Verification

```bash
# Start server with ownership
mqdb agent start --db /tmp/test-ownership --bind 127.0.0.1:1883 \
    --passwd passwd.txt --admin-users admin \
    --ownership diagrams=userId

# Create as alice
mqdb create diagrams -d '{"userId":"alice@gmail.com","title":"Alice Diagram"}' \
    --broker 127.0.0.1:1883 --user alice@gmail.com --pass alice_password

# List as alice (should see 1)
mqdb list diagrams --broker 127.0.0.1:1883 --user alice@gmail.com --pass alice_password

# List as bob (should see 0)
mqdb list diagrams --broker 127.0.0.1:1883 --user bob@gmail.com --pass bob_password

# List as admin (should see 1)
mqdb list diagrams --broker 127.0.0.1:1883 --user admin --pass admin_password
```

### Automated E2E Test

```bash
# Runs 9 automated tests covering create, list, update, delete, admin bypass
mqdb dev test --ownership --nodes 3 --license /path/to/license.key
```

---

## Summary

| Concern | Resolution |
|---------|-----------|
| Topic restructuring | Not needed — server-side enforcement |
| ACL per user | Not needed for ownership — only if you want topic-level isolation |
| `userId` field | Set by the server from the sender on create; a client may send its own id or leave it out |
| Authentication | Required — anonymous mode incompatible |
| Child entity isolation | No `userId` needed; enforced against the parent only with `--ownership-derive` (agent mode only) |
| Admin access | `--admin-users` flag, bypasses all ownership |
| Event filtering | Recipient-scoped events available via `--scoped-events` (`$DB/u/{user}/events/#`, agent mode only) |
| Sharing | Implemented in agent mode; partial in cluster mode — see [diagram-sharing.md](diagram-sharing.md) |

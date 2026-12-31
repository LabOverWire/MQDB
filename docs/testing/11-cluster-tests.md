# Cluster Resilience, MQTT Protocol, Constraints, DB Features & Scatter-Gather

[Back to index](README.md)

Manual tests for cluster resilience, MQTT protocol behavior, cluster constraints, DB features, and scatter-gather queries. Assumes a running cluster per 10-cluster.

> **License:** All cluster tests require an Enterprise license. Pass `--license /path/to/license.key`
> to every `mqdb dev start-cluster` and `mqdb cluster start` command. Examples below omit `--license`
> for brevity — add it to every cluster start invocation.

## 12. Cluster DB Debug Commands

The `mqdb db` command provides low-level access to cluster-mode database operations using the binary BeBytes protocol.

### Create Entity

```bash
mqdb db create -p <partition> -e <entity> -d '<json-data>'
```

**Example:**
```bash
mqdb db create -p 0 -e users -d '{"name": "Alice", "email": "alice@example.com"}'
```

**Expected output:**
```
Created: users a1b2c3d4e5f6-0001 {"name": "Alice", "email": "alice@example.com"}
```

The ID is auto-generated based on the partition.

### Read Entity

```bash
mqdb db read -p <partition> -e <entity> -i <id>
```

**Example:**
```bash
mqdb db read -p 0 -e users -i a1b2c3d4e5f6-0001
```

**Expected output:**
```
users a1b2c3d4e5f6-0001 {"name": "Alice", "email": "alice@example.com"}
```

### Update Entity

```bash
mqdb db update -p <partition> -e <entity> -i <id> -d '<json-data>'
```

**Example:**
```bash
mqdb db update -p 0 -e users -i a1b2c3d4e5f6-0001 -d '{"name": "Alice Updated", "email": "alice@example.com"}'
```

**Expected output:**
```
Updated: users a1b2c3d4e5f6-0001 {"name": "Alice Updated", "email": "alice@example.com"}
```

### Delete Entity

```bash
mqdb db delete -p <partition> -e <entity> -i <id>
```

**Example:**
```bash
mqdb db delete -p 0 -e users -i a1b2c3d4e5f6-0001
```

**Expected output:**
```
Deleted: users/a1b2c3d4e5f6-0001
```

### Error Cases

**Not found:**
```bash
mqdb db read -p 0 -e users -i nonexistent
```
**Output:** `Not found`

**Already exists (create duplicate):**
```bash
mqdb db create -p 0 -e users -d '{"name": "Test"}'
# Note the ID from output, then try to create same partition again
# IDs are unique per create, so duplicates are rare
```

**Invalid partition:**
```bash
mqdb db read -p 99 -e users -i test-id
```
**Output:** `Error: InvalidPartition`

### Full CRUD Workflow Test

```bash
# Start a single-node cluster (auto-generates admin/admin credentials)
mqdb dev start-cluster --nodes 1 --clean
sleep 5

# Create
mqdb db create -p 0 -e products -d '{"name": "Widget", "price": 99}' --user admin --pass admin
# Note the ID from output (e.g., abc123-0001)

# Read
mqdb db read -p 0 -e products -i abc123-0001 --user admin --pass admin

# Update
mqdb db update -p 0 -e products -i abc123-0001 -d '{"name": "Widget Pro", "price": 149}' --user admin --pass admin

# Verify update
mqdb db read -p 0 -e products -i abc123-0001 --user admin --pass admin

# Delete
mqdb db delete -p 0 -e products -i abc123-0001 --user admin --pass admin

# Verify deletion
mqdb db read -p 0 -e products -i abc123-0001 --user admin --pass admin
# Should output: Not found

# Cleanup
mqdb dev kill
```

### Testing Across Partitions

Create entities on different partitions:

```bash
mqdb db create -p 0 -e users -d '{"name": "User P0"}'
mqdb db create -p 1 -e users -d '{"name": "User P1"}'
mqdb db create -p 31 -e users -d '{"name": "User P31"}'
mqdb db create -p 63 -e users -d '{"name": "User P63"}'
```

Each partition can be independently queried.

---

## 17. Cluster Resilience Testing

These tests verify data survives failures and replication works correctly.

### Test 1: Data Persistence on Restart

Verify data survives a full cluster restart.

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create test data
mqdb create users --data '{"name": "Persist Test", "value": 123}' \
  --broker 127.0.0.1:1883 --user admin --pass admin
# Note the returned ID

# 3. Verify data exists
mqdb read users <id> --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Stop all nodes
mqdb dev kill --all

# 5. Restart cluster (without --clean)
mqdb dev start-cluster --nodes 3

# 6. Verify data survived
mqdb read users <id> --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** Data should be readable after restart.

### Test 2: Replication Verification

Verify data exists on replica nodes.

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create data via Node 1
mqdb create test_repl --data '{"key": "replication_test"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin
# Note the returned ID

# 3. Read from Node 1
mqdb read test_repl <id> --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Read from Node 2
mqdb read test_repl <id> --broker 127.0.0.1:1884 --user admin --pass admin

# 5. Read from Node 3
mqdb read test_repl <id> --broker 127.0.0.1:1885 --user admin --pass admin
```

**Expected:** All nodes should return the data (replicated across cluster).

### Test 3: Primary Failure with Replica Takeover

Verify replica becomes primary when original primary dies.

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create multiple entities across partitions
for i in {1..10}; do
  mqdb create failover_test --data "{\"index\": $i}" \
    --broker 127.0.0.1:1883 --user admin --pass admin
done

# 3. Note the IDs and verify all readable
mqdb list failover_test --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Kill Node 1
mqdb dev kill --node 1

# 5. Wait for failover (2-3 seconds)
sleep 3

# 6. Verify all data still accessible via Node 2
mqdb list failover_test --broker 127.0.0.1:1884 --user admin --pass admin

# 7. Verify count matches
```

**Expected:** All 10 entities should still be readable from surviving nodes.

### Test 4: Network Partition Simulation

```bash
# 1. Start 3-node cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create data
mqdb create partition_test --data '{"before": "partition"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Simulate partition by stopping Node 3
mqdb dev kill --db-prefix /tmp/mqdb-test --node 3

# 4. Create more data (should succeed with 2 nodes)
mqdb create partition_test --data '{"during": "partition"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 5. Restart Node 3 — list every other node, otherwise the nodes that started
#    before it will not re-dial it and the 2-3 link stays down. dev start-cluster
#    puts the cluster transport at bind port + 50, so pass the same offset.
#    Record the PID so 'mqdb dev kill --db-prefix /tmp/mqdb-test' still stops it
mqdb cluster start --node-id 3 --bind 127.0.0.1:1885 --db /tmp/mqdb-test-3 \
  --peers 1@127.0.0.1:1883,2@127.0.0.1:1884 --cluster-port-offset 50 --bridge-out \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --passwd /tmp/mqdb-test-passwd --admin-users admin \
  --license /path/to/license.key >> /tmp/mqdb-test-3/mqdb.log 2>&1 &
echo $! > /tmp/mqdb-test-3/mqdb.pid

# 6. Wait for rejoin
sleep 5

# 7. Verify Node 3 has all data
mqdb list partition_test --broker 127.0.0.1:1885 --user admin --pass admin
```

**Expected:** Node 3 should catch up and have all data after rejoining.

---

## 18. MQTT Protocol Cluster Testing

These tests verify MQTT protocol features work correctly across cluster nodes.

### Test 1: QoS 1 Cross-Node Delivery

```bash
# Terminal 1: Start cluster
mqdb dev start-cluster --nodes 2 --clean

# Terminal 2: Subscribe on Node 2 with QoS 1
mosquitto_sub -h 127.0.0.1 -p 1884 -t "qos1/test" -q 1 -v

# Terminal 3: Publish to Node 1 with QoS 1
mosquitto_pub -h 127.0.0.1 -p 1883 -t "qos1/test" -m "QoS1 message" -q 1
```

**Expected:** Subscriber on Node 2 receives the message exactly once.

### Test 2: QoS 2 Cross-Node Delivery

```bash
# Terminal 2: Subscribe on Node 2 with QoS 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "qos2/test" -q 2 -v -C 5

# Terminal 3: Publish 5 messages with QoS 2
for i in {1..5}; do
  mosquitto_pub -h 127.0.0.1 -p 1883 -t "qos2/test" -m "Message $i" -q 2
done
```

**Expected:** Exactly 5 messages received, no duplicates.

### Test 3: Retained Messages Across Nodes

```bash
# 1. Publish retained message to Node 1
mosquitto_pub -h 127.0.0.1 -p 1883 -t "retained/test" -m "Retained content" -r

# 2. New subscriber on Node 2 should receive it
mosquitto_sub -h 127.0.0.1 -p 1884 -t "retained/test" -v -C 1
```

**Expected:** New subscriber immediately receives the retained message.

### Test 4: Retained Message Survives Node Failure

```bash
# 1. Publish retained message
mosquitto_pub -h 127.0.0.1 -p 1883 -t "retained/failover" -m "Survives restart" -r

# 2. Kill Node 1
mqdb dev kill --node 1

# 3. Subscribe on Node 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "retained/failover" -v -C 1
```

**Expected:** Retained message still delivered from replica.

### Test 5: Wildcard Subscriptions Cross-Node

```bash
# Terminal 2: Subscribe with wildcard on Node 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "sensors/+/temperature" -v

# Terminal 3: Publish to matching topics from Node 1
mosquitto_pub -h 127.0.0.1 -p 1883 -t "sensors/room1/temperature" -m "22.5"
mosquitto_pub -h 127.0.0.1 -p 1883 -t "sensors/room2/temperature" -m "23.1"
mosquitto_pub -h 127.0.0.1 -p 1883 -t "sensors/room3/temperature" -m "21.8"
```

**Expected:** All 3 messages received by wildcard subscriber.

### Test 6: Multi-Level Wildcard (#)

```bash
# Terminal 2: Subscribe with # wildcard
mosquitto_sub -h 127.0.0.1 -p 1884 -t "events/#" -v

# Terminal 3: Publish to various sub-topics
mosquitto_pub -h 127.0.0.1 -p 1883 -t "events/user/login" -m "user1"
mosquitto_pub -h 127.0.0.1 -p 1883 -t "events/user/logout" -m "user2"
mosquitto_pub -h 127.0.0.1 -p 1883 -t "events/system/startup" -m "node1"
```

**Expected:** All 3 messages received.

### Test 7: Last Will Testament (LWT) Cross-Node

```bash
# Terminal 2: Subscribe to LWT topic on Node 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "clients/status" -v

# Terminal 3: Connect client with LWT to Node 1
mosquitto_sub -h 127.0.0.1 -p 1883 -t "dummy" \
  --will-topic "clients/status" \
  --will-payload "client123 disconnected" \
  --will-qos 1 \
  -i client123

# Terminal 4: Kill the client ungracefully
pkill -9 -f "mosquitto_sub.*client123"
```

**Expected:** Terminal 2 receives "client123 disconnected" after ungraceful disconnect.

### Test 8: Session Persistence Across Failover

```bash
# 1. Connect with persistent session and subscribe on Node 1
mosquitto_sub -h 127.0.0.1 -p 1883 -t "session/test" -q 1 \
  -i persistent-client --disable-clean-session &
SUB_PID=$!

# 2. Disconnect client
kill $SUB_PID

# 3. Publish while client is disconnected
mosquitto_pub -h 127.0.0.1 -p 1883 -t "session/test" -m "Queued message" -q 1

# 4. Kill Node 1
mqdb dev kill --node 1

# 5. Reconnect same client to Node 2
mosquitto_sub -h 127.0.0.1 -p 1884 -t "session/test" -q 1 \
  -i persistent-client --disable-clean-session -C 1
```

**Expected:** Client receives the queued message after reconnecting to different node.

### Test 9: Message Deduplication Under Load

```bash
# Terminal 2: Subscribe and count messages
mosquitto_sub -h 127.0.0.1 -p 1884 -t "dedup/test" -C 100 | wc -l

# Terminal 3: Rapidly publish 100 messages
for i in {1..100}; do
  mosquitto_pub -h 127.0.0.1 -p 1883 -t "dedup/test" -m "msg$i" &
done
wait
```

**Expected:** Exactly 100 messages received (no duplicates).

---

## 19. Constraints in Cluster Mode

Verify database constraints work across cluster nodes.

### Unique Constraint Across Nodes

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 2 --clean

# 2. Add unique constraint
mqdb constraint add cluster_users --unique email --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create entity on Node 1
mqdb create cluster_users --data '{"name": "Alice", "email": "alice@test.com"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Try duplicate on Node 2 (should fail)
mqdb create cluster_users --data '{"name": "Bob", "email": "alice@test.com"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** Second create fails with unique constraint violation.

### Replayed Create on a Unique Entity

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Add unique constraint
mqdb constraint add hold --unique seat --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create, then replay the same create on every node
mqdb create hold --data '{"id": "h1", "seat": "S1"}' --broker 127.0.0.1:1883 --user admin --pass admin
for port in 1883 1884 1885; do
  mqdb create hold --data '{"id": "h1", "seat": "S1"}' --broker 127.0.0.1:$port --user admin --pass admin
done

# 4. Create a new id with the taken value
mqdb create hold --data '{"id": "h2", "seat": "S1"}' --broker 127.0.0.1:1885 --user admin --pass admin

# 5. Read h1, delete it, then reuse its value
mqdb read hold h1 --broker 127.0.0.1:1883 --user admin --pass admin
mqdb delete hold h1 --broker 127.0.0.1:1883 --user admin --pass admin
mqdb create hold --data '{"id": "h3", "seat": "S1"}' --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** The first create succeeds. The replay is refused with 409 `entity already exists` on every node, as in agent mode, and `h1` is unchanged. The new id `h2` is refused with 409 `unique constraint violation on field 'seat'`. After deleting `h1`, the create of `h3` with seat `S1` succeeds.

### Unique Constraint on Update Across Nodes (Conflict)

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 2 --clean

# 2. Add unique constraint
mqdb constraint add cluster_users --unique email --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create two entities on different nodes
mqdb create cluster_users --data '{"name": "Alice", "email": "alice@test.com"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin
# Note Alice's ID

mqdb create cluster_users --data '{"name": "Bob", "email": "bob@test.com"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
# Note Bob's ID

# 4. Update Bob's email to conflict with Alice (should fail)
mqdb update cluster_users <bob-id> --data '{"email": "alice@test.com"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** Update fails with 409 unique constraint violation.

### Unique Constraint on Update Across Nodes (Value Recycling)

```bash
# 1. Using same cluster and entities from above

# 2. Update Alice's email to a new value
mqdb update cluster_users <alice-id> --data '{"email": "alice-new@test.com"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Now update Bob's email to Alice's OLD value (should succeed)
mqdb update cluster_users <bob-id> --data '{"email": "alice@test.com"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** Update succeeds — the old unique value was released when Alice changed her email.

### Unique Constraint Over Existing Records

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create records on different nodes, two of them sharing a value
mqdb create gadgets --data '{"id": "g1", "code": "dup"}' --broker 127.0.0.1:1883 --user admin --pass admin
mqdb create gadgets --data '{"id": "g2", "code": "dup"}' --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create gadgets --data '{"id": "g3", "code": "one"}' --broker 127.0.0.1:1885 --user admin --pass admin

# 3. Add the constraint (should fail)
mqdb constraint add gadgets --unique code --broker 127.0.0.1:1885 --user admin --pass admin

# 4. Remove the duplicate, add again (should succeed)
mqdb delete gadgets g2 --broker 127.0.0.1:1884 --user admin --pass admin
mqdb constraint add gadgets --unique code --broker 127.0.0.1:1885 --user admin --pass admin

# 5. Reuse a stored value from every node, right after the add (each should fail)
mqdb create gadgets --data '{"code": "dup"}' --broker 127.0.0.1:1883 --user admin --pass admin
mqdb create gadgets --data '{"code": "one"}' --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create gadgets --data '{"code": "dup"}' --broker 127.0.0.1:1885 --user admin --pass admin
```

**Expected:** Step 3 fails with 400
`unique constraint violation: gadgets.code value 'dup' already exists`, as in agent mode, and
`mqdb constraint list gadgets` shows no constraint. Step 4 succeeds. The creates in step 5 fail with
409: the nodes claim the stored values as soon as they receive the constraint, not at the next
10-second reconcile. A create sent within a fraction of a second of the add's answer can still get
through, because the add answers before the claims land. If a node does not answer the add's check
within 10 seconds, or no node answers as primary of some partition (down or moving), the add fails
with 500; if a node holds 10,000 or more records of the entity it fails with 413.

Also check that copies left behind by a rebalance do not count: create 60 records `s0`..`s59` with
`v` = `v0`..`v59`, kill a node, wait for failover, restart it and wait for the rebalance, delete all 60
(reads return 404), create `t10` with `v` = `v10`, then add a unique constraint on `v` from each node.
**Expected:** every add succeeds.

### Foreign Key Across Nodes

```bash
# 1. Create parent entity on Node 1
mqdb create authors --data '{"name": "Jane"}' --broker 127.0.0.1:1883 --user admin --pass admin
# Note the ID

# 2. Add FK constraint (restrict)
mqdb constraint add books --fk "author_id:authors:id:restrict" \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create child with valid FK on Node 2
mqdb create books --data '{"title": "Book 1", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin

# 4. Try invalid FK on Node 2 (should fail)
mqdb create books --data '{"title": "Book 2", "author_id": "nonexistent"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** Valid FK succeeds, invalid FK fails with constraint violation.

### Cascade Delete Across Nodes

```bash
# 1. Create parent on Node 1
mqdb create authors --data '{"name": "Alice"}' --broker 127.0.0.1:1883 --user admin --pass admin
# Note the ID

# 2. Add cascade FK
mqdb constraint add posts --fk "author_id:authors:id:cascade" \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create children on different nodes
mqdb create posts --data '{"title": "Post 1", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create posts --data '{"title": "Post 2", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1885 --user admin --pass admin
mqdb create posts --data '{"title": "Post 3", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Delete parent
mqdb delete authors <author-id> --broker 127.0.0.1:1883 --user admin --pass admin

# 5. Verify all posts deleted
mqdb list posts --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** All posts are cascade deleted across all nodes.

### Set Null Across Nodes

```bash
# 1. Create parent on Node 1
mqdb create authors --data '{"name": "Bob"}' --broker 127.0.0.1:1883 --user admin --pass admin
# Note the ID

# 2. Add set_null FK
mqdb constraint add posts --fk "author_id:authors:id:set_null" \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Create children
mqdb create posts --data '{"title": "Post 1", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create posts --data '{"title": "Post 2", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1885 --user admin --pass admin

# 4. Delete parent
mqdb delete authors <author-id> --broker 127.0.0.1:1883 --user admin --pass admin

# 5. Verify posts still exist with null FK
mqdb list posts --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** Posts still exist with `author_id: null` and `_version: 2`.

### Owner-Aware Cascade Across Nodes

Exercises the remote-node ownership filter. Requires the cluster started with
`--ownership "posts=userId"` and non-admin users (`alice`, `bob`) in the passwd file. Each
node classifies the referencing records it is primary for against the deleter's identity, so
cross-owned and ownerless posts on any node are set-null'd rather than deleted.

```bash
# authors is NOT ownership-configured; posts=userId. Cascade FK posts.author_id -> authors.id
mqdb constraint add posts --fk "author_id:authors:id:cascade" \
  --broker 127.0.0.1:1883 --user admin --pass admin
mqdb create authors --data '{"name": "Shared"}' --broker 127.0.0.1:1883 --user admin --pass admin
# Note the ID → <author-id>

# alice's own post (owned), on a remote node
mqdb create posts --data '{"title": "Alice Post", "userId": "alice", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1884 --user alice --pass alice
# bob's post (cross-owned), on another node
mqdb create posts --data '{"title": "Bob Post", "userId": "bob", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1885 --user bob --pass bob
# ownerless post (no userId field), on node 1
mqdb create posts --data '{"title": "Orphan Post", "author_id": "<author-id>"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# alice deletes the shared parent (authors is unowned, so the delete itself is allowed)
mqdb delete authors <author-id> --broker 127.0.0.1:1883 --user alice --pass alice

mqdb list posts --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** Alice's own post is deleted. Bob's cross-owned post and the ownerless post survive
on their respective nodes with `author_id: null` — remote nodes filter by ownership instead of
blindly deleting. Re-running with `--user admin` (blind cascade) deletes all three.

### Constraint on a Field Missing from the Schema

```bash
# 1. Set schemas (flat field-map format, as in agent mode)
echo '{"code":{"type":"string"}}' > /tmp/items_schema.json
echo '{"handle":{"type":"string"}}' > /tmp/authors_schema.json
mqdb schema set items --file /tmp/items_schema.json --broker 127.0.0.1:1883 --user admin --pass admin
mqdb schema set authors --file /tmp/authors_schema.json --broker 127.0.0.1:1883 --user admin --pass admin

# 2. Constraints on fields the schemas lack (each should fail)
mqdb constraint add items --unique absent --broker 127.0.0.1:1884 --user admin --pass admin
mqdb constraint add items --fk "absent:authors:id:restrict" --broker 127.0.0.1:1884 --user admin --pass admin
mqdb constraint add items --fk "code:authors:absent:restrict" --broker 127.0.0.1:1884 --user admin --pass admin

# 3. Constraints on present fields, and on an entity without a schema (each should succeed)
mqdb constraint add items --unique code --broker 127.0.0.1:1884 --user admin --pass admin
mqdb constraint add items --fk "code:authors:handle:restrict" --broker 127.0.0.1:1884 --user admin --pass admin
mqdb constraint add widgets --unique anything --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** The three adds in step 2 fail with 400, as in agent mode, e.g.
`schema validation failed: items.absent - index field does not exist in schema` and
`schema validation failed: authors.absent - foreign key field does not exist in schema`.
`id` counts as present. The adds in step 3 succeed.

---

## 20. Cluster Database Features

These tests verify database-specific features work correctly in cluster mode.

### Test 1: UPDATE Merges Fields (Not Replace)

Verify that UPDATE only modifies specified fields, preserving others.

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create entity with multiple fields
mqdb create products --data '{"name": "Widget", "price": 100, "stock": 50, "category": "electronics"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# 3. Update only price field
mqdb update products <id> --data '{"price": 150}' --broker 127.0.0.1:1883 --user admin --pass admin

# 4. Read and verify ALL fields preserved
mqdb read products <id> --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** Response shows `price: 150` AND all other fields (`name`, `stock`, `category`) preserved.

```json
{
  "status": "ok",
  "entity": "products",
  "id": "<id>",
  "data": {
    "name": "Widget",
    "price": 150,
    "stock": 50,
    "category": "electronics"
  }
}
```

### Test 2: UPDATE Adds New Fields

```bash
# 1. Add a new field to existing entity
mqdb update products <id> --data '{"discount": true}' --broker 127.0.0.1:1883 --user admin --pass admin

# 2. Read and verify new field added
mqdb read products <id> --broker 127.0.0.1:1883 --user admin --pass admin
```

**Expected:** Entity now has `discount: true` plus all original fields.

### Test 3: Schema Commands in Cluster Mode

Verify schema set/get works across cluster nodes.

```bash
# 1. Start cluster
mqdb dev start-cluster --nodes 3 --clean

# 2. Create schema file (uses flat field-map format)
echo '{"title": {"type": "string", "required": true}}' > /tmp/articles_schema.json

# 3. Set schema on Node 1
mqdb schema set articles --file /tmp/articles_schema.json --broker 127.0.0.1:1883 \
    --user admin --pass admin

# 4. Get schema from Node 2 (verifies broadcast)
mqdb schema get articles --broker 127.0.0.1:1884 --user admin --pass admin

# 5. Get schema from Node 3 (verifies broadcast)
mqdb schema get articles --broker 127.0.0.1:1885 --user admin --pass admin

# 6. Creates that break the schema are refused on every node
mqdb create articles --data '{"title": 42}' --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create articles --data '{"body": "x"}' --broker 127.0.0.1:1885 --user admin --pass admin

# 7. A payload agent mode refuses is refused and not stored
echo '{"title": "string"}' > /tmp/bad_schema.json
mqdb schema set notes --file /tmp/bad_schema.json --broker 127.0.0.1:1883 --user admin --pass admin
mqdb schema get notes --broker 127.0.0.1:1884 --user admin --pass admin
```

**Expected:** All nodes return the same schema (stored format uses `field_type` not `type`):
```json
{
  "data": {
    "entity": "articles",
    "version": 1,
    "schema": {
      "entity": "articles",
      "fields": {
        "title": {"field_type": "String", "name": "title", "required": true, "default": null}
      },
      "version": 1
    }
  },
  "status": "ok"
}
```

Step 6 answers 400 for both creates, `schema validation failed: articles.title - expected type String, got number` and `schema validation failed: articles.title - required field is missing`, as agent mode does. Step 7 answers 400 `invalid type: string "string", expected struct FieldDefinition`, and the get answers 404 `no schema for entity: notes`. The struct format (`{"entity": ..., "fields": {...}}`) is refused the same way.

### Test 4: Schema Update Broadcasts

```bash
# 1. Update schema with new field
echo '{"title": {"type": "string", "required": true}, "content": {"type": "string"}}' \
  > /tmp/articles_schema2.json

# 2. Update schema on Node 1
mqdb schema set articles --file /tmp/articles_schema2.json --broker 127.0.0.1:1883 \
    --user admin --pass admin

# 3. Verify update on Node 3
mqdb schema get articles --broker 127.0.0.1:1885 --user admin --pass admin
```

**Expected:** Node 3 shows updated schema with version 2.

### Test 5: Cross-Node Update Merge

Verify UPDATE merge works when connecting to different nodes.

```bash
# 1. Create on Node 1
mqdb create items --data '{"a": 1, "b": 2, "c": 3}' --broker 127.0.0.1:1883 --user admin --pass admin
# Note ID

# 2. Update via Node 2
mqdb update items <id> --data '{"b": 20}' --broker 127.0.0.1:1884 --user admin --pass admin

# 3. Read from Node 3
mqdb read items <id> --broker 127.0.0.1:1885 --user admin --pass admin
```

**Expected:** `{"a": 1, "b": 20, "c": 3}` - only `b` changed.

### Test 6: Records Too Large to Replicate

A write is replicated in one cluster frame of at most 10 MiB. A create or update through `$DB/` carries its change event, which holds the record again; when both do not fit, the event is sent with `"data": null`. Run against every node, with a watcher on `$DB/blobs/events/#`:

```bash
python3 -c 'import json
for name, size in (("p6", 6 * 1024 * 1024), ("p10", 10 * 1024 * 1024 - 100)):
    open(f"/tmp/{name}.json", "w").write(json.dumps({"id": name, "pad": "x" * size}))
open("/tmp/u10.json", "w").write(json.dumps({"pad": "y" * (10 * 1024 * 1024 - 100)}))'

for port in 1883 1884 1885; do
    mosquitto_rr -h 127.0.0.1 -p $port -u admin -P admin -t '$DB/blobs/create' -e r -f /tmp/p6.json -W 15 | cut -c1-60
    mosquitto_rr -h 127.0.0.1 -p $port -u admin -P admin -t '$DB/blobs/create' -e r -f /tmp/p10.json -W 15
    mosquitto_rr -h 127.0.0.1 -p $port -u admin -P admin -t '$DB/blobs/p10' -e r -m '{}' -W 10
    mosquitto_rr -h 127.0.0.1 -p $port -u admin -P admin -t '$DB/blobs/p6/delete' -e r -m '{}' -W 10 > /dev/null
done

mosquitto_rr -h 127.0.0.1 -p 1884 -u admin -P admin -t '$DB/blobs/create' -e r -m '{"id":"s1","pad":"z"}' -W 10
mosquitto_rr -h 127.0.0.1 -p 1885 -u admin -P admin -t '$DB/blobs/s1/update' -e r -f /tmp/u10.json -W 15
mosquitto_rr -h 127.0.0.1 -p 1883 -u admin -P admin -t '$DB/blobs/s1' -e r -m '{}' -W 10
```

**Expected:** the 6 MiB create answers `ok` on every node, and the watcher receives its create event with `"data":null`. The create of the record just under 10 MiB answers `{"code":413,"message":"record too large to replicate: the write needs N bytes, over the 10485760 byte cluster frame limit",...}` (N a little over the limit) on the record's primary. On the other nodes it answers either that or `{"code":413,"message":"request too large to forward: ..."}`, depending on whether the forwarded request, which also carries the sender and client id, still fits a frame. The read that follows answers 404 on every node. The update of `s1` to just under 10 MiB gets the same kind of 413, and `s1` still reads `{"_version":1,"id":"s1","pad":"z"}`.

---

## 37. Cluster Scatter-Gather Query Behavior

In cluster mode, list queries scatter to all nodes holding partitions and gather results. These tests verify consistency across nodes.

### Setup

The dev cluster uses credentials `admin`/`admin` (auto-generated by `mqdb dev start-cluster`).

```bash
mqdb dev start-cluster --nodes 3 --clean
sleep 10
```

Create test data (from node 1):

```bash
for i in $(seq 1 15); do
    mqdb create items --data "{\"name\":\"item-$(printf '%02d' $i)\",\"priority\":$i}" \
        --user admin --pass admin --broker 127.0.0.1:1883
done
```

### Sort Consistency Across Nodes

Query the same sort from each node — all must return identical order:

```bash
mqdb list items --sort 'priority:asc' --user admin --pass admin --broker 127.0.0.1:1883 > /tmp/node1.json
mqdb list items --sort 'priority:asc' --user admin --pass admin --broker 127.0.0.1:1884 > /tmp/node2.json
mqdb list items --sort 'priority:asc' --user admin --pass admin --broker 127.0.0.1:1885 > /tmp/node3.json

diff /tmp/node1.json /tmp/node2.json && diff /tmp/node2.json /tmp/node3.json && echo "PASS: all nodes consistent"
```

**Expected:** All three outputs are identical. No diff output, "PASS" printed.

### Filter+Sort Across Nodes

Test filter+sort across nodes:

```bash
mqdb list items --filter 'priority>5' --sort 'priority:desc' \
    --user admin --pass admin --broker 127.0.0.1:1883 > /tmp/complex1.json
mqdb list items --filter 'priority>5' --sort 'priority:desc' \
    --user admin --pass admin --broker 127.0.0.1:1884 > /tmp/complex2.json
mqdb list items --filter 'priority>5' --sort 'priority:desc' \
    --user admin --pass admin --broker 127.0.0.1:1885 > /tmp/complex3.json

diff /tmp/complex1.json /tmp/complex2.json && diff /tmp/complex2.json /tmp/complex3.json && echo "PASS"
```

**Expected:** All three return the same 10 records (priority 6-15) in descending order. Identical across nodes.

### No Deduplication Issues

```bash
mqdb list items --user admin --pass admin --broker 127.0.0.1:1884 \
    | python3 -c "
import sys,json
d=json.load(sys.stdin)
ids=[r['id'] for r in d['data']]
print('PASS: no dupes' if len(ids)==len(set(ids)) else f'FAIL: {len(ids)-len(set(ids))} dupes')
"
```

**Expected:** "PASS: no dupes" — each record appears exactly once regardless of partition distribution.

### Pagination in Cluster Mode

```bash
mqdb list items --sort 'priority:asc' --limit 3 --user admin --pass admin --broker 127.0.0.1:1884
```

**Expected:** Returns exactly 3 records (priority 1, 2, 3).

```bash
mqdb list items --sort 'priority:asc' --limit 3 --offset 5 --user admin --pass admin --broker 127.0.0.1:1884
```

**Expected:** Returns 3 records starting from position 5 (priority 6, 7, 8).

### Verification Checklist

- [ ] Sort consistency across all 3 nodes (identical order)
- [ ] Filter+sort consistent across all nodes
- [ ] No duplicate records in list results
- [ ] `--limit` returns correct number of records in cluster mode
- [ ] `--limit` with `--offset` returns correct page in cluster mode

---

## 38. Agent vs Cluster Response Format

Agent mode and cluster mode produce identical JSON response formats for all CRUD operations, list queries, pagination, and validation errors. Both modes generate the same partition-prefixed hex IDs — the agent is effectively a single-node cluster owning all 256 partitions.

### Response Format

**Create/Read/Update** — `id` embedded in `data`:
```json
{"status": "ok", "data": {"id": "6fc263177a320176-0011", "name": "Alice", "_version": 1}}
```

**Delete** — `id` and `deleted` flag in `data`:
```json
{"status": "ok", "data": {"id": "6fc263177a320176-0011", "deleted": true}}
```

**List** — flat records with `id` embedded:
```json
{"status": "ok", "data": [{"id": "6fc263177a320176-0011", "name": "Alice", "_version": 1}]}
```

**Validation errors** — same prefix in both modes:
```json
{"status": "error", "code": 400, "message": "validation error: too many filters: 17 exceeds maximum of 16"}
```

### Verification Checklist

- [ ] Create response format identical
- [ ] List response format identical
- [ ] Delete response format identical
- [ ] ID format identical (partition-prefixed hex in both modes)
- [ ] Validation error messages identical
- [ ] Pagination works in both modes

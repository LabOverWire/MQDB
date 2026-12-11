# Cluster Mode Setup, Dev Commands & Multi-Node

[Back to index](README.md)

Manual tests for cluster-mode setup, dev commands, and multi-node operation. Assumes generated TLS certs and an Enterprise license.

## 11. Cluster Mode

Cluster mode runs a distributed MQDB with Raft consensus for partition management.

> **Note:** Standard CRUD operations (`mqdb create/read/update/delete/list`) work in cluster mode.
> The cluster automatically routes operations to the appropriate partition.
> For direct partition access, use the low-level `mqdb db` commands (Section 12).
>
> **License:** Cluster mode requires an Enterprise license. All `mqdb cluster start` and
> `mqdb dev start-cluster` commands must include `--license /path/to/license.key`. Without a
> valid Enterprise license, cluster startup will fail immediately.
>
> **Authentication:** `mqdb dev start-cluster` auto-generates credentials `admin`/`admin` and
> sets `--admin-users admin` on all nodes. All CLI commands against a dev cluster require
> `--user admin --pass admin`. Manual `mqdb cluster start` without `--passwd` allows unauthenticated
> connections (only useful for quick tests with `dev-insecure` builds).

### Starting a Single-Node Cluster

```bash
mqdb cluster start --node-id 1 --bind 127.0.0.1:1883 --db /tmp/mqdb-node1 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --license /path/to/license.key
```

**Expected behavior:**
- Becomes Raft leader immediately (single-node quorum)
- Assigns all 256 partitions to itself

> **Tip:** `--no-quic` disables QUIC and falls back to the deprecated TCP bridge transport.
> QUIC is the default and only recommended transport; use `--no-quic` only for legacy debugging.

### Starting a Multi-Node Cluster (Manual)

Generate TLS certificates first: `./scripts/generate_test_certs.sh`

**Terminal 1 (Node 1):**
```bash
mqdb cluster start \
  --node-id 1 \
  --bind 127.0.0.1:1883 \
  --db /tmp/mqdb-node1 \
  --peers 2@127.0.0.1:1884,3@127.0.0.1:1885 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --license /path/to/license.key
```

**Terminal 2 (Node 2):**
```bash
mqdb cluster start \
  --node-id 2 \
  --bind 127.0.0.1:1884 \
  --db /tmp/mqdb-node2 \
  --peers 1@127.0.0.1:1883,3@127.0.0.1:1885 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --license /path/to/license.key
```

**Terminal 3 (Node 3):**
```bash
mqdb cluster start \
  --node-id 3 \
  --bind 127.0.0.1:1885 \
  --db /tmp/mqdb-node3 \
  --peers 1@127.0.0.1:1883,2@127.0.0.1:1884 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --license /path/to/license.key
```

**Expected behavior:**
- One node wins Raft election and becomes leader
- Leader assigns partitions across all nodes
- QUIC connections established between nodes

> **Preferred:** Use `mqdb dev start-cluster --nodes 3 --clean` instead of manual setup.
> It handles cert paths, password generation, and topology configuration automatically.

### Cluster with QUIC Transport (Recommended)

QUIC is the default and recommended transport for cluster communication. First, generate TLS certificates:
```bash
./scripts/generate_test_certs.sh
```

Then start nodes with QUIC:
```bash
mqdb cluster start \
  --node-id 1 \
  --bind 127.0.0.1:1883 \
  --db /tmp/mqdb-node1 \
  --peers 2@127.0.0.1:1884 \
  --quic-cert test_certs/server.pem \
  --quic-key test_certs/server.key \
  --quic-ca test_certs/ca.pem \
  --license /path/to/license.key
```

### Cluster Options Reference

Cluster mode supports all agent authentication and OAuth options (see Section 1), plus:

| Option | Description | Default |
|--------|-------------|---------|
| `--node-id` | Unique node ID (1-65535) | (required) |
| `--node-name` | Human-readable node name | (none) |
| `--bind` | MQTT listener address | `0.0.0.0:1883` |
| `--db` | Database directory path | (required) |
| `--peers` | Peer nodes: `id@host:port` (comma-separated) | (none) |
| `--quic-cert` | TLS certificate for QUIC transport | (none) |
| `--quic-key` | TLS private key for QUIC transport | (none) |
| `--quic-ca` | CA certificate for QUIC peer verification | (none) |
| `--no-quic` | Disable QUIC (use TCP bridges only) | `false` |
| `--no-persist-stores` | Disable store persistence (data lost on restart) | `false` |
| `--durability` | `immediate`, `periodic`, or `none` | `periodic` |
| `--durability-ms` | Fsync interval in ms (periodic mode) | `10` |
| `--bridge-out` | Use outgoing-only bridge direction | `false` |
| `--cluster-port-offset` | Port offset for cluster listener | `100` |
| `--license` | Path to license key file (required for clustering) | (none) |

### Testing Without Persistence

For quick tests where data doesn't need to survive restarts:

```bash
mqdb cluster start --node-id 1 --bind 127.0.0.1:1883 --db /tmp/mqdb-test \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --license /path/to/license.key --no-persist-stores
```

### Check Cluster Status

```bash
mqdb cluster status --broker 127.0.0.1:1883
```

**Expected output** (the CLI prints a formatted summary, not JSON):
```
┌─────────────────────────────────────────┐
│             CLUSTER STATUS              │
├─────────────────────────────────────────┤
│ Node:     node-1 (id=1)                 │
│ Role:     Leader                        │
│ Term:     1                             │
├─────────────────────────────────────────┤
│ Nodes:    3 total (1 + [2, 3])          │
├─────────────────────────────────────────┤
│ Partitions: 256 total                   │
│   Node 1: 86 primary                    │
│   Node 2: 85 primary                    │
│   Node 3: 85 primary                    │
│   Replicated: 256/256                   │
└─────────────────────────────────────────┘
```

The CLI reads the `$SYS/mqdb/cluster/status` endpoint, whose `data` payload carries
`node_id`, `node_name`, `is_raft_leader`, `raft_term`, `alive_nodes`, `partition_count`,
and `partitions` as an array of `{"id", "primary", "replicas", "epoch"}` objects.

### Trigger Rebalance

```bash
mqdb cluster rebalance --broker 127.0.0.1:1883
```

### Cluster CRUD Operations

Standard CRUD commands work in cluster mode with automatic partition routing:

```bash
# Start a cluster (auto-generates admin/admin credentials)
mqdb dev start-cluster --nodes 1 --clean
sleep 5

# Create - automatically routed to a partition
mqdb create users --data '{"name": "Alice", "email": "alice@example.com"}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# Read
mqdb read users <id> --broker 127.0.0.1:1883 --user admin --pass admin

# Update
mqdb update users <id> --data '{"name": "Alice Updated", "age": 30}' \
  --broker 127.0.0.1:1883 --user admin --pass admin

# List with filter
mqdb list users --broker 127.0.0.1:1883 --user admin --pass admin
mqdb list users --filter "name=Alice Updated" --broker 127.0.0.1:1883 --user admin --pass admin

# Delete
mqdb delete users <id> --broker 127.0.0.1:1883 --user admin --pass admin

# Cleanup
mqdb dev kill
```

> **Note:** Response format in cluster mode differs from agent mode. In cluster mode,
> `id` and `entity` are top-level fields alongside `data`:
> ```json
> {"data": {"_version": 1, "name": "Alice", ...}, "entity": "users", "id": "<hash-id>", "status": "ok"}
> ```

---

## 13. Multi-Node Cluster Testing

### Setup 3-Node Cluster

Use `mqdb dev start-cluster` for automated setup (recommended):

```bash
mqdb dev start-cluster --nodes 3 --clean
```

Or set up manually with QUIC:

```bash
./scripts/generate_test_certs.sh
rm -rf /tmp/mqdb-node{1,2,3}

# Terminal 1
mqdb cluster start --node-id 1 --bind 127.0.0.1:1883 --db /tmp/mqdb-node1 \
  --peers 2@127.0.0.1:1884,3@127.0.0.1:1885 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem

# Terminal 2
mqdb cluster start --node-id 2 --bind 127.0.0.1:1884 --db /tmp/mqdb-node2 \
  --peers 1@127.0.0.1:1883,3@127.0.0.1:1885 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem

# Terminal 3
mqdb cluster start --node-id 3 --bind 127.0.0.1:1885 --db /tmp/mqdb-node3 \
  --peers 1@127.0.0.1:1883,2@127.0.0.1:1884 \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem
```

### Verify Cluster Formation

Wait for Raft election and partition assignment:
```bash
# Check cluster status from any node
mqdb cluster status --broker 127.0.0.1:1883
mqdb cluster status --broker 127.0.0.1:1884
mqdb cluster status --broker 127.0.0.1:1885
```

### Test Data Routing

Create data via different nodes:
```bash
# Via node 1
mqdb db create -p 0 -e items -d '{"via": "node1"}' --broker 127.0.0.1:1883 --user admin --pass admin

# Via node 2
mqdb db create -p 0 -e items -d '{"via": "node2"}' --broker 127.0.0.1:1884 --user admin --pass admin

# Via node 3
mqdb db create -p 0 -e items -d '{"via": "node3"}' --broker 127.0.0.1:1885 --user admin --pass admin
```

### Cross-Partition JSON Create Forwarding

Verify that JSON creates on non-local partitions are forwarded to the correct primary node:

```bash
# Start 3-node cluster (auto-generates admin/admin credentials)
mqdb dev start-cluster --nodes 3 --clean
sleep 5

# Create entities on each node (with 256 partitions across 3 nodes,
# ~2/3 of creates will hit non-local partitions and require forwarding)
mqdb create testfw -d '{"name":"from-node1"}' --broker 127.0.0.1:1883 --user admin --pass admin
mqdb create testfw -d '{"name":"from-node2"}' --broker 127.0.0.1:1884 --user admin --pass admin
mqdb create testfw -d '{"name":"from-node3"}' --broker 127.0.0.1:1885 --user admin --pass admin

# Create more records to ensure forwarding paths are exercised
for i in $(seq 1 10); do
  mqdb create testfw -d "{\"seq\":$i}" --broker 127.0.0.1:1884 --user admin --pass admin
done

# Verify all records are visible from any node
mqdb list testfw --broker 127.0.0.1:1883 --user admin --pass admin
mqdb list testfw --broker 127.0.0.1:1885 --user admin --pass admin

# Counts should match across all nodes
mqdb dev kill
```

**Expected:** All creates succeed (no 503 errors), and listing from any node returns the full set of records.

### Leader Failover Test

1. Identify the current Raft leader from cluster status
2. Kill the leader node (Ctrl+C)
3. Observe remaining nodes elect new leader
4. Verify operations continue on surviving nodes

```bash
# After killing leader, check new status
mqdb cluster status --broker 127.0.0.1:1884
```

### Cleanup

```bash
mqdb dev kill
```

---

## 14. Development Commands

The `mqdb dev` commands help with local development and testing.

### List Running Processes

```bash
mqdb dev ps
```

Shows all running MQDB processes (agents and cluster nodes).

### Kill Processes

```bash
# Kill all MQDB processes
mqdb dev kill --all

# Kill specific node
mqdb dev kill --node 2

# Kill agent only
mqdb dev kill --agent

# Kill only the nodes started with this --db-prefix (reads <prefix>-N/mqdb.pid)
mqdb dev kill --db-prefix /tmp/my-test
```

`--all`, `--node` and the bare form match process command lines with `pkill -f`, so they
also stop nodes and agents started by anything else on the machine. `--db-prefix` stops
only the PIDs that `dev start-cluster` recorded, after checking that each one still runs an
`mqdb cluster start` or `mqdb agent start` whose `--db` resolves to `<prefix>-N`.
The `dev test` suites that start their own cluster (`--ownership`, `--sharing`, `--presence`)
stop only the nodes they started, on their own `--base-port` block (see Run Built-in Tests below).

### Clean Test Data

```bash
# Clean default test directory
mqdb dev clean

# Clean custom directory
mqdb dev clean --db-prefix /tmp/my-test
```

`dev clean` removes the `<prefix>-N` node directories and `<prefix>-passwd`. With the default
prefix `/tmp/mqdb-test` it also removes what older `dev test` versions left there:
`/tmp/mqdb-test-{own,share,presence}-N` directories and `/tmp/mqdb-test-{ownership,sharing,presence}-passwd`
files. Current `dev test` suites keep their nodes under `<db-prefix>-{own,share,presence}-<base-port>`,
which a plain `dev clean` leaves alone (see Run Built-in Tests below). It waits up to 10s while an `mqdb cluster start` or `mqdb agent start` process still uses
one of those entries, then refuses. `dev start-cluster` without `--clean` refuses right away
if a node still uses one of its `<prefix>-N` directories, or, when no `--passwd` is given, still
uses the `<prefix>-passwd` file it would regenerate.

A process uses an entry when one of its paths is that entry, lies inside it, or contains it.
Its paths are `--db`, `--passwd`, `--acl`, `--scram-file`, `--jwt-key`, `--federated-jwt-config`,
`--cert-auth-file`, `--oauth-client-secret`, `--identity-key-file`, `--quic-cert`, `--quic-key`,
`--quic-ca`, `--passphrase-file` and `--license`, each read from its command line (`--db <dir>`
or `--db=<dir>`) or, when the flag is absent there, from its environment variable (`MQDB_DB`,
`MQDB_PASSWD_FILE`, `MQDB_ACL_FILE` and the other `MQDB_*_FILE` variables). The exact,
NUL-separated arguments and environment are read from `/proc/<pid>/cmdline` and
`/proc/<pid>/environ` on Linux and with the `KERN_PROCARGS2` sysctl on macOS, so spaces and
unusual characters in a path are read as they are. A relative path is resolved against that
process's working directory, read from `/proc/<pid>/cwd` on Linux and with `lsof` on macOS. If
a path cannot be resolved, or the process's arguments and environment cannot be read (a process
of another user, or any process on a platform other than Linux and macOS), `dev clean` and
`dev start-cluster` refuse and name its pid. macOS shows no environment for its own system
binaries such as `/bin/sh`; such a process counts as having none.

### View Logs

```bash
# View logs from all nodes
mqdb dev logs

# Follow logs in real-time
mqdb dev logs --follow

# View specific node logs
mqdb dev logs --node 2

# Filter by a literal substring
mqdb dev logs --pattern "ERROR"

# Show last N lines
mqdb dev logs --last 100
```

### Quick Cluster Start

Start a multi-node cluster for testing:

```bash
# Start 3-node cluster (default, QUIC transport)
mqdb dev start-cluster

# Start with custom node count
mqdb dev start-cluster --nodes 5

# Clean existing data first
mqdb dev start-cluster --clean

# Choose topology: full (default with QUIC), partial (default with --no-quic), or upper
mqdb dev start-cluster --topology partial
mqdb dev start-cluster --topology upper
mqdb dev start-cluster --topology full

# Without QUIC transport
mqdb dev start-cluster --no-quic
```

`dev start-cluster` refuses to start when a node's MQTT port or its cluster transport port
(`+50`) is already in use on the bind address (loopback for `0.0.0.0`), naming the node and port.
After starting each node it waits up to 30 s for the node to accept connections. If a node exits
or never listens, the command stops the nodes it already started and exits non-zero, naming the
node and its `mqdb.log`.

> **Note:** `dev start-cluster` auto-generates a password file at `{db_prefix}-passwd` (default
> `/tmp/mqdb-test-passwd`) with credentials `admin`/`admin`. It also sets `--admin-users admin`
> on all nodes. Use `--user admin --pass admin` when running CLI commands against the cluster.

**Topology options:**
- `partial` (default with `--no-quic`): each node connects to lower-numbered nodes
- `upper`: each node connects to higher-numbered nodes
- `full` (default with QUIC): every node connects to every other node

### Start-Cluster Options

| Option | Description | Default |
|--------|-------------|---------|
| `--nodes` | Number of cluster nodes | `3` |
| `--clean` | Remove existing data before starting | `false` |
| `--quic-cert` | TLS certificate path | `test_certs/server.pem` |
| `--quic-key` | TLS private key path | `test_certs/server.key` |
| `--quic-ca` | CA certificate path | `test_certs/ca.pem` |
| `--no-quic` | Disable QUIC transport | `false` |
| `--db-prefix` | Database path prefix | `/tmp/mqdb-test` |
| `--base-port` | MQTT port of node 1; node N uses base+N-1 and its cluster transport base+50+N-1 (up to 50 nodes) | `1883` |
| `--bind-host` | Host to bind | `127.0.0.1` |
| `--topology` | Mesh topology: `partial`, `upper`, `full` | `full`, or `partial` with `--no-quic` |
| `--bridge-out` | Use Out-only bridge direction | `false` |
| `--no-bridge-out` | Use Both bridge direction even for full topology | `false` |
| `--passwd` | Path to password file (auto-generated if omitted) | (auto) |
| `--ownership` | Ownership config: `entity=field` pairs | (none) |
| `--license` | Path to license key file (required for clustering) | (none) |

To add node K to a running dev cluster, start it by hand with the same offset, list every
existing node as a peer, and record its PID so `dev kill --db-prefix` stops it:

```bash
mkdir -p /tmp/mqdb-test-4
mqdb cluster start --node-id 4 --bind 127.0.0.1:1886 --db /tmp/mqdb-test-4 \
  --peers 1@127.0.0.1:1883,2@127.0.0.1:1884,3@127.0.0.1:1885 --cluster-port-offset 50 --bridge-out \
  --quic-cert test_certs/server.pem --quic-key test_certs/server.key --quic-ca test_certs/ca.pem \
  --passwd /tmp/mqdb-test-passwd --admin-users admin \
  --license /path/to/license.key >> /tmp/mqdb-test-4/mqdb.log 2>&1 &
echo $! > /tmp/mqdb-test-4/mqdb.pid
```

### Run Built-in Tests

```bash
# Run the default suites (excludes --ownership, --sharing, --presence and --stress-constraints)
mqdb dev test --all

# Run specific test suites
mqdb dev test --pubsub              # Cross-node pub/sub matrix
mqdb dev test --db                  # Cross-node DB CRUD
mqdb dev test --constraints         # Constraint tests
mqdb dev test --wildcards           # Wildcard subscriptions
mqdb dev test --retained            # Retained messages
mqdb dev test --lwt                 # Last Will & Testament
mqdb dev test --events              # Change events on every node, in order per record
mqdb dev test --ownership --license /path/to/license.key  # Ownership (self-contained, see Section 22)
mqdb dev test --stress-constraints  # Constraint stress tests

# Specify node count
mqdb dev test --all --nodes 5

# Test a cluster started on another port block
mqdb dev test --all --base-port 33601
```

`--base-port` (default 1883) is the port of node 1; node N is on `base+N-1`.

> **Note:** `--ownership`, `--sharing` and `--presence` are excluded from `--all` because each
> starts its own authenticated cluster on the `--base-port` block, under `--db-prefix`
> (default `/tmp/mqdb-test`) plus `-own-<base-port>`, `-share-<base-port>` or
> `-presence-<base-port>`. They cannot be combined with suites that test a running cluster,
> and they refuse to start if any of their ports (or the `+50` cluster transport ports) is
> already in use, so run them on a free block, not on top of a running `dev start-cluster`.
> At the end they stop only the nodes they started and remove their password file; the node
> directories stay, and the next run of the same suite on the same `--base-port` replaces them.
> Remove them with `mqdb dev clean --db-prefix /tmp/mqdb-test-own-1883` (or `-share-`,
> `-presence-`); a plain `mqdb dev clean` leaves suite dirs alone. After an interrupted run,
> first stop the leftover nodes with `mqdb dev kill --db-prefix /tmp/mqdb-test-own-1883`. They require `--license` to provide a valid Enterprise license for the
> nodes they spawn. `dev test` exits non-zero when any check fails.

Suites that test a running cluster first wait for it: every node must accept an admin connection
within 30 s and the partition map must settle on all nodes within 90 s. Otherwise `dev test`
exits non-zero with `cluster not ready` and runs no suite. The pub/sub and wildcard tests publish
probe messages until the subscriber receives one, then publish the real message once, so a
failure says whether the subscription never got through or the message was lost.

### Dev Bench (Benchmarking with Auto-Start)

`dev bench` benchmarks the broker on `--port` (default 1883) and starts an agent there first
if nothing is listening on that port. Parent options (`--output`, `--baseline`, `--db`,
`--port`) go before the subcommand.

The benchmark clients log in as `admin`/`admin`, so a broker already listening on `--port`
must accept those credentials. An agent that `dev bench` starts runs with
`--passwd <db>-passwd --admin-users admin`, where `<db>-passwd` sits beside `--db` and holds
only `admin`/`admin`. `dev bench` refuses to start the agent when that file holds other users
or another password, or when another mqdb process uses it; pass a different `--db` instead.
The agent runs without the caller's `MQDB_*` environment. If the benchmark fails, `dev bench`
stops the agent it started; after a successful run the agent keeps running and its PID is
printed.

```bash
# Pub/sub benchmark
mqdb dev bench pubsub

# Database benchmark
mqdb dev bench db --operations 10000 --concurrency 4 --op mixed

# Save results to file and compare against baseline
mqdb dev bench --output results.json --baseline baseline.json db
```

`dev bench db --op` takes `insert`, `get`, `update`, `delete`, `list` or `mixed` (the default),
in any case; any other value is refused before an agent starts, as are `--operations` and
`--concurrency` below 1. `changefeed`, `unique` and `cascade` run only under `dev profile`,
which hands them to `mqdb bench db`; there `get`, `update` and `delete` pass `--seed` so their
records exist. Records go to the `dev_bench_entity` entity with client-provided ids. `get`,
`update` and `delete` first create the records they touch, outside the timed run. `mixed`
repeats insert, get, update, list, delete on a fresh record. An error reply or a reply missing
after 5 s counts as an error; the result shows completed and failed operations and the first
error. A run where no operation succeeds exits non-zero. `dev bench pubsub --qos` takes 0, 1
or 2 for both publishes and subscriptions, and a `--size` under 8 bytes is refused before an
agent starts, as is `--publishers 0`. A pub/sub run connects every publisher and subscriber,
and subscribes the subscribers, before its timed window starts, so the duration and throughput
cover only publishing; pub/sub baselines saved before this change included the publisher
connect and a fixed 200 ms stop wait, so save them again before comparing. Publishers or
subscribers that cannot connect or subscribe and failed publishes count as errors, with the
first one shown; the run fails with `no publisher connected` when no publisher connected, and
exits non-zero when nothing was published.

> **Note:** `dev bench` uses higher defaults than standalone `bench`:
> pub/sub defaults to 4 publishers/subscribers (vs 1), db defaults to 10000 operations
> with concurrency 4 (vs 1000 operations, concurrency 1).

### Dev Profile (Performance Profiling)

Profile the broker using `samply`, `flamegraph` or `sample`. Parent options (`--tool`, `--duration`, `--output`, `--port`) go before the subcommand.
The profiled agent binds `--port` (default 1883), which must be free, and uses `--db`, which no
other mqdb process may be using: `dev profile` refuses to start rather than stop another agent.
It checks the port and the db again after the profiling build, just before it starts the agent.
The profiling build goes to `$CARGO_TARGET_DIR/profiling` (or `target/profiling` when unset).
The profiled agent and its benchmark use the same `admin`/`admin` login and `<db>-passwd`
file as `dev bench`, with the same refusals.
At the end it stops only what it started: with `samply` or `flamegraph` it sends SIGINT to the
mqdb agent, found below the profiler or, if the profiler already exited, by its `--db`. If no
agent is found, a signal cannot be delivered, or the profiler does not exit within 30 s, it kills
the profiler's process tree and the agent and exits with an error instead of reporting a saved
profile; with `sample` it kills the agent and benchmark it spawned. Like `dev clean`, `dev bench` and `dev profile` refuse to start an agent when another
mqdb process uses its `--db` or `<db>-passwd` (the path itself, inside it or containing it,
see Clean Test Data above), and when any mqdb process on the machine has a path that cannot be
resolved, or arguments and environment that cannot be read, because they cannot tell whether it
uses the same `--db` or `<db>-passwd`.

```bash
# Profile pub/sub with samply (default tool, 30s)
mqdb dev profile --duration 30 pubsub

# Profile DB operations with flamegraph
mqdb dev profile --tool flamegraph db --operations 10000

# Save profile output
mqdb dev profile --output profile.svg pubsub
```

### Dev Baseline (Benchmark Comparison)

`dev baseline save` and `dev baseline compare` print the `dev bench` command that writes or
compares a baseline file under `.claude/benchmarks/baselines`, with the scenario's options; they
run no benchmark themselves and refuse a scenario `dev bench` would refuse, or a name with a
path separator:

```bash
# Print the command that saves a baseline
mqdb dev baseline save v1.0 pubsub
mqdb dev baseline save v1.0 db

# List saved baselines
mqdb dev baseline list

# Print the command that compares against a baseline
mqdb dev baseline compare v1.0 pubsub
mqdb dev baseline compare v1.0 db
```

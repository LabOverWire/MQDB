# Basic CRUD Operations & Output Formats

[Back to index](README.md)

Manual tests for basic CRUD operations and output formats. Assumes an agent started per 01-setup.

## 2. Basic CRUD Operations

> **Note:** These examples assume the agent started in Section 1 with `--passwd`. All commands
> require `--user admin --pass admin123` (or set `MQDB_USER`/`MQDB_PASS` env vars).

### Create Entity

**Terminal 2:**
```bash
mqdb create users --data '{"name": "Alice", "email": "alice@example.com", "age": 30}' \
  --user admin --pass admin123
```

**Expected output (agent mode):**
```json
{
  "data": {
    "_version": 1,
    "age": 30,
    "email": "alice@example.com",
    "id": "1",
    "name": "Alice"
  },
  "status": "ok"
}
```

> **Note:** Response format differs between modes. In agent mode, `id` is inside `data`.
> In cluster mode, `id` and `entity` are top-level fields alongside `data`.

### Read Entity

```bash
# Use the ID returned from create
mqdb read users <id>
```

**Expected output:**
```json
{
  "data": {
    "_version": 1,
    "age": 30,
    "email": "alice@example.com",
    "id": "<id>",
    "name": "Alice"
  },
  "status": "ok"
}
```

### Update Entity

```bash
mqdb update users <id> --data '{"age": 25}'
```

**Expected output:**
```json
{
  "data": {
    "_version": 2,
    "age": 25,
    "email": "alice@example.com",
    "id": "<id>",
    "name": "Alice"
  },
  "status": "ok"
}
```

### Delete Entity

```bash
mqdb delete users <id>
```

**Expected output:**
```json
{
  "data": null,
  "status": "ok"
}
```

### Create on an Existing ID

```bash
mqdb create users --data '{"id": "fixed-1", "name": "First"}'
mqdb create users --data '{"id": "fixed-1", "name": "Second"}'
mqdb read users fixed-1
```

**Expected:** The second create is refused with 409 `entity already exists`, for every sender, admin users included. The read returns `First` with `_version` 1, and no change event is emitted for the refused create. After a delete, the id can be created again.

### Names Near the Event Namespace

The entity name `events` and ids that merely start with `events` work like any other, in agent and cluster mode:

```bash
mqdb list events --user admin --pass admin123
mqdb create events --data '{"id": "e1", "a": 1}' --user admin --pass admin123
mqdb read events e1 --user admin --pass admin123
mqdb create notes --data '{"id": "events-1", "a": 1}' --user admin --pass admin123
mqdb read notes events-1 --user admin --pass admin123
mqdb constraint add events --unique a --user admin --pass admin123
```

**Expected:** every command answers `"status": "ok"`.

The exact id `events` is refused, because `$DB/notes/events` belongs to the change event namespace:

```bash
mqdb create notes --data '{"id": "events", "a": 1}' --user admin --pass admin123
```

**Expected:** `"status": "error"`, `"code": 400`, and a message saying the id is reserved. The record is not stored.

### IDs No Topic Can Address

A record is read, updated and deleted at `$DB/{entity}/{id}`, so a create refuses any id that cannot be one topic level, in agent and cluster mode:

```bash
mqdb create notes --data '{"id": "", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "a/b", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "a+b", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "a#b", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "create", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "list", "a": 1}' --user admin --pass admin123
mqdb create notes --data '{"id": "shared", "a": 1}' --user admin --pass admin123
mqdb list notes --user admin --pass admin123
```

**Expected:** every create answers `"status": "error"`, `"code": 400`, and a message naming the reason (empty, the character, or reserved). The list answers `"status": "ok"` without any of them. Ids such as `update`, `shares` or `Create` are accepted.

A record already stored with a `/` in its id, by an older version or a logical restore, no longer breaks `list` in agent mode: a list answers `"status": "ok"` and includes it whenever it matches the filter. It cannot be read or deleted by its topic, but an admin can delete it by the id in the payload (#455). This step needs an agent started with an admin user and no ACL file, and a second, non-admin user:

```bash
mqdb passwd admin -b admin123 -f ./passwd.txt
mqdb passwd alice -b alice123 -f ./passwd.txt
mqdb agent start --db ./data/testdb --passwd ./passwd.txt --admin-users admin
```

The database must already hold a `notes` record with id `a/b`, written by mqdb 0.8.70 or earlier or by an application's `Database::restore_logical` (creates refuse such ids now). With `--acl`, the admin also needs ACL grants for the request and response topics.

```bash
mosquitto_rr -h 127.0.0.1 -p 1883 -u admin -P admin123 \
    -t '$DB/_admin/record/notes/delete' -e 'resp/test' -W 5 -m '{"id": "a/b"}'
mosquitto_rr -h 127.0.0.1 -p 1883 -u admin -P admin123 \
    -t '$DB/_admin/record/notes/delete' -e 'resp/test' -W 5 -m '{"id": "a/b"}'
mosquitto_rr -h 127.0.0.1 -p 1883 -u admin -P admin123 \
    -t '$DB/_admin/record/notes/delete' -e 'resp/test' -W 5 -m '{}'
mosquitto_rr -h 127.0.0.1 -p 1883 -u alice -P alice123 \
    -t '$DB/_admin/record/notes/delete' -e 'resp/test' -W 5 -m '{"id": "a/b"}'
mqdb list notes --user admin --pass admin123
```

**Expected:** the first request answers `{"status":"ok","data":{"deleted":true,"id":"a/b"}}`, the second a 404, the third a 400 because the payload has no string `id`, and `alice`, who is not an admin, gets no answer and `mosquitto_rr` times out. The list no longer includes `a/b`. The same works in cluster mode, from any node, and for the ids `""`, `events` and ids holding `+`, `#` or NUL.

### Output Formats

**JSON format (default):**
```bash
mqdb read users user-001 --format json
```

**Table format:**
```bash
mqdb read users user-001 --format table
```

**CSV format:**
```bash
mqdb list users --format csv
```

All client commands support `--format json|table|csv`. Default is `json`.

---

## 31. Output Format Examples

All CRUD and list commands support `--format json` (default), `--format table`, and `--format csv`.

### JSON Output (default)

```bash
mqdb list users --format json --user admin --pass admin123
```

```json
[
  {"age": 25, "email": "alice@example.com", "id": "abc123", "name": "Alice"},
  {"age": 30, "email": "bob@example.com", "id": "def456", "name": "Bob"}
]
```

### Table Output

```bash
mqdb list users --format table --user admin --pass admin123
```

```
id       | name  | email              | age
---------+-------+--------------------+----
abc123   | Alice | alice@example.com  | 25
def456   | Bob   | bob@example.com    | 30
```

### CSV Output

```bash
mqdb list users --format csv --user admin --pass admin123
```

```
id,name,email,age
abc123,Alice,alice@example.com,25
def456,Bob,bob@example.com,30
```

### Single Record Formats

```bash
mqdb read users abc123 --format table --user admin --pass admin123
```

Table and CSV formats work for single-record responses too (`read`, `create`, `update`).

### Verification Checklist

- [ ] `--format json` outputs valid JSON array for list, JSON object for single record
- [ ] `--format table` outputs aligned columns with header
- [ ] `--format csv` outputs CSV with header row
- [ ] All three formats work for: list, read, create, update, schema get, constraint list

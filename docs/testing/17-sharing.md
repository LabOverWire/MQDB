# Sharing

[Back to index](README.md)

Manual tests for sharing ownership-enabled records (`share`, `unshare`, `shares`, `shared`) in agent and cluster mode. Design: [diagram-sharing.md](../design/diagram-sharing.md). Uses password auth, so a grantee is a username.

Setup (agent):
```bash
mqdb passwd alice -b alice -f passwd
mqdb passwd bob -b bob -f passwd
mqdb passwd carol -b carol -f passwd
mqdb passwd dave -b dave -f passwd
mqdb passwd admin -b admin -f passwd
```

Start the agent in its own terminal; it runs in the foreground:
```bash
mqdb agent start --db /tmp/mqdb-sharing --bind 127.0.0.1:1883 \
    --passwd passwd --admin-users admin --ownership docs=userId
```

In another terminal:
```bash
mqdb constraint add docs --fk ref:docs:id:set_null --user admin --pass admin
mqdb constraint add docs --fk parent:docs:id:cascade --user admin --pass admin
```

The FK on `ref` is a self-reference, which is what a cascade follows. The FK on `parent` deletes a record with the record it points at. Every client command in the sections below that has a user comment is run with `--user <name> --pass <name>` for that user. Denials return `{"code":403,...}` and exit non-zero; the message is `forbidden` in agent mode and `permission denied` in cluster mode.

---

## 49. View and Edit Grants

```bash
mqdb create docs -d '{"id":"d1","userId":"alice","title":"D1"}'   # alice
mqdb read docs d1                                                  # bob: 403
mqdb share docs d1 bob --permission view                           # alice
mqdb read docs d1                                                  # bob: ok
mqdb update docs d1 -d '{"title":"X"}'                             # bob: 403
mqdb share docs d1 bob --permission edit                           # alice
mqdb update docs d1 -d '{"title":"EditedByBob"}'                   # bob: ok
mqdb delete docs d1                                                # bob: 403, delete is owner-only
mqdb share docs d1 carol                                           # bob: 403, only the owner or an admin shares
```

**Expected:** alice's two `share` calls print the following (the second with `"permission": "edit"`):
```json
{
  "data": {
    "cascade_truncated": false,
    "grantee": "bob",
    "permission": "view",
    "resources_shared": 1,
    "resources_skipped": 0,
    "status": "shared"
  },
  "status": "ok"
}
```
Sharing again at `view` demotes an `edit` grant.

## 50. Listing Grants

```bash
mqdb shares docs d1     # alice: one grant, grantee "bob", permission "edit"
mqdb shares docs d1     # bob: 403, owner/admin only
mqdb shared docs        # bob: the d1 record itself (title "EditedByBob")
mqdb list docs          # bob: [] (list stays owner-filtered; shared records come from `shared`)
```

## 51. Cascade, Unshare, Delete

```bash
mqdb create docs -d '{"id":"d2","userId":"alice","title":"D2"}'               # alice
mqdb create docs -d '{"id":"d3","userId":"alice","title":"D3","ref":"d2"}'    # alice
mqdb share docs d3 bob                     # alice: resources_shared 2 (d3 and d2)
mqdb read docs d2                          # bob: ok
mqdb unshare docs d3 bob                   # alice: see below
mqdb read docs d2                          # bob: 403
mqdb share docs d3 carol --no-cascade      # alice: resources_shared 1

mqdb create docs -d '{"id":"b1","userId":"bob","title":"B1"}'                 # bob
mqdb create docs -d '{"id":"d4","userId":"alice","title":"D4","ref":"b1"}'    # alice
mqdb share docs d4 carol --permission edit # alice: resources_shared 1, resources_skipped 1 (b1 is bob's)
mqdb read docs b1                          # carol: 403
mqdb update docs b1 -d '{"title":"X"}'     # carol: 403
mqdb share docs b1 carol                   # bob
mqdb unshare docs d4 carol                 # alice
mqdb read docs b1                          # carol: ok, alice's cascade does not revoke bob's grant
mqdb share docs d4 dave                    # admin: resources_shared 2, resources_skipped 0
mqdb read docs b1                          # dave: ok

mqdb unshare docs d1 bob                   # alice
mqdb read docs d1                          # bob: 403
mqdb share docs d1 bob                     # alice
mqdb delete docs d1                        # alice
mqdb create docs -d '{"id":"d1","userId":"alice","title":"D1 again"}'         # alice
mqdb shares docs d1                        # alice: [] (the direct delete cleared the grants)
mqdb read docs d1                          # bob: 403

mqdb create docs -d '{"id":"p1","userId":"alice","title":"P1"}'               # alice
mqdb create docs -d '{"id":"c1","userId":"alice","title":"C1","parent":"p1"}' # alice
mqdb share docs c1 bob --no-cascade        # alice
mqdb read docs c1                          # bob: ok
mqdb delete docs p1                        # alice, the FK cascade also deletes c1
mqdb create docs -d '{"id":"c1","userId":"alice","title":"C1 again"}'         # alice
mqdb shares docs c1                        # alice: [] (the cascade delete cleared the grants)
mqdb read docs c1                          # bob: 403
```

TTL expiry (agent mode; the sweep runs every 60 seconds):
```bash
mqdb create docs -d '{"id":"t1","userId":"alice","title":"T1","ttl_secs":5}'  # alice
mqdb create docs -d '{"id":"t2","userId":"alice","title":"T2","parent":"t1"}' # alice
mqdb share docs t1 bob --no-cascade        # alice
mqdb share docs t2 bob --no-cascade        # alice
sleep 70                                   # t1 expires and a sweep removes it, and its FK cascade removes t2
mqdb read docs t2                          # alice: 404
mqdb create docs -d '{"id":"t1","userId":"alice","title":"T1 again"}'         # alice
mqdb create docs -d '{"id":"t2","userId":"alice","title":"T2 again"}'         # alice
mqdb shares docs t1                        # alice: [] (the expiry cleared the grants)
mqdb shares docs t2                        # alice: [] (the cascade cleared the grants)
mqdb read docs t1                          # bob: 403
mqdb read docs t2                          # bob: 403
```

`unshare` prints:
```json
{
  "data": {
    "grantee": "bob",
    "status": "unshared"
  },
  "status": "ok"
}
```

## Child Entities (agent mode)

Restart the agent with a child mapping, on a new database:
```bash
mqdb agent start --db /tmp/mqdb-sharing-child --bind 127.0.0.1:1883 \
    --passwd passwd --admin-users admin --ownership docs=userId \
    --ownership-derive 'notes=docId>docs'
```

```bash
mqdb create docs -d '{"id":"d1","userId":"alice"}'             # alice
mqdb create docs -d '{"id":"d2","userId":"bob"}'               # bob
mqdb create notes -d '{"id":"n1","docId":"d1","text":"a"}'     # alice
mqdb create notes -d '{"id":"n2","docId":"d2","text":"b"}'     # bob
mqdb read notes n1                                             # carol: 403
mqdb list notes                                                # carol: []
mqdb list notes                                                # alice: n1
mqdb list notes --projection text                              # alice: n1 only, without docId
mqdb list notes                                                # admin: n1 and n2
mqdb share docs d1 carol                                       # alice
mqdb list notes                                                # carol: n1
mqdb unshare docs d1 carol                                     # alice
mqdb list notes                                                # carol: []
mqdb update notes n1 -d '{"docId":"d2"}'                       # alice: 403, the derived parent field 'docId' cannot be changed
mqdb update notes n1 -d '{"docId":"d1","text":"c"}'            # alice: ok
mqdb update notes n1 -d '{"docId":"d2"}'                       # admin: ok, moves n1 to d2
```

A child of a child follows the chain to the first record up the chain whose entity has an `--ownership` field. Restart the agent on a new database:
```bash
mqdb agent start --db /tmp/mqdb-sharing-chain --bind 127.0.0.1:1883 \
    --passwd passwd --admin-users admin --ownership docs=userId \
    --ownership-derive 'notes=docId>docs,marks=noteId>notes'
```

```bash
mqdb create docs -d '{"id":"d1"}'                              # alice
mqdb create notes -d '{"id":"n1","docId":"d1"}'                # alice
mqdb create marks -d '{"id":"m1","noteId":"n1"}'               # alice
mqdb read marks m1                                             # carol: 403
mqdb update marks m1 -d '{"text":"x"}'                         # carol: 403
mqdb list marks                                                # carol: []
mqdb share docs d1 carol                                       # alice (view)
mqdb read marks m1                                             # carol: ok
mqdb update marks m1 -d '{"text":"x"}'                         # carol: 403
mqdb read marks m1                                             # alice: ok
```

A map with a cycle is refused at startup:
```bash
mqdb agent start --db /tmp/mqdb-sharing-cycle --bind 127.0.0.1:1883 \
    --passwd passwd --ownership docs=userId --ownership-derive 'a=x>b,b=y>a'
```
**Expected:** the agent exits with `invalid --ownership-derive: invalid derivation spec: the derivation of '...' leads back into a cycle`.

## 52. Cluster

Stop the agent from the setup first (Ctrl-C in its terminal), because node 1 of the cluster binds 127.0.0.1:1883. Start a 3-node cluster with the same password file, which must contain `admin` (`dev start-cluster` adds `--admin-users admin`). Then add the FK constraints:
```bash
mqdb dev start-cluster --nodes 3 --clean --passwd passwd --ownership docs=userId --license /path/to/license.key
sleep 5
mqdb constraint add docs --fk ref:docs:id:set_null --broker 127.0.0.1:1883 --user admin --pass admin
mqdb constraint add docs --fk parent:docs:id:cascade --broker 127.0.0.1:1883 --user admin --pass admin
```

Run sections 49 and 50 with a different `--broker` per step, so requests are forwarded to the record's primary. For example, create and share on 1883, and read and update as bob on 1884 and 1885. **Expected:** the same results as in agent mode.

A cluster cascade grants only referenced records held by the shared record's primary ([#122](https://github.com/LabOverWire/MQDB/issues/122)), so the result depends on where the records live. Set the pair's ids in shell variables, create the pair, and share it:
```bash
D2=d2 D3=d3
mqdb create docs -d "{\"id\":\"$D2\",\"userId\":\"alice\",\"title\":\"D2\"}" --broker 127.0.0.1:1883              # alice
mqdb create docs -d "{\"id\":\"$D3\",\"userId\":\"alice\",\"title\":\"D3\",\"ref\":\"$D2\"}" --broker 127.0.0.1:1883  # alice
mqdb share docs "$D3" bob --broker 127.0.0.1:1884                                                        # alice
```
- `resources_shared: 2` means `$D2` has the same primary as `$D3`. Continue with this pair.
- `resources_shared: 1` with `resources_skipped: 1` means `$D2` is held by another primary and was not granted, so `mqdb read docs "$D2"` as bob returns 403 (#122). Set new ids (`D2=d2b D3=d3b`, ...) and repeat the three commands until a share reports 2. Every command below uses the variables, so it runs against the pair that reported 2.

With that pair:
```bash
mqdb unshare docs "$D3" bob --broker 127.0.0.1:1885   # alice
mqdb read docs "$D3" --broker 127.0.0.1:1884          # bob: 403
mqdb read docs "$D2" --broker 127.0.0.1:1884          # bob: ok, unshare does not cascade in a cluster (#247)
```

On the same pair, a raw MQTT share without a `cascade` field does not cascade in a cluster ([#248](https://github.com/LabOverWire/MQDB/issues/248)). The CLI share that follows grants `$D2`, which shows the pair is co-located:
```bash
mosquitto_rr -h 127.0.0.1 -p 1883 -u alice -P alice -t "\$DB/docs/$D3/share" -e resp/share \
    -m '{"grantee":"dave","permission":"view"}' -W 5
mqdb read docs "$D2" --broker 127.0.0.1:1884          # dave: 403
mqdb share docs "$D3" dave --broker 127.0.0.1:1883    # alice: resources_shared 2 (the CLI sends cascade: true)
mqdb read docs "$D2" --broker 127.0.0.1:1884          # dave: ok
```
**Expected:** the raw share prints `{"data":{"cascade_truncated":false,"grantee":"dave","permission":"view","resources_shared":1,"resources_skipped":0,"status":"shared"},"status":"ok"}`. In agent mode the same raw share reports `"resources_shared":2`.

## Verification Checklist

- [ ] View grant allows read, denies update; edit grant allows update; delete stays owner-only
- [ ] Edit grantee's update that changes the owner field returns 403 and applies nothing; the same value as the stored owner is allowed (agent mode with the grantee's vault unlocked: 400 `forbidden` for any update)
- [ ] Only the owner or an admin can share or list `shares`; `shared` returns the granted records
- [ ] Cascade grants the referenced record; `--no-cascade` grants only the named record
- [ ] Cascade skips a referenced record the sharer does not own (`resources_skipped`), unless the sharer is an admin; agent: a non-admin's cascading unshare removes only the grants that sharer gave on it
- [ ] Unshare revokes access (agent: across the cascade too)
- [ ] A direct delete clears the record's grants, and so does an FK cascade delete for each record it removes
- [ ] Agent: a TTL expiry clears the expired record's grants and runs its FK actions, and the cascade clears the grants of each record it removes
- [ ] Agent: a list of a derived child returns only the children the sender can read, with or without a projection
- [ ] Agent: a non-admin's update that changes a derived child's parent reference returns 403 and applies nothing; the same value is allowed and an admin can move the child
- [ ] Agent: a child of a derived child is decided by the first record up the chain whose entity has an `--ownership` field, and a derivation cycle is refused at startup
- [ ] Cluster: the same results across nodes, with the differences shown in section 52 (the full list of cluster gaps is in the [repository README](../../README.md#sharing-operations))

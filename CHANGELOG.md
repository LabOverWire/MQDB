# Changelog

All notable changes to this project will be documented in this file.

Each entry lists the date and the crate versions that were released.

## [Unreleased]

### Upgrading from v0.8.73

- In agent mode, a child entity mapped with `--ownership-derive` to a parent entity that is itself derived, such as `ports` in `ports=nodeId>nodes,nodes=diagramId>diagrams`, now needs access to the first record up the chain whose entity has an `--ownership` field: `view` to read or list it and `edit` to create, update or delete it (#353). Before, such a child was open to every user. A derivation map with a cycle, such as `a=x>b,b=y>a` or `folders=parentId>folders`, is now refused at startup; remove the cycle from `--ownership-derive` or `MQDB_OWNERSHIP_DERIVE`.
- In agent mode, a non-admin's update of a child entity mapped with `--ownership-derive` that changes its parent reference now gets 403 (`the derived parent field 'x' cannot be changed`) and applies nothing, even its other fields (#345). Before, it answered ok, applied the other fields and dropped the parent change. Clients that move children must do so as an admin, and clients that send a whole record back must send the stored parent value.
- With `RUST_LOG` unset, `mqdb agent start` and `mqdb cluster start` now log warnings and errors; before, they logged errors only, as other commands still do, and a set `RUST_LOG` replaces the default (#331). The cluster's per-10000 write and retained-set counter lines are now logged at debug instead of warn.
- `mqdb passwd --stdout` prints the hashed line and no longer writes the `-f` file, as `mqdb scram --stdout` already did (#331). The status line both commands print on stderr no longer repeats the username.
- `mqdb passwd` and `mqdb scram` refuse a username that is empty, contains `:` or a control character, starts with `#` or has surrounding whitespace; `mqdb scram` also refuses `,` (#331).
- For an entity under `--ownership`, a non-admin's create that carries an owner field other than the sender, `null` included, now gets 403 (`the ownership field 'x' must match the sender`) and stores nothing, in agent and cluster mode (#462). A create without the field is stored with the sender as owner, and a value equal to the sender is accepted as before. A non-admin's create whose payload is not a JSON object (an array, string, number, boolean, `null`, or in agent mode an empty payload) now gets 400 (`validation error: create payload must be a JSON object`) and stores nothing; where no schema or not-null constraint refused it, it was stored without an owner. In cluster mode an empty payload keeps its 400 `invalid JSON payload`. Admins and the internal service can still create with any owner or none. Clients that set the owner on behalf of another user must do so as an admin. In a cluster, a node that receives the create checks it, and so does the primary for a forwarded one, so a create through a not yet upgraded node is still checked on an upgraded primary.
- In cluster mode, `mqdb schema set` and `$DB/_admin/schema/{entity}/set` accept the field map that agent mode accepts, such as `{"title": {"type": "string"}}`, and refuse any other payload with the same 400 agent mode answers, storing nothing (#271). The struct format (`{"entity": ..., "fields": {...}}`) that the cluster used to need is now refused; send its `fields` object instead. A field-map schema stored by an older version, the only form `mqdb schema set` could produce, was never enforced and is enforced after the upgrade: a create or update that breaks it gets 400, including an update to a record that already violates it. A struct-format schema stored by an older version keeps working. A stored schema that is neither, such as `{"title": "string"}`, makes these answer 500 (`stored schema for '<entity>' cannot be read (...); set the schema again`) until the schema is set again: creates and updates on its entity (an update forwarded to another node's primary is not checked, #293), lists that filter on it, reads and lists with a projection, unique and foreign key constraint adds that name it as the entity or the foreign key target, and a delete, in its own entity or another, that would set a field of one of its records to null through an `on_delete: set_null` foreign key, or through an `on_delete: cascade` one for a cross-owned child, wherever that record is stored. If such a record is found only by the node that runs part of a cascade for another node, that node does not acknowledge it, and the node that started the delete keeps the cascade pending and retries it until the schema is set again.
- The first open of a persistent mqdb-wasm database moves each constraint stored under an older key to its new key, described under Fixed (#411). A legacy unique or not-null constraint on an entity whose name holds `/` keeps that entity when it moves; a legacy key that does not end with the fields of its constraint stays where it is and loads as before. An older mqdb-wasm opening the database afterwards still loads every constraint, except that a unique or not-null constraint on an entity whose name holds `/` or `%` comes back under the escaped name. The old and new keys differ for every foreign key, for a unique constraint with a field that is empty or holds `_`, `/` or `%` (such as `["a_b"]`), and for a unique or not-null constraint whose entity holds `/` or `%`. An older version that adds such a constraint again stores it under its old key and so loads it twice; this version loads it once and drops the old key. If that old key is the new key of a different constraint, such as a unique `["a%5Fb"]` against `["a_b"]` on the same entity, the older version overwrites that constraint. Every other unique and not-null constraint keeps its key, so it is stored once.

### Added

- `$DB/_admin/record/{entity}/delete` with the payload `{"id": "<stored id>"}` deletes the record stored under exactly that id, for an entity whose name a topic accepts, in agent and cluster mode (#455). It removes records whose id no topic level can address, such as the empty id, ids holding `/`, `+`, `#` or NUL, or the id `events`, which an older version or `Database::restore_logical` could store and nothing could delete. It is the same delete as `$DB/{entity}/{id}/delete` and answers the same way, a cluster sends it to the record's primary, a payload without a string `id` gets 400, and it is protected like every other `$DB/_admin/` topic.

### Fixed

- In agent mode, `--ownership-derive` follows a chain of derived parents to the first entity with an `--ownership` field, and access to a child is decided by that record's owner, shares and admins, as for a one-level child (#353). This covers reads, lists, creates, updates, deletes and scoped event recipients. In a chain that reaches an owned entity, a missing record, or a missing or non-string parent reference on a record above the requested child, answers 404 as a missing parent does, and a chain that ends at an entity with neither an owner field nor a derivation leaves a child that carries its parent reference unrestricted, as before. A derivation map with a cycle is refused at startup. Cluster mode has no derivation (#210).
- With `--federated-jwt-config` and `--acl`, ACL rules, roles and role assignments changed at runtime through the `$DB/_admin/acl/` topics now apply to federated JWT clients as they do to other clients, in agent and cluster mode (#225). Before, those changes reached only a second copy of the ACL that federated clients were never checked against, while the admin API reported success. The roles each token carries still apply as before, and `acl list` and the other read operations now show the ACL that federated clients are checked against.
- In agent mode, a non-admin's update of a child entity mapped with `--ownership-derive` that would change its parent reference now gets 403 (`the derived parent field 'x' cannot be changed`) and nothing is applied, instead of `ok` with the field dropped and `_version` raised (#345). This covers the parent's owner and its `edit` grantees, even when the update also changes other fields: `_version` stays and no change event is sent. A value equal to the stored one is allowed, compared as JSON. A user without `edit` on the current parent gets the same 403 or 404 as before, and a child whose stored parent reference is null or missing still answers 400 to any non-admin update, and an admin can still move a child to another parent. Cluster mode has no derivation (#210).
- In agent mode, `max_list_results` caps the page size of every list, as it already did for unsorted lists without filters (#376). On sorted or filtered lists it was the index the page ended at, so with a cap of 10 a list with offset 10 came back empty and offset 5 with limit 100 returned 5 rows. Those lists now return up to the cap from any offset. A sorted list keeps at most `max_sort_buffer` rows for sorting, filtered or not, so its pages end there; a filtered sorted list used `max_list_results` for that bound. Both default to 10,000 and only applications embedding `mqdb-agent` can change them.
- In cluster mode, a schema set with `mqdb schema set` or `$DB/_admin/schema/{entity}/set` is enforced on create and update, and its fields are checked for filters, projections, constraints and `set_null` foreign keys, as in agent mode (#271). The cluster stored the field map as sent and its checks read only the struct format, so every check was skipped. The cluster now parses the payload with agent mode's parser and stores the result in the struct format, which every node reads, older versions included. An update forwarded to another node's primary is still stored unchecked (#293), and defaults are still not applied (#270).
- In cluster mode, a create or update whose replication write cannot fit the 10 MiB cluster frame, as sent to a replica in catchup, is refused with 413 (`record too large to replicate: ...`) and nothing is stored (#312). Before, the primary stored it and replicas could never receive it. A create or update normally carries its change event, which holds the record again. When the two do not fit together (records over about 5 MiB), the event is sent without the record: watchers get it in order as usual, with `"data": null`, and read the record if they need it. A write that does not fit even with that smaller event is refused. A request sent to a node that is not the record's primary and too large to forward in one frame now gets 413 (`request too large to forward: ...`) instead of 503, which asked the client to retry. The binary DB protocol answers a refused write with its generic error status.
- In cluster mode, the internal query and batch-read paths encode a subscription record with more than 65,535 topics as replication, snapshots and persistence do, keeping its first 65,535 topics, instead of a record whose topic count no longer matches its topics (#295). Nothing reaches these paths for subscription records today, so no behavior changes.
- A persistent mqdb-wasm database keeps every constraint added with `addUniqueConstraintAsync`, `addNotNullAsync` and `addForeignKeyAsync` across a reopen (#411). Two different constraints could share a storage key, so only the one added last came back: a unique on `["a_b"]` and one on `["a", "b"]` of the same entity, two foreign keys on the same field with a different target entity, target field or `on_delete`, and constraints on entities such as `a/b` and `a` whose names and fields joined to the same path. Each key now escapes the entity (`/` as `%2F`, `%` as `%25`), a unique key escapes each field the same way plus `_` as `%5F` and an empty field as `%`, and a foreign key's key also holds its target entity, target field and `on_delete`. Adding the same constraint twice still stores it once.
- In cluster mode, a change event whose topic carries a record id that is not a valid topic level, one holding `+`, `#` or NUL, is no longer published (#455). Scoped events, whose topics carry an escaped scope value instead of the id, are published as before. Agent mode never delivered such events and now no longer attempts them. The write itself, its reply and every other effect are unchanged.
- **`mqdb passwd` and `mqdb scram` keep the user file intact** (#331). `passwd` refuses to rewrite a file it cannot read instead of replacing it, update and delete find a user written with spaces around the name, `scram --delete` removes only the lines that name that user, whether or not the broker can load them, neither leaves a blank line behind, and both name the file when it cannot be read or written. `scram` add and update keep every other line except empty ones, comments and order included, and replace the user's line in place, writing LF line endings; they sorted the file, dropped comments and kept only the last line for each name, even a malformed one.
- A cascading `share` no longer lowers a grant the grantee already holds on a referenced record when that grant is stored under the grantee's resolved id and the share names another grantee key, in agent and cluster mode (#302). The referenced record kept only the new, lower grant, so a grantee with `edit` was refused updates after a `view` cascade. A cascade now keeps the higher grant, as it already did when both grants used the same key. The kept grant is stored under the cascade's grantee key, with the cascade's `granted_by`, except in agent mode when another user gave the earlier grant, where that grant stays as it is and the cascade adds its own (#306).
- In cluster mode, in password mode, a `share` or `unshare` that names a `grantee` now lowers or removes the grant that grantee holds even when the grant was stored with a different `grantee_key` (#277). Before, a downgrade left the old higher grant in place and an unshare left the grantee with access.
- In agent mode, a cascading `unshare` by a non-admin now also removes the grants that same sharer gave the grantee on other users' records reached from the shared record, such as those an older cascade share wrote before #289 (#306). After clearing the records a cascade share reaches, as before, it follows references through other users' records in a second walk of at most 256 records and removes there only grants whose `granted_by` is the sharer, so a grant the record's owner or another user gave stays. The sharer's own records reached only through another user's record are left alone, as before. Before, those grants stayed and only the record's owner or an admin could remove them. A cascade share still skips other users' records. On the records it reaches it now changes only the grants the sharer gave, so a grant the grantee holds from someone else stays next to it, and each is removed by its own sharer's unshare.
- A record removed by an FK `on_delete: cascade` loses its share grants, as a direct delete already did, in agent and cluster mode (#253). The grants stayed in `_shares`, so a record created later with the same id was readable by the old grantees. In a cluster this happened when the node running the cascade was the primary of the removed record.
- In agent mode, a record removed by TTL expiry loses its share grants, as a delete does (#253). The grants stayed in `_shares`, so a record created later with the same id was readable by the old grantees. The expiry's delete event still reaches those grantees.
- In agent mode, TTL expiry of a record runs its FK `on_delete` actions, as a delete with no sender does (#501). A `cascade` child was left pointing at the expired record and now is removed, with its grants and a delete event; a `set_null` child now has its field cleared, with an update event. A record still referenced through a `restrict` foreign key, or through a `set_null` foreign key on a field a schema types, now stays past its expiry until that reference is gone, as a delete is refused in those cases, and is removed by the next sweep after that.
- `Database::close` returns when the TTL sweep is enabled, which it is by default; it waited forever for the sweep task, which ignored the shutdown signal.
- In agent mode, deleting a record now also deletes a record that references it through both an `on_delete: cascade` and an `on_delete: set_null` foreign key, as cluster mode does (#253). When the cascade constraint had been added first, that record survived with the cascade field still pointing at the deleted record. A record whose `set_null` field references itself is likewise deleted; it used to survive its own delete with that field set to null. In both cases, when the `set_null` field is typed in a schema, the delete used to be refused with 400 (`on_delete=set_null would write null into typed field ...`) and now succeeds, since nothing is written as null.
- In agent mode, a unique constraint added while creates, updates, deletes or TTL expiry run on the entity sees every one of those writes (#393). The add could answer ok while duplicate values were stored, leave a record created or updated during the add without a claim on its value, or keep a claim for a record deleted during the add, which refused that value from then on. The add now waits for writes already checked against the old constraints to land, and writes wait for the add to finish.
- A read or list with `includes` through `Database::execute_with_sender` includes a related record only if a direct read of that record by the same sender would be answered, under the same `--ownership`, share and `--ownership-derive` rules and entity refusals (#352). Any other related record is left out, as a missing related record is. Admins, the internal service user and requests without a sender still see every related record they can read directly. Only applications that add relationships with `Database::add_relationship` are affected.
- In cluster mode, with `--ownership` and `--event-scope`, a non-admin subscribing to a scope's change events now needs `view` on the scope record, as in agent mode (#357). Before, any user could subscribe to them and received every event of records they could not read. The node the subscriber is connected to asks the scope record's primary and refuses the subscription when no primary is ready or no answer arrives within 5 seconds. Filters across scope values, such as `$DB/{scope}/+/#` or `$DB/#`, are refused for non-admins, and a non-admin allowed on a scope record may now also subscribe to the filters under it that reach its request topics, as in agent mode.
- `mqdb cluster start` with `--http-bind` now creates the `--db` folder when it does not exist, as `mqdb agent start` does, instead of exiting with `failed to persist identity key to '<db>/.identity_key': No such file or directory` (#492).

### Breaking changes

- `mqdb-core` (#353): new `types::OwningAncestor` and `OwnershipConfig::owning_ancestor`; `OwnershipConfig::with_derivations` returns an error for a derivation map with a cycle.
- `mqdb-agent` (#225): new `auth_config::assemble_auth_providers`, `AuthAssemblyConfig`, `AssembledAuth`, `AuthProviders` and `AclAccess`. The agent and cluster build their auth providers through `assemble_auth_providers`, which builds the federated JWT provider with the ACL the admin handlers edit.
- `mqdb-core` (#345): new `Error::DerivedParentChangeRefused` variant and `types::derived_parent_change_refusal`. `mqdb-agent` (#345): `UpdatePrecondition::frozen_owner_field` is replaced by `frozen_field: Option<FrozenField>`, with `FrozenField::Owner` and `FrozenField::DerivedParent`.
- `mqdb-core` (#462): new `types::claim_owner_on_create` and `types::CreateOwnerRefusal`.
- `mqdb-core` (#455): new `AdminOperation::RecordDelete` and `ProtocolError::MissingRecordId` variants, `protocol::record_delete_id` and `events::is_publishable_topic`.
- `mqdb-core` (#271): new `schema::Schema::from_field_map`; `schema::SchemaRegistry::new` is `#[must_use]`.
- `mqdb-cluster` (#271): `cluster::db::ClusterSchema::create`, `cluster::db::SchemaStore::export_for_partition` and `cluster::db::SchemaStore::export_all` return `Result`; `cluster::db::SchemaStoreError` gains `TooLarge`; new `cluster::db::ClusterSchema::parsed` and `cluster::db::UnreadableSchema`.
- `mqdb-cluster` (#295): `MqttTopicEntry::create` and `MqttSubscriptionSnapshot::create` return `Option` and refuse a topic longer than 65535 bytes or a client id longer than 255 bytes instead of storing it behind a length field that wraps; `MqttSubscriptionSnapshot::add_subscription` returns `Result`; `SubscriptionCache::add_subscription_with_data` returns `Result<Vec<u8>, _>` and `StoreManager::add_subscription_replicated` returns `Result<ReplicationWrite, _>`, neither returning the snapshot any more; `SubscriptionCache::remove_subscription` returns `NotFound` when the client does not hold the topic; `SubscriptionCacheError` gains `TopicTooLong` and `ClientIdTooLong`; `SubscriptionCache::query` no longer takes the unused filter argument.

## 2026-12-27 — mqdb-core 0.12.0, mqdb-agent 0.14.0, mqdb-cluster 0.11.0, mqdb-vault 0.6.0, mqdb-wasm 0.8.0, mqdb-cli 0.8.73

### Upgrading from v0.8.72

- The first open of an agent database, or of a persistent mqdb-wasm database, rewrites the index entries of numeric values into the new numeric index encoding (#484), then stores the index key format version (`meta/index_key_format`, now `1`) so the rewrite runs once and a later format change can add its own step. mqdb-wasm rewrites every index entry whose record it finds, so indexes and unique constraints registered after open with `addIndex` or `addUniqueConstraint` are covered too. This is one-way: an older version opening the database afterwards misses those records in indexed range and equality filters on numbers, and in mqdb-wasm unique checks on numbers. Entries an older version writes after the upgrade are not rewritten when this version opens the database again, so those records are missed the same way. Unique guard keys do not change. Cluster nodes do not use these index entries and are unaffected.
- In a cluster, the changes to wills below take effect on each node as it is upgraded, for the clients connected to that node.

### Fixed

- An indexed range filter on a numeric field returns integers and floats alike, in agent mode and mqdb-wasm (#484). Integer bounds missed floats such as `0.5` and float bounds missed integers, since the index stored the two kinds in different encodings; mqdb-wasm could also return a value the bounds exclude. Index keys now hold every number in one encoding ordered as filters compare numbers.
- A cluster node forwards a client's will to other nodes only when the client may publish to the will topic, as the node it was connected to already requires for its own subscribers.
- In a cluster, each new will of a resumed session reaches the subscribers on other nodes. Only the first will of the session did.
- A cluster node that starts no longer sends out wills it finds in stored sessions. It sent them even when the client was still connected. A crash while a will is being forwarded still loses that will, as before.
- In a cluster, a will is sent with the content, user and permission of the connection that set it, also when the client has reconnected or moved to another node meanwhile.
- In a cluster, a client that reconnects to the same node while its previous disconnect is being handled keeps its new session and subscriptions.
- In a cluster, a client that was connected with session expiry 0 no longer keeps the old subscriptions when it connects to the same node again, without clean start, before the node has cleaned up.

### Breaking changes

- `mqdb-core` (#484): `keys::encode_value_for_index` encodes every number as its 64-bit float, with `-0` as `0`, so integers above 2^53 that round to the same float share an index value. New `keys::encode_value_exact` (the previous encoding, still used for unique guard keys), `query::build_exact_index_key`, `IndexManager::ids_with_exact_value` and `IndexManager::migrate_numeric_index_keys` (rewrites in pages of `keys::INDEX_KEY_MIGRATION_PAGE` records and stores the format only after the rewrites are synced), and `keys::INDEX_KEY_FORMAT_NAME`, `keys::INDEX_KEY_FORMAT`, `keys::decode_index_key_format` and `keys::encode_index_key_format` for the stored format version.
- `mqdb-cluster` no longer exports `LwtPublisher`, `LwtPrepared`, `LwtAction`, `LwtError`, `determine_lwt_action` and `generate_lwt_token`, nor the methods of `SessionData` and `SessionStore` that track whether a will was sent, nor `ForwardedPublish::with_share_groups` (use `with_share`). `ReplyAuthorizer` is now `PublishAuthorizer`, and `with_reply_authorizer` is `with_publish_authorizer`.

## 2026-12-21 — mqdb-cluster 0.10.0, mqdb-cli 0.8.72

### Upgrading from v0.8.71

- In cluster mode, a client needs publish permission on the response topic of its `$DB/` and admin requests (ACL and topic protection), as in agent mode. A request whose response topic the sender may not publish to is dropped with a warning in the node's log and gets no reply; a create, update or delete sent that way is not applied.

### Changed

- Cluster mode refuses a request whose response topic the sender may not publish to, as agent mode does. This covers `$DB/` requests and the admin, health, vault and `$SYS/mqdb/cluster/` requests.
- A cluster node does not handle its own reply as a request when the reply arrives on a `$DB/` request topic.

## 2026-12-14 — mqdb-core 0.11.0, mqdb-agent 0.13.0, mqdb-cluster 0.9.0, mqdb-vault 0.5.0, mqdb-wasm 0.7.0, mqdb-cli 0.8.71

### Upgrading from v0.8.70

- Agent constraint names now write `_` inside an entity, field or target name as `%5F`, and `%` as `%25`, so two different constraints never share a name. Every foreign key on a field such as `author_id` gets a new name, for example `posts_author%5Fid_users_fk`. Opening a database renames constraints stored under the old names, in one batch. Names whose parts hold no `_` or `%`, such as `users_email_unique`, do not change.
- Agent constraint add answers 409 `constraint already exists` for a constraint that already exists (it answered 200 and held it twice), 400 `invalid on_delete value` for an unknown `on_delete` (it was treated as `restrict`; `cascade`, `set_null`, `setnull` and `restrict` are accepted in any case), and 500 when the constraint cannot be stored (it answered 400). A foreign key added again with a different `on_delete` answers 409 too, since the name does not include `on_delete`; it answered 200. A unique constraint with an empty field name (`[""]`) is refused; an empty field list already was over MQTT, and now is through the `Database` API as well.
- Cluster constraint add refuses a unique constraint, or a foreign key, on a field missing from the entity's schema (or, for a foreign key, from the target's schema) with 400 and the agent's message, such as `schema validation failed: items.absent - index field does not exist in schema`. A unique constraint that already exists still answers 409 before the field check; a foreign key is checked against the schemas first, so an existing foreign key on a missing field answers 400, as in agent mode. Entities without a schema, and the field `id`, are accepted as before. A set-null foreign key on a typed field is refused with the agent's message, now prefixed `schema validation failed: {entity}.{field} -`.
- In agent mode a share of a missing record answers 404 before the grantee and permission are checked, for every sender. An admin or a request with no sender got 400 there for an empty grantee or an invalid permission; the cluster already answered 404.
- Agent and wasm lists sorted on a field holding values of different JSON types order them by type: null, booleans, numbers, strings, arrays, objects. Before, values of different types compared equal. The cluster is unchanged.
- A read reply too large for one MQTT packet is answered with 413 `response too large: N bytes exceeds the M byte limit` (new code 413) instead of no answer, in agent and cluster mode. A write reply too large to echo the record is `{"status":"ok","data":{"id":..,"_version":..}}`, since the write was applied. A cluster list whose part from one peer is too large for one cluster frame (about 10 MB) answers 413; it answered `ok` without that peer's rows.
- In a cluster, an update that waits on a remote foreign key or unique check now answers 409 if another write changed one of its fields during the wait, 412 if it named `_expected_version` and the record moved, and 404 if the record is gone. A delete with `_expected_version` that waits on a remote foreign key lookup answers 412 if the record changed during the wait.
- `mqdb restore` runs offline and takes `--db <path>` (or `MQDB_DB`) and `--name <backup>` instead of broker connection flags. `$DB/_admin/restore` answers 400 naming `mqdb restore --db` in agent mode (it answered 500) and 400 `restore is not supported in cluster mode` in a cluster.
- Cluster `$DB/_admin/backup` refuses an empty or non-ASCII name, as the agent does. A backup listing with an unreadable entry answers 500, in agent and cluster mode. The agent's backup listing shows only directories whose name is a valid backup name, so a leftover partial copy is not listed. A role whose `rules` is not an array or holds a malformed rule is refused with 400 instead of being created without them, in agent and cluster mode. In agent mode a share or unshare answers 500 when the grantee lookup or the grantee email encryption fails.
- In a cluster, `$DB/_sub/subscribe`, `$DB/_sub/{id}/heartbeat` and `$DB/_sub/{id}/unsubscribe` answer 403 `subscription endpoints not supported in cluster mode` instead of nothing.
- A cluster create with `ttl_secs` on a node whose clock is before the Unix epoch answers 500, as agent mode does.
- `mqdb subscribe`, `mqdb backup create` and `mqdb backup list` exit non-zero when the broker answers with an error.
- Agent records created through the vault with `ttl_secs` before this version keep an encrypted `ttl_secs` and no `_expires_at`, so they still never expire. There is no migration.
- Cluster nodes on this version ask each peer for its clients' subscriptions when it comes up (new message types 63 and 64). A node on an older version never answers; the new node stops asking it after about 5 minutes. Location entries carry 16 more bytes, which older nodes ignore. Topic index entries with a client id over 255 bytes or more than 65535 subscribers use a new layout that older nodes refuse below 64 KiB and can misread above it, so upgrade every node before clients use such ids.
- Cluster unique constraint add asks every node for a list that only this version answers. While any node runs an older version, every cluster unique constraint add waits 10 seconds and fails with 500 `a node did not answer in time`; upgrade every node before adding unique constraints.
- `mqdb bench db` (sync mode) no longer times client setup and warmup, so its throughput is not comparable with older results. `mqdb dev bench pubsub` no longer times the client connects; save pub/sub baselines again before comparing.
- `mqdb bench db` refuses, before it runs: in sync mode, `--op get`, `update` or `delete` without `--seed`, `--operations 0` and `--concurrency 0`; `--cleanup` together with `--async`, `--op unique`, `--op changefeed` or `--op cascade` (it was ignored); with `--op unique`, `--concurrency 0` and `--attempts-per-client 0`; with `--op cascade`, `--runs 0` and `--children 0`; and with `--op changefeed`, `--write-rate 0` and `--duration 0`. `mqdb dev bench pubsub` refuses `--publishers 0`, `--size` under 8 (it panicked) and `--qos` above 2. `mqdb dev bench db` refuses `--operations 0`, `--concurrency 0`, an unknown `--op`, and `--op changefeed`, `unique` or `cascade`, which it does not run. `mqdb dev baseline save` and `compare` refuse a name with a path separator. The JSON output of `mqdb bench db` in sync, async, unique and changefeed modes has a new `first_error` field.
- Benchmark results that are not comparable with older ones: `mqdb dev bench pubsub` now publishes and subscribes at `--qos` (it ignored it), `mqdb bench db --op cascade` now counts MQDB's child delete events (it counted none), and `mqdb dev bench db` now runs the op it names: `update`, `delete` and `list` send real requests (they sent nothing and counted each op as an instant success), `get`, `update` and `delete` create their records first, `mixed` runs insert, get, update, list and delete on a fresh record (it only inserted), and `mqdb dev profile db` passes `--seed` for `get`, `update` and `delete` (#440).
- The `latest` Docker tag points to the agent image. For v0.8.70 it pointed to the cluster image.
- The first open of an agent database that has a multi-field unique constraint replaces that constraint's per-field guard keys with one guard per record for the whole tuple, then records that it ran. This is one-way: an older version opening the database afterwards does not know the new guards. A record whose old guards are ambiguous gets no tuple guard; the index check still refuses its pair.
- A create, in agent and cluster mode, answers 400 when the record's `id` is empty, longer than 512 bytes, contains `/`, `+`, `#` or NUL, or is `create`, `list` or `shared` (`events` was already refused); the message names the reason (#340). Ids such as `update`, `shares` or `Create` are still accepted. Records already stored under such ids are kept; README describes how each kind can still be reached.
- In a cluster, a create without an `id`, or with an `id` that is not a string, now fails with 400 when the entity's schema types `id` as anything but a string, because the generated string key is checked against it; agent mode already did (#486). During a rolling upgrade, nodes on the older version still accept such creates. Records created without an `id` and without vault before this version keep no `id` in their stored data; reads and lists still show the key.
- The HTTP API and the vault helpers receive the replies to their internal requests under `$DB/_reply/` (they used `_mqdb/http_resp/` and `_mqdb/vault_resp/`). `$DB/_reply/#` is closed to every client, admins included, in agent and cluster mode, and so is a filter that reaches it through a wildcard, such as `$DB/+/http/#` or `$DB/+/vault/+`; an admin who watched record ids named `http` or `vault` across entities subscribes per entity instead.

### Fixed

- A cluster create stores the record's key as its `id`, as agent mode does (#486). A create whose `id` was not a string kept that `id` inside the record stored under a generated key, and a create without an `id` stored no `id` in the record or in its change event unless vault was on. The schema is now checked with the key in place, as in agent mode: a create without an `id`, vault or not, passes a schema that requires `id`, and a non-string `id` passes a schema typing `id` as a string.
- Numbers read back exactly as stored (#488). JSON parsing was not correctly rounded for every float, so many floats, such as `51913.503000000004` or `1.2634628963921549e-11`, were parsed or read back one ulp off, in every mode; a create over MQTT was already off in its reply and stored value. `mqdb-core` and `mqdb-wasm` now enable serde_json's `float_roundtrip` feature.
- An update ignores an `id` field in its payload, in agent and cluster mode (#401). It was stored inside the record under the old key, where it disagreed with the key; the reply and later reads already showed the key. An update to a record that already holds such an `id` sets it back to the key.
- **A restarted cluster node gets its peers' subscriptions back** (#367). A node that restarted lost the topic index entries of subscribers connected to other nodes, so their messages from that node stopped. Nodes now resync subscriptions and client locations from each peer at boot and every 5 minutes, and a client location ranks connections by connect order instead of arrival. A topic index or wildcard snapshot import keeps the importing node's own entries for its clients (#372, for those clients only).
- **A cluster update that waits on a remote check no longer overwrites writes made during the wait** (#347). It re-reads the record when the check returns and writes only its own fields.
- **Unique values in a cluster.** A forwarded update waits for its unique reservation to reach a majority before it writes, as creates already did, and answers 503 when the majority fails (#299). When one unique reservation of a write fails, the others it made on remote nodes are released, so other writers no longer get a false 409 on those values for up to 30 s.
- **Vault replies to forwarded writes are decrypted** (#278). In a cluster, a create or update by a vault user that waited on a remote foreign key or unique check could reach the client as ciphertext, and so could one of two vault requests forwarded in the same microsecond, since forwarded requests took their id from the clock. A reply to a forwarded request that has no response topic is no longer published to an empty topic.
- **A reply too large for one packet is answered** (#323). Read replies get 413 and write replies an acknowledgement, in agent and cluster mode. A peer's part of a cluster list too large for one frame is refused with 413 instead of being dropped, so the list fails instead of returning `ok` with rows missing.
- Agent sorted lists sort every matching row (#380). With more rows than the scan cap, only the first rows scanned were sorted. A sorted list whose offset is past `max_list_results` returns an empty page (#354). It panicked before, but only in an application embedding `mqdb-agent` that set `max_list_results` below `max_sort_buffer`; both default to 10000 and no CLI flag changes them, so a stock broker could not reach it.
- A cluster list on a node with no alive peers sorts before paging (#383). Sorting and filtering on `id` work in cluster lists for records whose id the server generated.
- Agent and wasm index lookups return the whole record id when it contains `/`, and the unique check no longer refuses a value that only prefixes a held one (`a` while another record holds `ab`) (#456). The agent's stale index purge no longer removes the live entry of an id ending in the purged id, and the TTL sweep removes expired records whose id contains `/`.
- Agent and wasm range filters (`>`, `>=`, `<`, `<=`) on an indexed string field return every matching record (#458). A value that continues the bound with a byte up to `/`, such as `x-1`, `x y` or `x/y` for `tag>x`, was dropped, and `tag<x-1` dropped `x`. Wasm lists also returned values above an upper bound, such as `x-1` for `tag<=x`. A wasm in-memory list whose range bounds cannot both hold, such as `tag>y` with `tag<x`, returns no records instead of panicking.
- A cluster delete with `_expected_version` that waits on a remote foreign key lookup checks the version again when the lookup returns (#275).
- The internal `__mqdb_fk_expected` field is dropped from client creates and updates (#290). In a cluster it turned a forwarded update into a no-op that answered `ok`; in agent mode it was stored as record data.
- Cluster schema and constraint admin writes that the node cannot store answer 500 and are not sent to peers (#279).
- Distinct agent constraints get distinct names (#392). A unique on `["a_b"]` and one on `["a", "b"]` got the same name and storage key: both adds answered 200, both were enforced until a restart, and only one was loaded after it.
- Agent vault creates with `ttl_secs` get a plain `_expires_at`, so the TTL sweep removes them (#269).
- A cluster node whose clock is before the Unix epoch no longer stores `ttl_secs` records with an expiry in 1970, and its TTL sweep skips its pass, as the agent does (#413).
- A cluster share whose grantee email cannot be encrypted is refused with 500 `failed to encrypt grantee` and stores no grant, as in agent mode (#414).
- A will sent to other cluster nodes keeps its properties (content type, payload format, message expiry, response topic, correlation data, user properties) and carries the sender as `x-mqtt-sender` and `x-mqtt-client-id` (#184).
- A cluster resubscribe with a different QoS replaces the stored subscription in the topic index and the wildcard trie (#374). Delivered QoS was not affected.
- Retained messages held on other cluster nodes reach every subscription that asked for them (#424). Two lookups started in the same tick shared an id, and one got no answer.
- A cluster node whose listening port is taken exits with the bind error instead of panicking (#321), and its message processor serves heartbeat ticks under sustained inbound traffic (#386).
- A QUIC bind or TLS setup failure is reported without the `send failed:` prefix, for example `failed to bind QUIC endpoint: ...` (#378).
- In agent mode, `mqdb backup create` no longer copies the `backups` directory into itself until `File name too long`, and a `backups` directory that is a symlink to another directory is skipped instead of failing the backup (#212). An agent backup replaces one of the same name only when its copy is complete; a cluster still refuses an existing name with 400 `backup already exists`.
- `mqdb watch` and `mqdb subscribe` print `event dropped: output is falling behind` on stderr when they drop an event, and `mqdb subscribe` prints a warning when a heartbeat or the unsubscribe fails or Ctrl+C cannot be waited for; they dropped these silently (#409).
- An agent started with `--bind 127.0.0.1:0` connects its internal clients to the port it actually bound, and logs that port.
- `mqdb dev start-cluster` fails when a node's port is in use or a node exits or never listens, and creates the parent directory of `--db-prefix` (#297, #406). `mqdb dev test` refuses a cluster that is not ready and confirms each subscription before publishing (#313).
- `mqdb dev bench` and `mqdb dev profile` start their agent in a default build, with a throwaway admin passwd file, and without the caller's `MQDB_*` environment (#298). `mqdb dev profile` finds its profiling build under `CARGO_TARGET_DIR` when that is set, instead of always `./target/profiling` (#436). `mqdb dev bench` stops an agent it started when the benchmark fails, and prints the PID of the agent it starts. `mqdb dev bench db` sends creates to `$DB/{entity}/create` (#435), and `mqdb dev bench pubsub` connects its clients before the timed window (#447). `mqdb dev baseline save` and `compare` print a `dev bench` command that runs (#442).
- `mqdb bench db` counts error replies, unanswered requests and failed publishes as errors in the sync, async, unique and changefeed modes, and a sync or async run where no operation succeeds exits non-zero with the first error. `--op cascade` stops with an error when the foreign key registration, a setup create or a parent delete is refused or unanswered; it ignored those replies (#439, #444).
- **A multi-field unique constraint reserves the pair, not each field** (#415). In agent mode, `unique(a, b)` refused a second record that shared only `a` or only `b`. Records now conflict only when every field matches.
- **Cluster unique constraints check existing records** (#394). Adding a unique constraint in cluster mode now refuses with 400 `UniqueViolation`, as agent mode does, when stored records share a value, and the nodes claim the stored values as soon as the constraint arrives instead of at the next 10-second reconcile. Only records held by each partition's primary are counted, so copies left on a node after a rebalance do not refuse the add. The add fails with 500 if a node does not answer within 10 seconds or no node answers as primary of some partition, and with 413 if a node holds 10,000 or more records of the entity.
- **A replayed create on a unique entity says the record exists in a cluster** (#350). A create on an id that already exists now answers 409 `entity already exists` before any foreign key check or unique reserve, instead of 409 `unique constraint violation`; an identical replay gets the same answer as in agent mode. A create with a new id and a taken value is still refused as a unique violation. When the body of a create on an existing id also breaks a unique or foreign key constraint, the cluster answers `entity already exists` while agent mode reports the constraint violation, and a replay that arrives while the first create still waits on a remote unique reserve can still get the unique violation (#475).
- **`mqdb dev clean` no longer removes paths a running node uses** (#296). `dev clean`, `dev start-cluster`, `dev bench` and `dev profile` now also see a path a node takes from its `MQDB_*` environment variables, such as `MQDB_DB`, and a path that lies inside or contains one a node uses. They refuse when a node's arguments and environment cannot be read, which is every node on platforms other than Linux and macOS. `dev kill --db-prefix` also finds a node whose database comes from `MQDB_DB`.
- **Every id a create accepts can be addressed by its topic** (#340). Before, a create could store an id that no `$DB/{entity}/{id}` topic reaches, such as an empty one, and in agent mode a record whose id held `/` made `list` fail with a 500. `list` now returns such records.

### Added

- `mqdb restore --db <path> --name <backup>` restores an agent database offline from `<db>/backups/<name>` and keeps every backup (#212). It refuses a database in use, a missing backup and a cluster node database. Everything in the database directory except `backups` and the lock is replaced by the backup's copy, `.identity_key` and `mqtt_storage` included, so a backup directory set elsewhere inside the database directory with `MqdbAgent::with_backup_dir` is removed. A restore interrupted after its copy blocks the agent from opening the database until it is run again.

### Breaking changes

- `mqdb-core`: new `ErrorCode::PayloadTooLarge` (413), which breaks exhaustive matches. `query::extract_id_from_index_key` and `query::extract_ids_from_index_keys` are removed; use `query::index_key_ids`. `ConstraintManager::validate_create` and `validate_update` take the entity's indexed fields and return `StagedGuards` instead of `()`; its `conflict` method maps a guard write conflict to the unique violation. `mqdb-core` depends on `sha2`. `build_request` drops `__mqdb_fk_expected` from creates and updates. `query::compare_json_values` orders values of different JSON types by type (null, booleans, numbers, strings, arrays, objects) instead of returning `Equal`. Constraint names built by `UniqueConstraint::new`, `ForeignKeyConstraint::new` and `NotNullConstraint::new` escape `_` and `%` inside a part. New `ttl::resolve_ttl_expiry`, `protocol::FK_EXPECTED_FIELD`, `protocol::without_internal_fields`, `query::compare_by_sort`, `query::IndexKeyIds`, `query::index_field_prefix`, `query::nests_under`, `Constraint::with_derived_name`, `IndexManager::ids_for_value` and `IndexManager::record_holds_key`. `query::build_range_keys` takes its prefix as `impl AsRef<[u8]>` and returns a key range that can hold keys of values outside the bounds and misses values that the upper bound continues with a byte up to `/`; also scan each range from the new `query::upper_bound_ranges` (it takes both bounds and yields at most 8 ranges), drop keys found twice, and check each key with the new `query::index_value_in_range` (#458). `MemoryBackend::range_scan` returns nothing when the start is above the end, instead of panicking.
- `mqdb-agent`: new `MqdbAgent::start_bound` and `StartedAgent`, the `response_limit` module, `Database::restore_backup` and `is_valid_backup_name`.
- `mqdb-wasm`: `list_sync` and `count_sync` take `entity: &str`. The JavaScript API is unchanged.
- `mqdb-cluster`: `ClusterMessage` has new `SubscriptionResyncRequest` and `SubscriptionResync` variants, `TransportError` new `ReceiveFailed`, `MessageTooLarge` and `Setup` variants, and `SchemaStoreError` and `ConstraintStoreError` a new `StoreFailed` variant. `ForwardedPublish.share_groups` is replaced by `share: Option<ShareForward>`, which holds the groups and a `PublishProperties` (`PublishProperties` is newly exported as `mqdb_cluster::cluster::PublishProperties`; `ShareForward` is not exported), `LocalPublishRequest.correlation_data` by `properties: PublishProperties`, and `RoutedPublish` has a new `properties` field. New `LocationOrder` and `LocationStamp` (a location's order and instance), which `ClientLocationEntry::encode_ordered` and `decode_ordered` carry as a 16-byte trailer after the unchanged entry. `ClientLocationStore` no longer implements `Default`, `ClientLocationStore::new` takes the owning node, and `set` and `remove` are replaced by `connect_here`, `disconnect_here`, `claim`, `claim_listed` and `release`. `TopicIndexEntry` loses its `version`, `topic_len` and `subscriber_count` fields and `SubscriberLocation` its `client_id_len` field (neither derives `BeBytes` any more), `TopicIndex::serialize` returns `Option`, `TopicIndexEntry::add_subscriber` returns the replaced subscriber, and `TopicIndex::import_entries` and `WildcardStore::import_wildcards` take the node's own clients. `TopicIndex::subscribe_with_data` and `unsubscribe_with_data` are removed. The `query` methods of `TopicIndex`, `WildcardStore` and `OffsetStore` drop their unused filter argument. `OffsetStore::cleanup_stale` and `cleanup_stale_with_ttl` take a persist callback and return `Result`, and `StoreManager::cleanup_stale_offsets` returns `Result`. `QuorumTracker::new` and `with_completion` take a partition, `PendingWrites::add` returns `Result<(), PendingWritesFull>` (`PendingWritesFull` is not exported) and `drain_completed` yields the partition. `ReplicationAck::not_replica` and `stale_epoch` take the refused sequence. `SchemaStore::register` and `update` are replaced by `prepare_register` and `prepare_update`. `NodeController` loses `start_retained_query`, `send_retained_query` and `check_unique_constraints`, and `commit_unique_constraints` drops its id and partition parameters. `PendingConstraintState::allocate_cascade_id`, reached through `NodeController::pending_constraints()`, is renamed `allocate_request_id`. `QuicDirectTransport::bind` returns the bound address. `MessageType` is removed.
- `mqdb-agent` and `mqdb-core` (#340): `Database::create` refuses the same ids as an MQTT create, and `Database::create` and `Database::restore_logical` refuse an entity name containing `/`. `reserved_record_id_message` covers every refused id, `protocol::COLLECTION_OPERATIONS` is new, and `parse_admin_topic` and `parse_db_topic` are `#[must_use]`.

### Known limitations

- The cluster does not parse schemas in the flat field-map format that `mqdb schema set` sends (#271), so constraint adds on such entities still accept missing fields.
- A cross-node will is still forwarded at disconnect, ignoring the Will Delay Interval (#182). A cross-node will republished after a restart carries no properties, no user properties and no `x-mqtt-sender` or `x-mqtt-client-id`.
- A cluster list fails with 413 once the rows a peer holds pass about 10 MB, even with a projection or a limit, because peers send their part unprojected and unpaged. Filters still help. A sorted cluster list over 10,000 rows can return the wrong rows (#395).
- In agent mode, field names containing `/` make index and unique guard keys ambiguous (#459). A value and an id that both contain `/` can produce the same index key. The cluster's index store misparses such keys too, so a replicated index delete for such a field leaves the entry; no request path sends one, so clients see no wrong answer.
- A client with a half-open older connection on one node and a newer one on another can be routed to the older connection until it closes: within 10 minutes of a node restart when the newer connect's location write was lost, and at any time when the client reconnects on a node that has not yet heard of the older connection.
- An offline persistent session in a cluster does not get QoS 1 messages published on other nodes (#417).
- The add answers before the nodes have claimed the stored values, so a create sent right after it can still reuse one for a short time; concurrent creates during the add are #393.
- The cluster's check of stored records when a unique constraint is added does not compare vault-encrypted fields: two records whose encrypted field holds the same value are not seen as duplicates, and the add succeeds.

## 2026-11-10 — mqdb-core 0.10.1, mqdb-cluster 0.8.0, mqdb-cli 0.8.70

### Upgrading from v0.8.69

- `--durability periodic`, the default in agent and cluster mode, now fsyncs every `--durability-ms` (default 10 ms) when there were writes. Before, it never fsynced. In our agent-mode benchmark of sequential inserts, throughput dropped by 8 to 23% at 10 ms; a larger `--durability-ms` costs less and loses more on power loss. A process crash loses nothing either way.
- In a cluster, a node that copied a partition from another node now keeps that copy on disk, and a later copy replaces what the node held instead of merging into it. Data left over from an earlier copy is removed on the next one.

### Fixed

- **Periodic durability fsyncs** (#292). `--durability-ms` was ignored and nothing was fsynced in periodic mode.
- **Copied partitions survive a restart** (#287). A replica or replacement node held a copied partition in memory only, so replacing nodes one at a time and then restarting the cluster lost about half the acked records in our tests. It now writes the copy to disk in one batch before using it, and refuses the copy if that write fails.
- **A partition copy no longer brings back deleted data or undoes changes made during the copy** (#308). Records, sessions and the other partition data the source no longer holds are removed. Unique claims, schemas and constraints written while the copy was in flight are kept. A primary that got its partition by copying it now trusts its disk after a restart, so it keeps the writes it acked that its replica had not received yet.
- A replicated index delete now removes the index entry from memory.
- **Cluster `$DB` replies echo the request's Correlation Data** (#326), as agent mode and `$DB/_health` already did. Clients that match replies by correlation data on one response topic now get the right reply.

### Breaking changes

- `mqdb-cluster`: `ClusterTransport` has a new required method `queue_local_response`, and `queue_local_publish_with_properties` no longer has a default. `LocalPublishRequest` has a new `correlation_data` field.

### Known limitations

- Unique claims, schemas and constraints are merged by a partition copy, never deleted, so one released or deleted while a node was down can stay on that node.
- If more than 4096 unique, schema or constraint writes reach a node during one partition copy, a delete or release among them can come back, as before this release.

## 2026-11-05 — mqdb-core 0.10.0, mqdb-agent 0.12.0, mqdb-cluster 0.7.0, mqdb-vault 0.4.0, mqdb-wasm 0.6.0, mqdb-cli 0.8.69

This is a security release. Upgrade if users you do not fully trust can connect.

### Upgrading from v0.8.68

- Subscriptions are checked when they are made. A persistent session that subscribed before the upgrade keeps that subscription until the session expires, and receives what was queued for it. Clear stored sessions when upgrading if untrusted users had access.
- A create on an id that already exists answers 409 `entity already exists` in agent mode, for every sender including admins, as the cluster already did. A client that replays a create after losing the response gets 409 and can read the record back.
- Nobody can subscribe to `$DB/_auth/#` or `$DB/_vault/#`, admins included. Publishing requests there still works.
- Admins can no longer subscribe to `$DB/#`, `$DB/+/#`, `$DB/+/+` or `$DB/+/+/+`. Filters naming an entity, such as `$DB/{entity}/#`, still work.
- A non-admin filter with a wildcard entity level is refused unless it has an `events` level. `$DB/+/events/#` still works.
- With `--ownership` or `--ownership-derive`, a non-admin cannot subscribe to request topics of an entity with ownership, and an ACL grant does not change that. A response topic shaped like such a request topic is refused too.
- Without an `--acl` file, `$DB/_verify/#` is open only to admins and the internal service.
- With `--event-scope`, a non-admin subscribing to a scope's change events needs `view` on the scope record, so the record must exist first. A client that subscribed before creating the record must now create it first. Filters across scope values, such as `$DB/{scope}/+/#` or `$DB/#`, are refused for non-admins.
- A scope value is now always one topic level: `%`, `/`, `+`, `#` and NUL are percent-encoded, and the value `events` becomes `%65vents`. Subscribers to such values must use the encoded level. Other values keep their topics.
- `$DB/{child}/list` under `--ownership-derive` returns only the children the sender could read.

### Fixed

- **A create can no longer replace another user's record** (#188). In agent mode a create on an existing id overwrote the record and could take its ownership. The record is now left as it was, and concurrent creates of one id give exactly one `ok`.
- **`list` applies derived ownership** in agent mode (#239). Children are filtered before limit, offset, sort and projection, so pages stay full.
- **Scoped change events reach only users who can view the scope record** (#238), and non-admins can no longer publish under a scope's `events` topics (#342). Cluster mode has the publish refusal and the encoding, not the subscribe check.
- **Request and internal topics are protected at subscribe.** Non-admins cannot read other users' requests on entities with ownership, nobody can subscribe to auth or vault requests, and `$share/{group}/` filters are checked as their plain filter. Agent and cluster mode.
- On HTTP, a password reset whose password could not be stored answers 500, not 200.

### Breaking changes

- `mqdb-core`: new `Error::AlreadyExists`, which breaks exhaustive matches. New `scope_topic_level`, `scope_value_from_level` and `OwnershipConfig::controls_access_to`.
- `mqdb-agent`: new `topic_protection::ScopeAccess`, `TopicProtectionAuthProvider::with_scope_access`, `with_ownership` and `with_acl_configured`, and `Database::check_read_access`.

### Known limitations

- Reply topics are not yet protected (#356).
- A subscription that is live when a share is revoked keeps receiving scoped events. A new subscribe is refused.
- A scope entity with no ownership of its own has no subscribe check, even if its children have owners.
- In cluster mode `$DB/{scope}/{value}/#` is refused for non-admins when the scope has ownership; use `$DB/{scope}/{value}/events/#` and `$DB/{scope}/{value}/+/events/#`.
- Cluster mode does not deliver replies sent to a `$DB/` response topic.
- A derived `list` scans `_shares` once and can scan the whole child entity, even with `limit=1`.
- `--durability periodic`, the default, never fsyncs (#292).
- A partition snapshot import stays in memory and is lost on restart (#287).
- A cluster update waiting on a remote FK or unique check overwrites writes made during the wait, and a non-admin's waiting update can restore an old owner (#347).
- A majority of voters that never returns leaves survivors at 503, with no forced recovery (#330).
- A node with another cluster's data can join through a reused address under the same CA (#329).
- A partition that lost one copy can stay on the other indefinitely while primaries are balanced (#327), and a live node can hold no replicas (#336).
- A create accepts record ids that cannot be addressed afterwards (#340).
- Rare old-value and replica reads after a two-node kill are untraced (#337).

## 2026-11-04 — mqdb-core 0.9.0, mqdb-agent 0.11.0, mqdb-cluster 0.6.0, mqdb-vault 0.3.0, mqdb-wasm 0.5.0, mqdb-cli 0.8.68

### Upgrading from v0.8.67

- An update that would change a record's ownership field used to answer `ok` and drop the field. It now answers 403 for an owner or an `edit` grantee, and nothing is applied. A value equal to the stored owner is still allowed, so a client that sends a whole record back keeps working.
- A create with the record id `events` now answers 400 (#335). Records already stored under that id stay unreachable by id and appear only in `list`.
- During a rolling upgrade, a request involving an old node still answers `ok` and drops the ownership field; the owner does not change. Survivors on the old binary keep the 60 s redial until upgraded. There is no wire format change an old node cannot read: it ignores the new trailing `requested_owner` field and the new `peer_addrs` file.
- A restarted node no longer leads alone when its stored state names other nodes, so a node that cannot reach a majority of its voters now stays at 503 (#330).

### Fixed

- **A restarted node no longer leads alone and serves empty or stale data** (#300, #280). It counts every node named in its stored map, members or Raft log as a voter, starts no election until it has links to a quorum of them, and holds a map restored from a snapshot until the leader has shown it committed everything it sent. Killing and restarting nodes under write load gave 0 acked reads at 404 at 3 and 5 nodes, against 750 of 7935 and 2677 of 24995 on v0.8.67.
- **Failover keeps data when holders die together.** Failovers wait until 1.5 s have passed with no new death, so holders dying together are handled as one batch. A partition with both holders gone keeps both map entries and answers 503 until one returns, where it used to move to a node with no copy and answer 404. Holders killed together kept both entries in 15 of 15 runs at 5 nodes.
- **Lost peers are redialled within seconds.** A known peer with no link, or one reported dead, is redialled every 1 s backing off to 5 s, then every 60 s after 5 minutes, down from a fixed 60 s tick. Learned peer addresses are kept in `peer_addrs` in the data dir.
- **A death verdict refused by a full queue is retried** instead of being lost for good.
- **Agent mode answers requests for names containing `events`** (#335). The entity `events`, ids such as `events-1`, and admin requests naming `events` got no reply, because the handler ignored any topic containing `/events`. Only topics with an `events` level after the entity are ignored now.
- **An owner change no longer answers `ok` and does nothing** (#334), in agent and cluster mode, including through an unlocked vault in agent mode. Nothing is applied, `_version` stays and no change event is sent.

### Changed

- `mqdb cluster rebalance` after a restart can give partitions whose holders are absent to a live node, which starts them empty after about 90 s. Their records then answer 404 where v0.8.67 answered 503.
- A node back after its 30 s death verdict rebalances in rounds, more slowly than before: balanced at about 89 s at 3 nodes and 87 s at 5, against 62 s and 71 s.
- First success after a single failure at 5 nodes has a median of 16.8 s, against 14.7 s, because of the batch window.

### Breaking changes

- `mqdb-core`: new `Error::OwnerChangeRefused`, `RESERVED_RECORD_ID`, `reserved_record_id_message` and `owner_change_refusal`.
- `mqdb-vault`: new `VaultError::Forbidden`.
- `mqdb-agent`: new `UpdatePrecondition`.
- `mqdb-cluster`: `oversized_create_message` is renamed `refused_create_message`, and `JsonDbRequest` gains `requested_owner`, which breaks struct literals.

### Known limitations

- Security, in agent mode, also in earlier releases: a create on an existing id overwrites the record and can take ownership of it (#188); `list` ignores derived ownership (#239); scoped change events reach users without access (#238) and can be forged when the scope value contains `/` (#342).
- `--durability periodic`, the default, never fsyncs (#292).
- A partition snapshot import stays in memory and is lost on restart (#287). Replacing every node and then restarting loses most acked records, on this release and on v0.8.67.
- A cluster update waiting on a remote FK or unique check overwrites writes made during the wait, and a non-admin's waiting update can restore an old owner (#347).
- A majority of voters that never returns leaves survivors at 503, with no forced recovery (#330).
- A node with another cluster's data can join through a reused address under the same CA (#329).
- A partition that lost one copy can stay on the other indefinitely while primaries are balanced (#327), and a live node can hold no replicas (#336).
- A create accepts record ids that cannot be addressed afterwards (#340).
- Rare old-value and replica reads after a two-node kill are untraced (#337).

## 2026-11-03 — mqdb-core 0.8.0, mqdb-agent 0.10.0, mqdb-cluster 0.5.0, mqdb-vault 0.2.0, mqdb-wasm 0.4.0, mqdb-cli 0.8.67

### Upgrading from v0.8.66

Upgrade the surviving nodes first, and do not wipe a node during the upgrade. A wiped node on this version waits for a snapshot, and a v0.8.66 source sends only the first chunk of a partition, so that node waits and answers 503 for the partitions it is primary for until its source is upgraded. All acked writes read back once it is. See Known limitations.

### Security

- **A long record id, unique value or indexed value no longer crashes a cluster node or the agent** (#209). The storage engine panics on any key of 64 KB (65536 bytes) or more. Record ids and unique values go into storage keys, and in agent mode indexed values too; the cluster hex-encodes unique values, so its limit for them is about 32 KB. A cluster create with a body `id` of about 64 KB, or a unique value over about 32 KB, panicked the node that stored it, and in some runs the node exited. In agent mode, a create with an id of about 64 KB, a create or update with a unique or indexed value of that size, or a `list` filtering a unique or indexed field on such a value, panicked the task that answers DB requests. The released binaries and the Docker image abort on panic, so the agent exited; other builds stopped answering DB requests until restart. Any user allowed to create, update or list records could do this.
  - Cluster creates refuse with 400 an entity name over 128 bytes or a body `id` over 512 bytes, the limits agent topics already had; the receiving node checks, and so does the primary of a forwarded create. Agent creates refuse a body `id` over 512 bytes. In a cluster, a unique value too large to store gets 400 on create and update, an FK reference too long to be an id gets 409 instead of panicking the node, and `constraint add` answers 400 for a constraint too large to store.
  - The storage layer no longer panics on such a key, in agent and cluster mode: it refuses to write it, and treats reads, deletes and scans of it as not found. In agent mode the client gets 400 (`value too large to store`), and a `list` filtering on such a value returns no records.
  - A cluster entity whose name is over 128 bytes can still be read, listed, updated and deleted, but gets no new records. `Database::restore_logical` in the `mqdb-agent` library still accepts longer ids written by older versions. DB snapshot exports (records, index entries, unique claims and constraints) skip, with a warning, an entry whose lengths do not fit instead of writing a truncated length. This fix changes no stored, wire or snapshot format.
  - During a rolling upgrade, a create is accepted as before when both the receiving node and the primary still run an older version, an id of about 64 KB still crashes an older node, and a create or update whose oversized unique value an older node sends to an upgraded primary gets a retryable 503 instead of 400.
- **A cascade share no longer grants on other users' records** (#289). A cascade share followed references and wrote grants on the records it reached, whoever owned them. It now grants only on an existing record the sharer owns, or any existing record for an admin; other members, including dangling references, are skipped and not followed. Agent and cluster behave the same, except that a cluster cascade reaches only members held by the root's primary and counts the others as skipped (#122). The reply gains `resources_skipped` and `cascade_truncated`, the latter true when a reference is dropped at the 256-record bound. A child grant that cannot be written fails the share with an error, and grants already written stay. A cascading unshare in agent mode walks the same closure, so it no longer revokes grants another owner gave on their own records. Grants written by the older cascade stay in existing databases (#306); see Known limitations.
- Dependencies with open advisories were updated in `Cargo.lock`: rustls 0.23.46, rustls-webpki 0.103.16, quinn-proto 0.11.19 (with quinn 0.11.12), h2 0.4.20, webpki-roots and webpki-root-certs 1.0.11, and crossbeam-epoch 0.9.21. `cargo audit` reported 14 vulnerabilities in the v0.8.66 lockfile and reports no vulnerabilities now.

### Fixed

- **A node that lost its data no longer serves as an empty primary** (#272, #301). A node restarted with an empty store before failure detection kept its primary role and answered 404 for records its replica held, and a replica promoted before its snapshot arrived served what it had, which could lose acked writes. A node mapped primary now takes the role only if it already has the Primary or Replica role, or its disk has a marker from an assignment since it last became primary; a store with no marker yet, on the first start after upgrading, is trusted if it holds DB records, sessions or retained messages. Otherwise it waits for a snapshot, asks the source for a catchup after the import, and takes the role when the end marker arrives, at once if the source is dead, or 30 s after it first asked. While waiting, for that partition: per-id reads and `shares`, `share` and `unshare` get a retryable 503, foreign key checks are not answered and a local one fails, new ids avoid the partition, and `_health` does not count it as ready. While any partition waits, reverse lookups are not answered. Lists are answered with what the node holds. Internal writes are held and applied after the role is taken. A map restored from a persisted Raft snapshot is published only after a leader accepts this log, or this node leads and has applied its own term. Modelled in `specs/ClusterEmptyPrimary.tla` and `specs/ClusterPromotedTransfer.tla`.
- **A partition snapshot larger than one 64 KiB chunk now transfers completely** (#268). Only the first chunk was sent, so a node that rejoined with an empty store or took over such a partition never imported it. The sender now keeps each transfer and sends its chunks in order, at most 8 per pass across all transfers. Chunks have their own per-peer queue in the QUIC writer, and the first chunk of a transfer is held until bulk frames queued before it are written. The receiver takes chunks only from the node it asked, in order. A request with no progress for 30 s is asked again, and a gap, failed import or unsent request backs off for 5 s. After an import a replica asks the primary for everything above the snapshot, sent as pieces of at most 8 MiB (a single larger write is sent alone) and then an end marker. Modelled in `specs/ClusterSnapshotTransfer.tla` and `specs/ClusterSnapshotCatchup.tla`. `SnapshotChunk` and the empty `CatchupResponse` gain trailing fields, which old nodes ignore and new nodes accept as absent.
- **A write log no longer serves entries a newer lineage replaced.** A write of a newer epoch drops older entries at or above its sequence, and an import empties the partition's log, so a node taking a partition cannot apply an older entry over imported data. A node taking the role applies the newest epoch of a sequence first within one catchup response.
- **A client is no longer told a DB write succeeded when the primary could not store it** (#231). A JSON client now gets a 500 and a binary client `DbStatus::Error`. Nothing unstored can be read, nothing is replicated, and a client write publishes no change event. A failed create or update releases its unique reservations and commits no remote unique claim; a failed delete keeps its claims and the resource's grants. A delete commits the parent before running its cascade children, so a parent that cannot be stored leaves them alone, and watchers now see the parent's delete event before the children's. Unshare, re-share and cascade share return an error when a grant cannot be stored. A `DbRequestHandler` create or update whose FK check goes to another node now runs its unique check afterwards; before, it skipped it and stored a duplicate value. A partition too large for its length field is refused at export instead of exporting a wrong length.
- **`mqdb dev test` and `dev profile` no longer stop other mqdb processes** (#252). The `--ownership`, `--sharing` and `--presence` suites start their nodes through `dev start-cluster` under their own prefix and stop only what they started. `dev test` takes `--base-port` and `--db-prefix`, refuses busy ports, refuses to mix suites that start a cluster with suites that test a running one, and exits non-zero when any check or teardown fails. `dev profile` never kills other agents and refuses a busy `--port` or a `--db` another mqdb uses. `dev bench` takes `--port` and refuses a `--db` another mqdb uses. `dev clean` reads a `--db` path containing ` --` correctly, so it no longer removes such a live node's directory.
- **Shared subscriptions work across cluster nodes** (#191). The cluster had no `$share` handling: a group was served by the broker of each node that handled a publish, and a member's subscription never made its node a forwarding target. A group whose members were all on other nodes than the publisher received nothing, and a group with members on several nodes could receive a message once per node that handled it. Now each publish is served once per group, with the exceptions under Known limitations. The publishing node serves a group when it holds a member of that group and filter; otherwise it assigns the group to one node with an online member, preferring nodes that are alive over suspected ones and rotating between them, and that node delivers it to its members only. Wills are assigned the same way. Modelled in `specs/ClusterShareRouting.tla`.
- **Password logins are no longer locked out by the auth rate limiter when JWT or SCRAM is enabled** (#224). mqtt5 rate-limited only the JWT or SCRAM provider, which MQDB put in front of the password fallback, so every password login counted as a failed attempt. In password-only mode MQDB replaced mqtt5's rate-limited provider with an unlimited one, so wrong passwords were never limited. The limit now wraps MQDB's whole auth chain, in agent and cluster mode: a failed password login counts once, and a valid one is not counted and clears the count for its address and username. Logins that present MQDB's internal service username are never rate-limited, so failed logins from loopback cannot lock out the internal clients. Expired limiter entries are removed every lockout period, and the limits are logged at startup.
- **Cluster records created with `ttl_secs` expire whichever node receives the create** (#254). Only a create forwarded to another node turned `ttl_secs` into `_expires_at`; a create the record's primary received directly kept `ttl_secs` as an ordinary field and never expired. The receiving node now converts it before schema validation, as agent mode does, and before vault encryption, which also fixes vault creates forwarded to another node, whose `ttl_secs` used to be encrypted first. Records created on a primary by an earlier version keep their raw `ttl_secs` and still never expire; nothing migrates them.
- A huge `ttl_secs` no longer overflows when the expiry is computed, in agent and cluster mode; the expiry saturates instead of panicking in debug builds or wrapping to a past time in release builds.
- Each cluster TTL sweep pass counts against its 1024-row limit only expired rows on partitions where the node holds the primary role, so rows it cannot delete no longer use up the pass.
- **Broker-assigned client ids no longer collide with other clients' ids** (#201). mqtt5 0.48 named a client that connected with an empty client id `auto-N`, from a counter each process kept on its own and restarted at 0, without checking which ids were in use. In a cluster, clients on different nodes could get the same id and overwrite each other's subscription and location entries; in agent mode too, the assigned id could equal one another client had chosen and take over its session. mqtt5 0.49 assigns `auto-` followed by 32 random hex digits.
- **A cluster keeps its constraints after every node restarts** (#250). Startup recovery reloaded records, schemas, unique claims and FK records but never constraints, so after a full restart `constraint list` was empty and unique and FK checks stopped. Each node now reloads its constraints from its own disk at startup.
- **Cluster snapshots keep long and colon-bearing subscriptions** (#258). A wildcard subscription id is its filter and client id joined by `:`. A filter near MQTT's 65535-byte limit made that id too long for its length field, and the import misread the rest of the partition's wildcard snapshot, losing other subscriptions too. Import and replicated writes also split ids at the first `:`, so a wildcard filter, or an inflight or QoS 2 client id, that contained `:` was dropped. Entries are now read from their encoded form, an id that does not fit is written empty so older importers skip just that entry, and inflight and QoS 2 ids split at the last `:`. A subscription record whose topic count passed 65535 corrupted the whole record; the count now saturates, so replicas, persistence and restarts keep the first 65535 topics of a client that has more.
- **Cluster ownership checks answer like agent mode on every node** (#259). With `--ownership`, a missing record got 403 or 404 depending on the node that received the request, and share, unshare and the grant list got 403 everywhere. Now a missing record gets 404 on every path, before any grant lookup, and someone else's record still gets 403. A malformed update or delete payload gets 400 before the ownership check, an owner's or admin's empty update is accepted, an unknown projection field is reported only for a record that exists, and a delete of a missing record answers 404 before any FK side effect runs. An update or delete that reaches a node mapped as primary but not yet holding the role gets a retryable 503 for every sender.

### Changed

- MQDB now uses mqtt5 0.49, brought in with the #191 fix. With it:
  - A CONNECT whose retained will is larger than `--max-retained-message-size` is refused, in agent and cluster mode (MQTT 5 gets `Quota exceeded`; MQTT 3.1.1 gets no CONNACK and the connection is closed). In agent mode, a retained will to a new topic past `--max-retained-messages` is delivered but not retained. This was a known limitation of the 2026-10-15 mqdb-cli 0.8.51 release (LabOverWire/mqtt-lib#227).
  - MQTT 3.1.1 subscribers get every message, live, retained or queued, encoded as MQTT 3.1.1, so none carries MQTT 5 properties in its payload any more (LabOverWire/mqtt-lib#213).
  - MQTT 3.1.1 clients refused at CONNECT get a 3.1.1 CONNACK with a valid return code. Before, some refusals, an invalid client id among them, were sent as MQTT 5 CONNACKs, and most others, not-authorized and rate-limited logins included, got return code 0x87, which MQTT 3.1.1 does not define.
  - An MQTT 3.1.1 client that sends an empty client id without CleanSession is refused with "identifier rejected", as MQTT 3.1.1 requires; mqtt5 0.48 assigned it an id.
  - One share name used on two filters (`$share/g/a/b` and `$share/g/a/+`) is two separate shared subscriptions; before, both filters were one group and a message matching both reached one member. A client's plain and shared subscriptions to the same filter, or its subscriptions to one filter under two share names, now coexist; before, the second subscribe replaced the first, and unsubscribing one removed the other.
  - QoS 0 messages are no longer queued for offline subscribers with a persistent session, and queued messages are no longer raised to the subscription's QoS.
  - A client that sends nothing is disconnected 1.5 × its Keep Alive after its last packet; before, the check ran once per Keep Alive interval, so a silent client could stay connected longer.
  - A client with Keep Alive 0 is disconnected 300 s after the last packet it sent, even while it receives QoS 0 messages; before, every delivery to it restarted that timer, so a subscriber that only receives stayed connected.
  - Over QUIC, the packet data a connection makes the broker hold is bounded by the maximum packet size across all its streams, instead of per stream. Flow state is kept or dropped by how a flow ended and expires after its flow expiry interval, the `clean` and `abort_if_no_state` flow flags are honoured, flows past 256 are refused, and subscriptions bound to a QUIC flow are not restored from a stored session when the broker restarts.
  - The retained-message limits are enforced inside mqtt5's router, so presence, Sparkplug certificates and the cluster's retained sync are now published as system messages; as before, the limits never drop them.

### Added

- **The agent answers a plain HTTP `GET /health` on its WebSocket port** (#131). `--ws-bind` replies `200 {"status":"ok"}` before any WebSocket upgrade, so a load balancer can health-check the port that serves MQTT over WebSocket. MQTT over WebSocket stays on `/mqtt`. The agent now runs this listener itself: it binds the port at startup, and a bind failure now fails startup with an error naming the address; before, the agent logged a warning and ran without WebSocket. `/health` must be requested exactly, with `GET` (a query string is allowed), and is answered before the broker's connection limits are checked. It starts accepting only once the agent is ready (broker, internal DB handler and event publisher), so unlike MQTT over TCP, MQTT over WebSocket now waits for that readiness, and a `/health` reply means startup finished, not that the agent is still healthy. Each connection has 10 s to send its HTTP request and finish the WebSocket upgrade, and one stalled upgrade no longer blocks other clients. At most 128 accepted connections, `/health` probes included, can be waiting for their CONNACK at once; while all 128 are taken the agent accepts no new connection on that port until one frees. A connection can hold its slot for the 10 s handshake limit plus the broker's 10 s CONNECT timeout (which includes any enhanced-auth exchange), so a `/health` probe can wait about 20 s and time out at the load balancer. On shutdown, connections without a CONNACK are closed at once, MQTT 5 sessions get a DISCONNECT, and connections still open after 5 s are closed. Cluster mode still uses mqtt5's WebSocket listener and has no `/health` on that port.
- **`mqdb dev start-cluster --base-port N`** starts node K on port N+K-1 (N at least 1024, default 1883) with its cluster transport on N+50+K-1. Every node `start-cluster` starts now passes `--cluster-port-offset 50`, so their transport ports move from the node port plus 100 to plus 50, and a node started by hand to join such a cluster must pass it too. `--nodes` must be between 1 and 50, and the last transport port must fit in 65535. `start-cluster` writes `<prefix>-K/mqdb.pid` for each node, refuses a prefix whose node directories or generated password file are in use, and with `--clean` stops if the clean fails.
- **`mqdb dev kill --db-prefix P [--node K]`** stops only the nodes `start-cluster` recorded for that prefix, and only a process whose `--db` is that node's directory. It waits up to 10 s, and reports an error instead of a stopped node when `ps` or `kill` fails, a pid file cannot be read, or a node is still running after the wait. `dev kill` without `--db-prefix` still kills every matching `mqdb` process on the machine; `dev kill --node K` no longer also matches nodes whose id starts with K (for example `--node 1` killing node 10), and a `pkill` that fails for a reason other than matching no process is an error. `dev clean` removes only that prefix's node directories and password file (plus the `dev test` leftovers for the default `/tmp/mqdb-test`), where it used to remove every `<prefix>-*` entry; while a node still uses them it waits up to 10 s, then refuses. `dev logs` reads only `<prefix>-N`, and `dev logs -f` follows every selected node and matches `--pattern` literally.

### Documentation

- README and the design docs describe cluster sharing support and its gaps (#213), and `docs/testing/17-sharing.md` and `docs/testing/18-websocket.md` add E2E scenarios for sharing and the WebSocket `/health` route. `docs/testing/10-cluster.md` covers the new dev-cluster flags, and the integration docs describe the agent's WebSocket listener.

### Breaking changes

- `mqdb-core` 0.7.12 → **0.8.0**: `Error` has a new variant, `KeyTooLarge(usize)`, returned by `FjallBackend` inserts and batch commits for a key over 65535 bytes and mapped to `ErrorCode::BadRequest`. `Error` is not `#[non_exhaustive]`, so an exhaustive `match` needs an arm for it. `protocol::MAX_ENTITY_NAME_LEN` and `protocol::MAX_RECORD_ID_LEN` are now public. `PartitionAssignment` has a new public field, `primary_since: Epoch`, that struct literals must set.
- `mqdb-agent` 0.9.0 → **0.10.0**: `Database::check_derived_access` takes `(&DerivedAccess, &OwnershipConfig)` instead of seven separate arguments; `DerivedAccess` is a new public struct in `database` that holds the first six (`child_entity`, `child_id`, `parent_entity`, `fk_field`, `sender` and `required`), and `ownership` stays a separate argument. It now depends on `mqdb-core` 0.8, whose `Error` it returns (for example from `Database::open`), and on mqtt5 0.49, whose types appear in `auth_config`, `sparkplug` and `MqdbAgent`; use both versions alongside it. New in `auth_config`: `AuthRateLimit`, `take_auth_rate_limit` and `rate_limited`, which an embedder that builds its own auth chain can use to rate-limit the whole chain the way the agent does. `Database::share_grant` and `share_revoke` take a `ShareActor { sender, ownership }`, a new public struct in `database`, instead of separate arguments.
- `mqdb-cluster` 0.4.38 → **0.5.0**: it moves to `mqdb-core` 0.8, `mqdb-agent` 0.10 and mqtt5 0.49. `DbEntity::create`, `ClusterConstraint::unique`, `ClusterConstraint::foreign_key`, `IndexEntry::create` and `UniqueReservation::create` return `None` instead of truncating a length that does not fit. `NodeController::db_commit` returns a `Result`, and `db_create`, `db_update` and `db_delete` return `StoreFailed` when the write cannot be stored. `StoreManager::db_*_replicated` are renamed `db_*_write`. `replicate_write_async`, `replicate_write_async_with_extra`, `DbDataStore::create`, `update`, `delete` and `upsert`, `db_upsert` and `db_upsert_replicated` are removed. `DbDataStoreError::StoreFailed`, `StoreApplyError::SnapshotTooLarge`, `DbDataStore::contains` and the enum `ChunkOutcome` are new. `CatchupResponse` and `SnapshotChunk` have new public fields (`covers_through`, `answers_from`, `transfer_id`) that struct literals must set. `SnapshotBuilder::new`, `add_chunk` and `assemble` are replaced by `start`, `offer` and `into_data`. `SnapshotSender::new` and `with_chunk_size` return `Option`, `next_chunk` and `chunks_sent` are replaced by `current_chunk` and `advance`, and `SnapshotChunk::is_last`, `SnapshotRequest::requester_id` and `SnapshotComplete::no_data` are removed. `StoreManager::export_partition` returns a `Result`. `ReserveResult` and `ReassertResult` have a new `Unencodable` variant and `ConstraintStoreError` a new `TooLarge` variant. `ForwardedPublish`, `RoutedPublish` and `LocalPublishRequest` have a new public field, `share_groups: Option<Vec<String>>`, that struct literals must set. `StoreManager::recover` is no longer public, and `RecoveryStats` has a new public field, `db_constraint`, that struct literals must set.
- `mqdb-vault` 0.1.9 → **0.2.0** and `mqdb-wasm` 0.3.6 → **0.4.0**: no code changes. `mqdb-vault` depends on `mqdb-agent` 0.10 and `mqdb-core` 0.8, and `mqdb-wasm` on `mqdb-core` 0.8 (its `IndexedDbBackend` returns the core `Result` and implements the core storage traits); those types are part of their public API. The `mqdb-wasm` JavaScript API is unchanged.

### Known limitations

- During a rolling upgrade, nodes older than this release ignore the share-group assignment and serve every local share group, and an upgraded node serves every local group for a publish forwarded by an older node. A publish from an older node is also not forwarded to nodes that hold only share members. So a group can receive a message twice or not at all until every node is upgraded.
- A node chosen to serve a share group serves every local filter of that group name, because mqtt5 selects share groups by name only; two filters of one group name on that node can both be served, so a group can receive a message twice (LabOverWire/mqtt-lib#283).
- A share group whose only members are offline on other nodes is not served across nodes, and an offline member on the publishing node is served (queued) even when another node has an online member. A member that has since connected on another node is served there, and its old node can still queue a copy for the old session.
- A connected client counts as a local share member until its next connect, disconnect or unsubscribe. If mqtt5 drops its subscription without an event (a dropped QUIC flow), the publishing node still serves the group itself and the group gets nothing.
- A will recovered after a crash goes to the lowest-numbered other node where the cluster last saw a member of each share group connected, without checking that the node is alive and without rotation, and is not delivered to the recovering node's own members. Cross-node wills also still ignore the will delay (#182), skip the publish ACL (#183) and lose their properties and sender (#184).
- Change events serve share groups once per node that handles them and are not sent to nodes that hold only share members (#249), and the retained-message sync serves every local share group on each node that runs it. A retained publish is delivered twice to live subscribers on the nodes that hold its retained copy (#192).
- Logins that use MQTT 5 enhanced authentication (an authentication method in CONNECT, as SCRAM and JWT clients send) are not counted by the auth rate limiter; only CONNECTs without one are (LabOverWire/mqtt-lib#281).
- Presence is not limited by `--max-retained-messages`: each client id keeps a retained presence topic, so with `--presence` the store can grow past the limit.
- `mqdb restore` and `$DB/_admin/restore` always fail and point to a `--restore` flag that does not exist (#212).
- An internal write forwarded by a node whose partition map is behind the receiver's is still dropped, and a held write is dropped if more than 1024 are held, if the receiver does not reach its epoch within 30 s, or if the receiver restarts.
- Upgrading from v0.8.66 or earlier: a wiped node waits while its source lives if the source's partition needs more than one chunk, and a partition over one chunk whose primary is still old never imports, with the receiver asking again every 30 s. It resolves once the source is upgraded. A replica that imported from an old source can also re-request in a tight loop until that source is upgraded; this was seen once with retained messages only, with no wrong reads. An old receiver has no transfer id check, so one restarted without upgrading during a transfer could splice two exports or stop asking.
- A catchup left unanswered for 30 s with the source alive takes the role anyway, so a write the source acked after the export is missing there. The old primary can also ack a write in the swap window after the new primary finished its catchup (#153, #318).
- All nodes down, one wiped, and its replica returning more than 90 s later: the wiped node takes the role empty and the records it should hold read 404, though the late node still holds them. A node promoted with no usable replica and a source never heard from takes the role after 90 s.
- A list is answered from whatever each node holds, so it can be partial while a node waits, and the client is not told. A list too large for one packet (10 MiB) gets no answer and the client times out; a projected list can also time out at larger sizes (#323).
- While any node waits, deleting any FK-referenced parent is refused for that wait, even if unrelated to the waiting partition, with a 409 after about 5 s. A subscriber on another node whose topic's primary is waiting gets no retained message and no error.
- Internal writes held for a waiting partition are dropped after 30 s or past the shared 1024 cap, with no error to the sender.
- In a cluster, a cascade child that cannot be stored or answers 500 is not reported to the client of the parent delete (#282).
- A node whose first map is already the replica move has no earlier holder to ask and still takes the role when promoted alone. A map delivered by Raft InstallSnapshot resets the marker range, so a primary that was not wiped re-imports its replica's copy. A catching-up replica holds the Replica role and can be promoted before catchup ends. In a mixed cluster, a source on v0.8.66 can send an older entry for a sequence it reached only by an import, and the taker applies it.
- An imported snapshot is applied in memory only (#287). Import merges rather than replaces, and undoes changes made during the transfer (#308). Replica sequences can diverge from what a replica stores (#309), and a source reset by a newer-epoch write can answer a catchup as covering nothing. A primary restarted before detection reuses sequences its replica already holds, so a node taking the role from that replica can miss such a write (#324).
- A write already on a replaced connection's old stream can arrive after an import and roll a replica's record back until that record is next written. A partition taking writes faster than its 10,000-entry log can cover one transfer keeps asking for new snapshots until writes slow down.
- A single DB record over the 10 MiB cluster frame limit is accepted but cannot be sent to a replica (#312).
- After a rolling restart, a node delivers only part of the retained messages on subscribe, about a third at 3 nodes and about 60% at 5 in our runs. They are still delivered through some other node (#320).
- A node restarted without `--peers` can still elect itself before survivors redial, and lose acked writes (#300). The incremental rebalancer can panic when an overloaded primary's replica is a node that has left (#280).
- Grants written by an older cascade share on other users' records stay in existing databases, and the sharer cannot clear them; the record's owner or an admin can (#306).
- A constraint removed while a node is down comes back on that node when it restarts, because nodes do not reconcile their constraint sets on rejoin; that node keeps enforcing it, so the same write is refused or accepted depending on where it lands (#285).
- The default `--durability periodic` never fsyncs on a timer, in agent and cluster mode; `--durability-ms` is not used. Acknowledged writes survive a process crash, but a power loss or kernel crash can lose writes back to the last storage-journal rotation (about 64 MB of writes) or unique-constraint write. Use `--durability immediate` where that matters (#292).
- Share grants survive an FK cascade delete or a TTL expiry in agent mode, and an FK cascade delete in a cluster when it runs on the cascading node, so a record re-created with the same id is readable by the old grantee (#253).
- In agent mode, event-scope topics deliver owned and derived records to users without access to them (#238), and `list` ignores `--ownership-derive` on child entities (#239). An agent create on an existing id silently overwrites the record when the entity has no unique constraint; with `--ownership`, this lets any user who may create records replace another user's record and become its owner, although they cannot read, update or delete it (#188). A vault user's create with `ttl_secs` never expires, because the vault encrypts `ttl_secs` before the create reads it (#269).
- In a cluster, a schema set with `mqdb schema set` or `$DB/_admin/schema/{entity}/set` is stored but not enforced, so creates that violate it are accepted on every node (#271), and schema default values are never applied (#270).
- In a cluster, read, share, unshare and the grant list grade malformed or empty payloads differently from agent mode (#291), and a forwarded update is stored without schema validation (#293).
- Consumer offsets for a consumer id that contains `:` are lost on replication and snapshot import (#288).
- After a node restarts, change events for writes sent through it can miss watchers on other nodes for a while after it reports ready (#260). Retained messages can go stale on other nodes after an update (#172), and nodes do not dial peers they discover, so a cluster needs a full `--peers` mesh (#140). A client can also stay unreachable from other nodes after a session takeover, after moving between nodes, or after a node rejoins (#171).
- A node reads only the latest partition map from the Raft task, so it can skip an intermediate assignment and miss that another node was primary in between (#219).
- ACL rules changed at runtime through `$DB/_admin/acl/*` do not apply to federated JWT clients until restart (#225).

## 2026-10-28 — mqdb-cluster 0.4.38, mqdb-cli 0.8.66

### Fixed

- **A primary stores a forwarded internal write once** (#227). It wrote the record when the request arrived and again while replicating it.
- **A node the map names primary but that is not in the primary role no longer stores forwarded writes.** It stored the record without replicating it. It now drops the write and publishes its change event untracked, as it already did for its own writes.
- **A primary that fails to persist a write no longer replicates it.** It still advanced the sequence, logged the write and sent it to replicas, so replicas held a record the primary's storage did not. The write's change event is now published untracked. A write that is persisted but fails the in-memory apply is still replicated.

### Known limitations

- An internal write forwarded by a node whose partition map is behind the receiver's is still dropped, and a held write is dropped if more than 1024 are held, if the receiver does not reach its epoch within 30 s, or if the receiver restarts.
- With JWT or SCRAM enabled, valid password logins count as failed attempts for the auth rate limiter, and a client is locked out after a few connections per IP (#224). `--no-rate-limit` avoids it.
- ACL rules changed at runtime through `$DB/_admin/acl/*` do not apply to federated JWT clients until restart (#225).
- A client is told a DB write succeeded when the primary fails to persist it; the record stays only in the primary's memory (#231).

## 2026-10-28 — mqdb-agent 0.9.0, mqdb-cluster 0.4.37, mqdb-vault 0.1.9, mqdb-cli 0.8.65

### Fixed

- **`--no-rate-limit` now also lifts the `/auth/ticket` limit** (#228). Every other HTTP auth limiter was lifted, but tickets stayed at `--ticket-rate-limit` (default 10 per minute per IP), so the 11th ticket in a minute still got `429`. Browser clients mint a ticket on every MQTT-over-WebSocket connect, so local test suites sharing 127.0.0.1 failed to connect. Applies to agent and cluster. `--ticket-rate-limit` is ignored with `--no-rate-limit`.
- With `--no-rate-limit`, the HTTP auth limiters and the vault unlock limiter still recorded every request and scanned them under the limiter's lock, so the cost of each request and the memory used grew with traffic. From one IP, a request took about 2.4 µs on average over the first 10k requests and about 87 µs after 190k. An unlimited limiter now records nothing.

### Breaking changes

- `mqdb-agent` 0.8.39 → **0.9.0**: `HttpServerConfig.auth_rate_limit: u32` is replaced by `no_rate_limit: bool`. The old field was only ever compared to `u32::MAX`; set `no_rate_limit: true` where you set `auth_rate_limit: u32::MAX`, and `false` otherwise.

### Known limitations

- An internal write forwarded by a node whose partition map is behind the receiver's is still dropped, and a held write is dropped if more than 1024 are held, if the receiver does not reach its epoch within 30 s, or if the receiver restarts.
- With JWT or SCRAM enabled, valid password logins count as failed attempts for the auth rate limiter, and a client is locked out after a few connections per IP (#224). `--no-rate-limit` avoids it.
- ACL rules changed at runtime through `$DB/_admin/acl/*` do not apply to federated JWT clients until restart (#225).
- The primary writes each forwarded internal write to its store twice, and a node the map names primary but that is not in the primary role stores the write without replicating it (#227).

## 2026-10-27 — mqdb-agent 0.8.39, mqdb-cluster 0.4.36, mqdb-cli 0.8.64

### Fixed

- **The ACL now applies to JWT and SCRAM clients** (#222). With `--jwt-algorithm` or `--scram-file` and `--acl`, agent and cluster asked only the JWT or SCRAM provider whether a client could publish or subscribe, and it allowed everything, so the ACL was never consulted. A client the ACL denied a topic, JWT clients and password users alike, could still publish to it. Now both the provider and the ACL must allow. Federated JWT already checked the ACL with the roles from each token and is unchanged. Without an ACL file nothing changes.
- **An internal write forwarded to a node that has not yet applied the partition's assignment is held instead of dropped** (#221). Session and subscription records from client connects were lost when the receiving node lagged the sender, during the initial partition layout and after a node failure. A forwarded write now carries the epoch of the sender's assignment; a receiver behind that epoch holds it, up to 1024 writes for up to 30 s, and applies it once it reaches that epoch. Held writes are never sent on to another node, so writes for one key reach the primary in order. Modelled in `specs/ClusterForwardedWrite.tla`.
- The JWT connection example in the auth testing guide signed tokens with the base64-decoded key file, and the broker refused them.

### Known limitations

- An internal write forwarded by a node whose partition map is behind the receiver's is still dropped, and a held write is dropped if more than 1024 are held, if the receiver does not reach its epoch within 30 s, or if the receiver restarts.
- With JWT or SCRAM enabled, valid password logins count as failed attempts for the auth rate limiter, and a client is locked out after a few connections per IP (#224). `--no-rate-limit` avoids it.
- ACL rules changed at runtime through `$DB/_admin/acl/*` do not apply to federated JWT clients until restart (#225).
- The primary writes each forwarded internal write to its store twice, and a node the map names primary but that is not in the primary role stores the write without replicating it (#227).

## 2026-10-26 — mqdb-cluster 0.4.35, mqdb-cli 0.8.63

### Fixed

- **A write sent to a node that is no longer a partition's primary is refused instead of acked** (#218). A node that had lost the primary role applied a forwarded create, update or delete to its own store, sent it on to the node it believed was primary without waiting for a reply, and told the client it succeeded. Now creates, updates, deletes, shares and unshares check the local primary role before they touch the store, and a node without it answers 503 so the client can retry. Binary writes answer "invalid partition". A forwarded create with unique fields is refused before it reserves its values.
- An FK delete on a node without the parent's primary role no longer deletes or nulls the children before refusing the parent delete.
- A cascade delete or set-null that cannot be applied stays in the cascade outbox and is retried. A child whose partition the node did not hold, a 503 from the node that received the cascade, and an op refused during outbox replay after a restart were all marked delivered, leaving the child pointing at a deleted parent.
- An unshare on a node that had lost the resource's partition answered "unshared" and left the grant in place; a share there answered 500. Both now answer 503.

### Known limitations

- Internal writes forwarded to a node that has not yet applied a partition's assignment are still dropped without notice (#221). The dropped writes are session and subscription records from client connects, seen during the initial partition layout and after a node failure.

## 2026-10-25 — mqdb-cluster 0.4.34, mqdb-cli 0.8.62

### Fixed

- **Cluster nodes no longer disagree about which node is primary for a partition** (#216). Every node re-sent each partition assignment it applied from the Raft log to its peers, and a node applied whichever copy reached it last. Copies of two assignments with the same epoch could arrive in opposite orders on different nodes, and a copy lost on the way could leave a node on an older assignment, so two nodes could each send a partition's writes to the other. Those writes were refused with "not primary" and still acked to the client. On main, 1 in 4 runs that restarted a node and then killed another ended with a split map and lost 21 of the 120 records whose writes were acked. Now each node takes its assignments only from its own applied Raft log, in log order, and ignores the copies older nodes still send. Modelled in `specs/ClusterPartitionMapOrder.tla`.
- **A new Raft leader no longer re-proposes the initial partition layout.** Every leader, including one elected after a restart or a failover, proposed the default assignment for all 256 partitions at epoch 1 when it took over, and a fresh cluster proposed it twice through two paths. Every main run had 2 to 3 initial layouts in its log. Now a leader acts only after it has applied the log up to its own term, and proposes the initial layout only when no partition is assigned; every run has exactly one. Dead-node, drain and rebalance proposals wait for the same point, so a leader never reassigns from an older map. Modelled in `specs/ClusterPartitionInit.tla`.
- The Raft leader now sends new entries as soon as it proposes them, and sends the new commit index as soon as it advances, instead of waiting for the next 500 ms heartbeat. Followers apply a reassignment about one round trip after the leader. With node 1 killed 1 s into a write load on 3- and 5-node clusters, main lost 6 acked writes over 6 runs; now none are lost over 12 runs.
- A node that is primary for a partition and is left out of the partition's new assignment steps down instead of keeping its primary role.
- A node newly assigned as a partition's replica no longer answers reads before the partition's snapshot arrives. It answered from its empty store and returned "not found" for records the primary held; it now forwards those reads to the primary.

### Known limitations

- A write refused with "not primary" is still acked to the client. Nodes now disagree only for about one round trip after a reassignment, but a write that lands in that window is lost.
- In a mixed-version cluster, older nodes still apply copies sent by other older nodes.

## 2026-10-23 — mqdb-cluster 0.4.33, mqdb-cli 0.8.61

### Fixed

- **Cluster change events survive a primary crash and are no longer dropped under load** (#199). A change event was kept only on the record's primary and removed as soon as it was queued. A primary that crashed after its replica had the record, but before the event left, lost the event for good. A full local queue, a failed forward or a full peer inbox also dropped events. On restart, a node replayed its saved events before knowing which partitions it held, which could deliver an older event after a newer one, or an event for a write the failover had discarded. Now the event travels with the replication write and is stored on the replica in the same batch as the record. Only the primary sends it, in order, to each node with a matching subscriber, and sends the next one only after that node acks. A receiving node delivers each event once. A promoted replica sends what the old primary had not. Snapshots carry the pending events. Design in `docs/design/cluster-event-delivery.md`.
- Mixed-version clusters keep working. Nodes advertise the new delivery in heartbeat version 4; older nodes get events the old way, and their replicas keep no copy, as before.

### Known limitations

- A node that restarts forgets which events it delivered, so its subscribers may see an event again.
- Each partition has one event in flight per subscriber node. A single partition written faster than one event per round trip builds a backlog, and past 4096 pending events the oldest are dropped with an error log.
- Replication writes now carry the event, so record data is sent to replicas twice.
- When nodes disagree about which one is primary for a partition, a write sent to that partition can be dropped while the client is told it succeeded; its event is still published, untracked. The disagreement itself is a separate bug.

## 2026-10-22 — mqdb-cluster 0.4.32, mqdb-cli 0.8.60

### Security

- **A long record id or unique value no longer crashes the nodes that replicate it** (#207). A replication write stored the length of its entity and id in one byte each. A record id longer than 255 bytes, or a unique value long enough to push its index key past 255 bytes, was misread on the receiving node, which then panicked while decoding the record. Any user allowed to create a record could take down other nodes of the cluster. On 3- and 5-node clusters, 2 of 12 and 5 of 20 creates with a 300-byte id succeeded before the other nodes exited, and none of 12 and 20 creates with a 300-byte unique value did; now all of them succeed, every node reads the records back, they are still read after node 1 is killed, and a second create with the same unique value is refused. A write whose entity or id is longer than 255 bytes uses a wider format that older nodes cannot read; shorter writes are sent exactly as before. During a rolling upgrade, a node still on an older version that misses such a write also cannot read the catchup that would replace it, so it stops applying writes for that partition until it is upgraded.
- A record or index entry whose length fields point past its end is now rejected instead of panicking the node that decodes it (bebytes 3.0.3).

## 2026-10-21 — mqdb-cluster 0.4.31, mqdb-cli 0.8.59

### Security

- **A forwarded write can no longer skip the ownership check through a long user name.** A forwarded request stored the length of the writer's user name in one byte. A 256-byte name was read on the primary as no user at all, so the ownership check was skipped, and longer names were cut short. On 3- and 5-node clusters, a 256-byte user updated another user's records in 24 of 36 and 48 of 60 attempts through every node; now every attempt is refused. A 300-byte user could update their own records only through the node that held them, 6 of 18 and 6 of 30 attempts; now users with 256- and 300-byte names update their own records through every node. A request with a user name, entity or id longer than 255 bytes now uses a wider format that older nodes do not read, and a request too long for that format fails like any other forward failure.

### Fixed

- **Cluster change events look the same whichever node handles the write** (#199). A write that arrived on one node and ran on its record's primary published its event without `sender`, `client_id` or `x-origin-client-id`, and on the unscoped topic even with `--event-scope`. TTL expiry and foreign-key cascade events were never scoped either, and cascade events never carried the deleting writer, whichever node handled the delete. With a watcher on every node and writes made through every node, 3 of 36 scoped writes on a 3-node cluster and 12 of 60 on a 5-node cluster arrived on their scoped topic; now all do. Every write's event, including the cascade deletes and set-nulls it causes, now carries the writer's `sender` and `client_id`.
- **Forwarded writes that waited on a unique or foreign-key check publish their change event.** When the primary had to wait for another node before committing a forwarded create or update, it committed the write and answered the client but published no event. 11 of 24 unique creates and updates on a 3-node cluster and 11 of 40 on a 5-node cluster produced an event, and 4 of 12 and 9 of 20 creates of a record with a foreign key; now all do.
- A forwarded request now carries the writer's client id after its other fields. Older nodes ignore those bytes, so mixed-version clusters keep working.
- **Records of the `--event-scope` entity created with a server-generated id publish on their own scoped topic.** Their events went to the unscoped `$DB/{entity}/events/{id}` topic on every node, because the scope was read from an `id` field the cluster never writes into the record. On 3- and 5-node clusters, 0 of 27 and 0 of 75 such room creates arrived on `$DB/room/{id}/events/created`; now all do.

### Known limitations

- A cascade replayed from the outbox after a restart publishes its events without `client_id`, and a set-null applied on another node's primary has no `sender`.
- A record whose id is longer than 255 bytes still crashes the nodes that replicate it: the replication write stores the id length in one byte, and a replica that reads such a write panics.

## 2026-10-21 — mqdb-cluster 0.4.30, mqdb-cli 0.8.58

### Fixed

- **Unique constraints work on every node of a cluster** (#204). Since v0.8.49, only the raft leader ever knew the unique-voter set: heartbeats were built from a copy of the heartbeat state that never holds it, so followers never adopted the set and failed every reserve they coordinated or owned with 503 after 5 seconds. A unique create or update succeeded only when its value's partition primary was the leader. On 3- and 5-node clusters, 9 and 6 of 30 creates with distinct values succeeded; now all 30 do, also after the leader is killed and after a follower restarts. When every node creates the same value at once, each of 10 values now ends up with exactly one record and the other nodes get 409; before, 7 of 10 values ended up with no record at all. The intermittent `mqdb dev test` constraints failure ("Create first product (SKU-001) via Node 1") was this bug.

## 2026-10-21 — mqdb-cluster 0.4.29, mqdb-cli 0.8.57

### Fixed

- **Cluster nodes apply JSON writes sent without a response topic** (#196). A node dropped any JSON create, update or delete that had no response topic, while agent mode applied it and only skipped the reply. The publisher still got a successful PUBACK, so nothing told it the write was lost. On 3- and 5-node clusters, updates, creates and deletes published without a response topic through every node were applied 0 times out of 15 and 25; now all of them are. A forwarded write keeps no pending vault decrypt when no reply will come back, and a node never publishes a reply to an empty topic.

## 2026-10-19 — mqdb-agent 0.8.38, mqdb-cluster 0.4.28, mqdb-cli 0.8.56

### Security

- **Client ids starting with `mqdb-` are reserved for MQDB's own clients** (#198). Any authenticated user could connect as `mqdb-forward-...` and publish change events that the cluster delivered to subscribers, or connect as `mqdb-admin-{node}`. Now, when authentication is configured, a connect with an `mqdb-` client id is refused with `Client Identifier not valid` unless it logs in as the internal service account. This applies to password, SCRAM and JWT logins. The CLI's `mqdb-cli-` ids are not reserved, so released CLIs keep working. On 3- and 5-node clusters, a forged event from `mqdb-forward-bob` no longer reaches any subscriber, and connecting as `mqdb-admin-1` is refused.
- **Scoped event topics are read-only** (#198). With `--event-scope {entity}=...`, any user could publish to `$DB/{entity}/{value}/events/...` and `$DB/{entity}/{value}/{other}/events/...`; in agent mode subscribers received those messages as change events. Only the service may publish there now, in agent and cluster mode.

### Fixed

- **`mqdb watch` on a cluster receives events committed on other nodes.** The cluster treated every client id starting with `mqdb-`, including the CLI's, as internal and never routed its subscriptions to other nodes. A watch on node3 of a 3-node cluster received 4 of 20 creates made through node1, and on node5 of a 5-node cluster 5 of 20; now it receives all 20. CLI clients still stay out of the presence feed.
- Cluster nodes now apply change-only delivery to scoped event topics, as agent mode already did.

## 2026-10-19 — mqdb-cluster 0.4.27, mqdb-cli 0.8.55

### Fixed

- **Cluster change events reach subscribers** (#195). A node published each change event through its internal admin client on `$DB/{entity}/events/...`, and its own publish handler took every `$DB/` topic for a database request, so no subscriber on any node ever received one. On 3- and 5-node clusters with a watcher on every node, the previous release delivered 0 events for creates, updates and deletes made through any node. Now every watcher receives every event, in commit order per record. In the same test, 2000 updates to one record arrived on every node with none out of order, and scoped entities (`--event-scope`) arrived 30 of 30 records in order.
- How it works now: the node that commits the write delivers the event straight into its broker router, and sends it to every node with a matching subscriber, together with its user properties (`x-origin-client-id`) and an order key for the record. Each node delivers events through the per-topic lanes from 0.4.26, choosing the lane by record, so one record's created, updated and deleted events stay in order even on scoped topics. Events replayed from the outbox at startup take the same path.
- **Subscriptions such as `$DB/x/events/#` match on other nodes.** The cluster's wildcard index never matched a topic starting with `$`, so a node never forwarded any `$` topic to wildcard subscribers on other nodes. Now only filters whose first level is a wildcard (`#`, `+/...`) skip `$` topics, as MQTT requires.
- `ForwardedPublish` now carries user properties and an order key after its target list. Older nodes ignore those bytes and still decode the message. It also no longer corrupts the message when more than 255 targets are on one node, or a target client id is longer than 255 bytes; those targets are left out of the list, which the receiving node does not use.

### Added

- `mqdb dev test --events`: a watcher on every node must receive the created, updated and deleted events of a record written through each node, in order.

### Known limitations

- Writes executed on the primary for a request from another node publish their events without `client_id`, `x-origin-client-id` or the `--event-scope` topic (#199).
- Event order is kept per record while the record's primary stays the same, not across a failover.

## 2026-10-19 — mqdb-cluster 0.4.26, mqdb-cli 0.8.54

### Fixed

- **Messages on one topic reach subscribers on other nodes in order** (#190). A node delivered each publish forwarded from another node in its own task, so messages from one publisher on one topic could reach that node's subscribers in any order; subscribers on the publisher's own node were not affected. With 2000 messages published back to back from node1 at QoS 0 and 1, every subscriber on another node of a 3-node cluster saw 583 to 617 messages arrive after a later one, and 297 to 442 on a 5-node cluster. Now each subscriber receives them in publish order.
- How it works now: a node hands each forwarded publish to one of 32 delivery lanes chosen by its topic. A lane delivers one message at a time, so a topic keeps its order, while different topics are delivered in parallel.

## 2026-10-17 — mqdb-cluster 0.4.25, mqdb-cli 0.8.53

### Fixed

- **Cluster publishes are no longer delivered over and over** (#176). A publish forwarded to another node was republished there through the node's internal `mqdb-admin` client, so that node routed it again and forwarded it back to every node with a matching subscriber. One message from a client, or one will, then circulated between nodes for as long as its subscribers stayed connected. Measured on 3- and 5-node clusters with one subscriber per node and 20 publishes from each node, the previous release delivered from a few hundred to over a million copies per subscriber and never delivered up to 90% of the distinct messages, at every QoS; a will was delivered up to 713,000 times, or not at all. Now each subscriber receives each message once, at QoS 0, 1 and 2, and a non-retained will once.
- How it works now: a forwarded publish goes straight into the receiving node's broker router, which delivers it to that node's subscribers without passing through the node's publish handler, so it is not forwarded again. The deprecated MQTT bridge transport already republished through its own `mqdb-forward` client, which the handler skips, and is unchanged.

### Changed

- **`mqdb-wasm` is published to npm again**, by the release workflow through npm trusted publishing instead of by hand. The npm package was last updated at 0.3.3; this release publishes 0.3.6, the version already on crates.io.

### Known limitations

- A retained message published on one node can reach a live subscriber twice on a node that holds the topic's primary or replica: once as the forwarded publish and once when the retained sync writes it into that node's broker, which also delivers it to current subscribers. mqtt5 has no way to store a retained message without delivering it (#192).

## 2026-10-15 — mqdb-agent 0.8.37, mqdb-cluster 0.4.24, mqdb-vault 0.1.8, mqdb-cli 0.8.52

### Fixed

- **An ACL that names only application users no longer stops the agent.** The internal service user (`mqdb-internal-<uuid>`) was authorized through the ACL like any other user. Its name is random, so an ACL could grant it only with a `user *` rule, which also grants every other user. Without one, mqtt5's ACL denied the internal clients, starting with the request handler's `$DB/#` subscribe, and since 0.8.31 `MqdbAgent::start` failed because the ready signal never came. The service user now bypasses the ACL (topic protection already let it through); every other user is still checked against it. This applies to agent and cluster nodes, and to `mqdb agent start --passwd ... --acl ...`. An ACL that keeps its `user * topic $DB/# ...` line behaves as before.

### Changed

- **mqtt5 updated to 0.48.1** (mqtt5-protocol 0.16.1). No source changes were needed. What it brings to MQDB:
  - **Maximum packet size counts the whole packet** (MQTT 5 §3.1.2.26). The broker's 10 MiB limit counted only the remaining length on TCP, TLS and the QUIC control stream; a packet up to 5 bytes over it is now refused and closes the connection.
  - **QUIC:** the limit is now also enforced on client data streams and datagrams, so a client can no longer make the broker buffer a packet larger than it. An unsupported client stream is refused on its own instead of closing the connection, and discarding a flow removes its subscriptions.
  - **WebSocket client:** headers, subprotocols, user agent and TLS settings on a `WebSocketConfig` now reach the wire. MQDB's internal clients connect over TCP and are not affected; the WebSocket listener is unchanged.

## 2026-10-15 — mqdb-agent 0.8.36, mqdb-cluster 0.4.23, mqdb-cli 0.8.51

### Added

- **Retained message limits** (#174), both off (`0`) by default. A refused publish gets `Quota exceeded` at QoS 1 and 2, is dropped at QoS 0, and is neither stored nor delivered.
  - `--max-retained-message-size` / `MQDB_MAX_RETAINED_MESSAGE_SIZE`, agent and cluster: the largest retained payload in bytes. Set the same value on every cluster node.
  - `--max-retained-messages` / `MQDB_MAX_RETAINED_MESSAGES`, agent only: once this many retained messages are stored, retained publishes to new topics are refused. Replacing or clearing an existing topic is always accepted. The count includes the broker's own 15 `$SYS/broker/...` topics, presence and Sparkplug certificates. The agent logs a warning at startup when the limit is 15 or lower; a cluster node logs a warning when `MQDB_MAX_RETAINED_MESSAGES` is set to a non-zero value, and ignores it. Both are `warn` level, so they show only with `RUST_LOG=warn` or more verbose.
  - Agent presence, and on the QUIC transport (the default) a cluster node's internal retained writes (presence, retained sync between nodes, retained delivery to new subscribers), go straight into the broker's router, so the limits never drop them.
  - A non-retained Sparkplug birth larger than `--max-retained-message-size` is still delivered, but its certificate is cleared instead of stored. `CertificateStore::with_max_payload_size` sets the limit.

### Changed

- Agent presence is written straight into the broker's router instead of through the internal `mqdb-presence-publisher` client, so presence is always stored, even at the retained message limit.

### Known limitations

- Retained wills are not checked against either limit, because mqtt5 publishes wills without the check (LabOverWire/mqtt-lib#227).
- Presence is not limited by `--max-retained-messages`: each client id keeps a retained presence topic, so with `--presence` the store can grow past the limit and leave no room for client retained topics.
- Cluster mode has no count limit yet; this will be done with #172.

## 2026-10-12 — mqdb-cluster 0.4.22, mqdb-cli 0.8.50

### Fixed

- **Cluster retained messages: a clear no longer loops between nodes, and quick successive changes are no longer lost.** Measured against the previous release on 3- and 5-node clusters:
  - Clearing a handful of retained topics set off 2.3–4.3 million retained events in 30 seconds as the clear bounced between the topic's primary and replica. Live subscribers received up to 170,000 empty retained messages, the local publish queue filled up, and a node could keep running for minutes after being told to stop. Now a clear is applied once.
  - A retained change arriving on a node within 5 seconds of the previous one for the same topic was skipped, so brokers kept the old value. Publishing a retained topic twice within a second left every node of the cluster with at least one wrong value; now every node returns the latest.
  - Cause: each node built two event handlers, and the record of retained writes the node had made itself was kept by one while the broker's retained callback read the other. Clears were never recorded at all.
- How it works now: a replicated retained write queues a refresh of the topic. The node's local publish loop applies refreshes one at a time, reads the retained store at that moment, skips the write if the broker already holds the value, and otherwise records exactly what it writes, so the broker's callback recognises its own write and does not replicate it again. A client change also queues a refresh, so the broker follows the store's order. The design is checked in `specs/ClusterRetainedSync.tla`.

### Changed

- Retained writes from other nodes, and remote retained messages fetched for a new subscriber, go straight into the broker's router instead of through the node's `mqdb-admin` client. They are no longer forwarded again to subscribers on other nodes, which already received the original.
- The deprecated MQTT bridge transport (`mqtt-bridge` feature) does not support the refresh and logs a warning instead.

### Known limitations

- A node that holds neither the primary nor the replica of a topic keeps the copy it fetched for a local subscriber after the topic is cleared or changed elsewhere (#172).

## 2026-10-10 — mqdb-agent 0.8.35, mqdb-cli 0.8.49

### Added

- **Sparkplug Aware MQTT server, agent mode** (`--sparkplug-aware`, `MQDB_SPARKPLUG_AWARE`, off by default). The agent stores the latest NBIRTH and DBIRTH from each Sparkplug edge node and device. It republishes them, retained at QoS 1, on `$sparkplug/certificates/spBv1.0/<group>/NBIRTH/<edge>` and `.../DBIRTH/<edge>/<device>`, as the Sparkplug 3.0 "Aware" profile requires.
  - The broker stores each certificate itself, in order, before the birth is delivered. No internal client or queue is involved, so an ACL cannot block it.
  - A new NBIRTH clears that edge's stored DBIRTH certificates, so devices missing from the latest birth sequence lose theirs. The clear is the standard MQTT retained delete, so live certificate subscribers receive a zero-length message on that topic.
  - Births are still delivered as published. Data, death and STATE messages are not stored.
  - The optional rewrite of NDEATH timestamps is not implemented.
- **While `--sparkplug-aware` is on, no client may publish to `$sparkplug/...`**, admins and the internal service included, so certificates cannot be forged. With the flag off, `$sparkplug/` behaves like any other topic.

### Known limitations

- A QoS 2 birth is stored when the broker receives it, before the QoS 2 handshake completes. Sparkplug requires births at QoS 0, so only non-compliant edges are affected.
- A DBIRTH from an edge's previous connection that is handled after its new NBIRTH survives the clear. Telling them apart would need the `bdSeq` metric from the protobuf payload.
- Certificates stay stored when the agent restarts without `--sparkplug-aware`, and clients can then overwrite them like any topic. Clear one with an empty retained publish.
- Cluster mode does not offer `--sparkplug-aware` yet (#172). Retained messages in cluster mode are not kept consistent across nodes: after an update, other nodes can keep serving the old value, and a node that fetched a retained message from another node can deliver it without the retain flag. Certificates would inherit that.
- MQTT 3.1.1 subscribers receive retained messages, certificates included, with MQTT 5 properties in the payload until mqtt5 fixes LabOverWire/mqtt-lib#213. MQTT 5 subscribers are not affected.

## 2026-10-09 — mqdb-agent 0.8.34, mqdb-cluster 0.4.21, mqdb-vault 0.1.7, mqdb-cli 0.8.48

### Changed

- **mqtt5 updated to 0.47.2** (mqtt5-protocol 0.16). No source changes were needed for the update itself. What it brings to MQDB:
  - **Storage directory lock:** mqtt5 now locks its storage directory. This changes nothing for MQDB: a second agent on the same `--db` was already refused by MQDB's own database lock (`Storage(Locked)`).
  - **Shutdown:** graceful shutdown waits for connection handlers to finish writing session state.
  - **QUIC connections:** a malformed packet now closes the whole QUIC connection, as it does over TCP.
  - **Offline queue:** the client's offline queue is bounded at 1,000 messages or 64 MiB.
  - **Connect events:** `clean_start` reports the flag the client sent; see Fixed.

### Fixed

- **Cluster: a client that reconnects to the same node is reachable from other nodes again.** When the node already held the client's session record, the connect handler returned early, so the record still said disconnected and no client location was published. Publishes from other nodes then had nowhere to go. Connect now updates the existing record and always publishes the location. On mqtt5 0.45 this was mostly hidden, because a first connect was reported as clean and its record was deleted at disconnect. With 0.47 reporting the real flag, a client reconnecting with `clean_start=0` stopped receiving cross-node publishes.
- **Cluster: whether a disconnect clears a client's subscriptions now follows its session expiry.** The handler used the clean start flag, which on mqtt5 0.45 meant "no session was resumed". A client with a persistent session therefore lost its cluster-wide subscriptions at its first disconnect. When it resumed the session on the same node without resubscribing, as MQTT 5 allows, it received nothing published on other nodes. Subscriptions are now cleared at disconnect only when the session expiry is 0.
- **Cluster: the disconnect of a connection that was taken over no longer removes the new connection's location and subscriptions**, when the new connection's connect was handled first. Connections are now counted on every node, not only with `--presence`.

## 2026-10-08 — mqdb-agent 0.8.33, mqdb-cli 0.8.47

### Security

- **Agent mode no longer executes its own responses as requests** (#164). The internal handler subscribes to `$DB/#`, so a response published to a `$DB/` request topic was executed with the internal service account, bypassing ownership and the client's ACL. The handler now ignores messages from its own response publisher, identified by the broker-stamped client ID and service username together. Cluster mode was not affected.
- **Agent mode refuses requests whose response topic the sender may not publish to.** Responses were published by the internal service account to whatever response topic the client named, including topics the client could not publish to. The handler now checks the response topic against the sender's publish permissions (topic protection and ACL) and drops the request with a warning if it is not allowed. Behaviour change: with an ACL, a client must have publish permission on its response topic, not only subscribe permission.

### Fixed

- **The internal handler no longer logs `Invalid $DB topic format` for messages that are not requests**: its own responses, such as those to `$DB/clients/<client-id>/<request-id>`, and `$DB/_verify/` notifications. Malformed request topics still log the warning.
- **A request dropped because the internal handler's queue is full is now logged** with its topic, instead of being discarded silently.

## 2026-10-08 — mqdb-cli 0.8.46

### Security

- **rustls updated to 0.23.45** (GHSA-2mjx-qc3c-rqvc: TLS 1.3 handshake messages were accepted across encryption level boundaries). rustls handles TLS and QUIC for client connections and the cluster transport, using the `ring` crypto provider. The update also brings rustls-webpki 0.103.15, and aws-lc-rs 1.18.1, which is used only by the agent's HTTP client (reqwest).
- **xxhash-rust updated to 0.8.19** (GHSA-6g2r-675j-hx59: the safe xxh3 custom-secret API accepted a too-short secret in release builds). It is a dependency of the fjall storage engine.

## 2026-10-05 — mqdb-agent 0.8.32, mqdb-cluster 0.4.20, mqdb-cli 0.8.45

### Fixed

- **Nodes no longer rewrite the password file at startup** (#160). With `--passwd`, every agent and cluster node read the file, appended a new `mqdb-internal-<uuid>` service user and wrote the whole file back. Nodes sharing one file, as `mqdb dev start-cluster` does, could read it mid-write and write back only their own user, removing `admin` and the other nodes' service users; a read error replaced the file with a single service user; and the file grew by one user on every start. The service user is now registered in memory with the node's password provider, and the operator's file is never written. Because the node no longer writes the file, `--passwd` must now point to an existing file; a missing file makes startup fail instead of creating one.

## 2026-10-04 — mqdb-agent 0.8.31, mqdb-cli 0.8.44

### Fixed

- **Writes made right after an agent becomes ready now publish their change events** (#162). The event publisher subscribed to the database's change-event channel only after a 200 ms sleep and its MQTT connect, while `MqdbAgent::start` already reported ready, so a write in the first ~100 ms after ready was stored but its change event was dropped silently. The publisher now subscribes when it is spawned, waits for the broker to accept connections instead of sleeping, and `ready` is sent only once it is connected. With `mqdb agent start`, a write sent as soon as `$DB/_health` reported ready now produces its event in 10/10 fresh starts (0/10 before).
- **An agent started with `MqdbAgent::start` and shut down before its broker became ready now stops.** The internal handler, event, presence and HTTP OAuth clients slept for a fixed time and then connected without listening for shutdown, so the returned task never finished. They now wait for the broker's ready signal or shutdown, whichever comes first.
- **The event publisher no longer stops for good when it falls behind.** A burst of writes larger than the change-event channel made it exit its loop, so the agent published no further change events until restart. It now logs how many events were skipped and continues.

## 2026-10-04 — mqdb-cluster 0.4.19, mqdb-cli 0.8.43

### Fixed

- **A Raft storage failure now stops the node** (#163). Errors from persisting the current term, the vote and the leader's own log entries were ignored, so a node whose disk failed kept voting and leading on state that was not durable: after a restart it could vote twice in one term or lose a committed entry it had counted toward the quorum. The node now refuses the action that needed the write (no vote reply, no RequestVote, no proposal), stops all Raft activity, shuts down, and `mqdb cluster start` exits with an error naming the failure. Verified by removing a running node's disk: it exits with code 1 at the next term change, where it previously kept running.

## 2026-10-04 — mqdb-cluster 0.4.18, mqdb-cli 0.8.42

### Fixed

- **A node that joins after the Raft log was compacted now receives the partition map** (#159). The leader keeps the last 1000 log entries and had no way to send older state, so a joining node got entries it could not attach, dropped them while reporting success, and never applied a Raft command. Its partition map came only from heartbeats, leaving some partitions without a primary on that node. The leader now sends an `InstallSnapshot` message (the applied partition map, cluster members, and the index and term it covers) when a follower needs an entry it no longer holds. The follower installs it only if it is newer than its commit index and only once it is persisted. If the follower already holds the entry the snapshot ends at, it keeps the entries after it. A restarted node loads the snapshot before replaying later entries.
- **Followers reject AppendEntries that do not attach to their log** instead of dropping the entries and reporting success.
- **Followers persist only the entries they accept, and acknowledge them only once they are persisted**; an overwritten conflicting suffix is removed from disk. Before, every received entry was written before it was checked, so a restarted node could load entries it had rejected.
- **A follower acknowledges only the entries an AppendEntries request covered.** The reply used to report the follower's last log index, so leftover entries from an older term past the request could be counted toward a commit of different entries at the same indexes.
- **A persisted log is kept on startup only up to its first gap**, counting from the saved snapshot or from index 1, and the rest is removed with a warning. Earlier versions wrote entries they had rejected, so a node that hit #159 could hold a log with missing ranges; it now catches up from the leader instead of applying a partial history.

## 2026-10-03 — mqdb-cluster 0.4.17, mqdb-cli 0.8.41

### Fixed

- **Raft no longer elects two leaders in one term when nodes start with partial peer lists** (#155). Three defects combined:
  - A candidate that stepped down to a same-term leader cleared its vote and could vote again in that term. It now keeps its vote.
  - The election timer started already expired, so a joining node campaigned within about 100 ms of starting. The timer now starts on the first tick, with a per-node randomized first timeout so nodes started together do not all campaign together.
  - The 10-second startup grace for a node with no peers never applied, so that node elected itself at once with a quorum of one. Startup grace now applies.

  Measured on 5 nodes, starting each node with only lower-numbered peers: 16/16 fresh starts settle in 8–9 s with one leader, against 2/16 that never converged and a 64 s median before. On a full peer mesh the first election now waits one election timeout (3–5 s), so a fresh cluster settles in 11–14 s instead of 8–9 s.

### Notes

- Quorum is still computed over each node's own peer list, with no committed membership, so starting every node with the full peer list remains required (#157).

## 2026-10-01 — mqdb-agent 0.8.30, mqdb-cluster 0.4.16, mqdb-vault 0.1.6, mqdb-cli 0.8.40

### Changed

- **Upgraded `mqtt5` from 0.39.2 to 0.45.1** (and `mqtt5-protocol` from 0.15.0 to 0.15.2). No MQDB source changes were needed. The broker-side changes MQDB users will notice:
  - **Agent mode migrates its MQTT session storage on first start, one way.** `<db>/mqtt_storage` moves to storage format 2 (sessions in one append-only `sessions/sessions.log`), and older builds refuse a migrated directory. **Back up `<db>/mqtt_storage` before upgrading**; rolling back means restoring that backup. Verified upgrading a 0.39.2 data directory: records, the persistent session and a message queued while the client was offline all survive.
  - **Session expiry follows MQTT v5 §3.1.2.11.2.** An MQTT v5 CONNECT without a Session Expiry Interval now ends its session at disconnect, so a client that resumes with Clean Start 0 must send a non-zero Session Expiry Interval.
  - **MQDB's session expiry setting (1 hour) is now a maximum.** It was previously ignored. A client that asks for longer, or an MQTT v3.1.1 CleanSession=0 client, is granted 1 hour.

### Fixed

- **A timed-out send no longer corrupts the stream to a peer** (#143, #145). Inter-node sends wrote each frame with a timeout around `write_all`, which is not cancellation-safe: a timeout mid-frame left a partial length-prefixed frame on the stream, and every later frame to that peer was misread. Each peer connection now has a writer task that owns its send stream and writes whole frames with no timeout. Sends go through a bounded per-peer queue; when it is full the whole frame is dropped instead of truncated, and a slow peer no longer blocks a broadcast to the others.
- **Heartbeats and Raft traffic are no longer delayed or dropped behind bulk data** (#146, #147). Each peer has two queues: a control queue (256 frames: heartbeats, Raft, death and drain notices, partition updates), drained first, and the bulk queue (1024 frames) for everything else. A full bulk queue no longer drops control frames, which under sustained load could cause false node-death detection and election churn. Both queues still share one stream, so a control frame can wait behind the one bulk frame being written.
- **A peer whose connection dies is removed and re-dialled** (#146, #148). A dead connection used to stay in the peer map forever and was never re-dialled, so the peer stayed unreachable, and still counted as linked, until it happened to connect inbound. A failed write now removes the entry, guarded by a per-connection generation so a stale failure cannot remove a newer connection, and every 60 seconds each `--peers` peer the heartbeat reports as not alive is dialled again. The design is model-checked in `specs/ClusterRedial.tla`.
- **Peer re-dial is faster and cannot be stalled by one unreachable peer** (#149, #150). A re-dial now also runs when a node death is detected, so a peer that is back within the dead-detection window reconnects in about 15–17 seconds on a 5-node cluster instead of up to 75. Only peers the heartbeat reports as dead or unknown are re-dialled, so a briefly late but live peer is left alone, and dials run concurrently with a 5-second timeout each.
- **A node that missed a subscription broadcast no longer deletes the replicated subscription** (#141, #151). Subscription reconciliation trusted the local topic index, which is filled only by a one-hop broadcast. A node that held a client's replicated subscription record but missed the broadcast deleted the record, passed the loss on to later replicas, and never routed to that subscriber. The record is now the source of truth for clients whose session partition the node holds as primary or replica: reconciliation adds missing index entries from it and never changes it. Copies held by former owners are ignored. Exact response topics (`resp/…`) are skipped in reconciliation and in startup recovery, since they are never broadcast. The unused wildcard retry timer (`WildcardPendingStore`) is removed. Model: `specs/ClusterSubReconcile.tla`.

### Changed (dev tooling)

- **Dev clusters use a full peer mesh** (#156). `mqdb dev start-cluster` now defaults to the `full` topology, and the clusters started by the ownership, sharing and presence suites give every node every other node in `--peers`, which the cluster requires. The previous default, `partial`, started each node with only lower-numbered peers; on that topology a node that starts with no peers elects itself, two Raft leaders can be elected in one term, and partitions can keep moving for over a minute (#155). `partial` remains the default with `--no-quic` and can be selected explicitly.
- **`mqdb dev test` waits for the partition map to settle before writing** (#156). Readiness used to mean only that every node accepted a connection. The suites now wait until three consecutive polls show every node reporting the same partition map, with every partition assigned and every started node holding primaries. On a full mesh this takes 5–8 s on 5 nodes.

### Notes

- **`mqdb-cluster` API:** `WildcardPendingStore`, `PendingWildcard` and `WILDCARD_RECONCILIATION_INTERVAL_MS` are no longer exported, and `ReconciliationResult` replaces `subscriptions_added`/`subscriptions_removed` with `index_entries_restored`. `SubscriptionCache::reconcile` takes a `holds_partition` predicate.
- Still open from this release's cluster work: a node that holds no copy of a client's subscription record and misses the broadcast is never repaired (#140); subscription record writes are built from the handling node's local copy (#152); a record created just before its partition moves is missing on the new primary (#153); two Raft leaders can be elected in one term when nodes start without the full peer list (#155).
- The broker's `ClientConnectEvent.clean_start` now reports whether a session was resumed, not the CONNECT flag, so a client's first connect with Clean Start 0 is still reported as clean. Cluster mode uses that flag to decide whether to clear a client's subscriptions on disconnect; moving that decision to the granted session expiry is a follow-up.

## 2026-09-20 — mqdb-cluster 0.4.15, mqdb-cli 0.8.39

### Fixed

- **A cluster started from a single seed node no longer fails silently.** Inter-node messages travel over direct peer connections and are never relayed, so the cluster has always required a full peer mesh — but the README told users to start node 2 and node 3 each with only `--peers "1@..."`, which leaves node 2 and node 3 unable to reach each other. On such a cluster, cross-node publishes between them are dropped, and a read on one cannot see data whose partition primary is the other, with no error, warning or metric anywhere. The documentation now shows every node peering with all the others and states the requirement next to `--peers`.

### Added

- **Incomplete-mesh detection.** Each node compares the cluster members it knows about (from the partition map and voter gossip) against the peers it actually has a connection to, and logs a warning naming every unreachable node once a minute while the mesh is incomplete. `mqdb cluster status` reports the same as an `UNLINKED` line, and the status payload gained `known_members` and `unlinked_nodes`. Verified on a live 3-node hub-and-spoke cluster: the two spokes each name the other, the hub stays silent, and a full mesh produces no warning.

### Notes

- This makes the failure visible; it does not remove it. A node still cannot dial a peer it was not configured with, because nothing propagates node addresses — auto-dialing discovered nodes is a follow-up that needs addresses in the gossip.
- Detection covers a node that was **never linked**, which is the misconfiguration case. A link that dies in flight is not yet detected: a peer is never removed from the connection map when its stream fails, so it still counts as linked. Removing it safely needs a per-connection token (a reconnecting peer reuses the same node id and must not have its fresh connection dropped by the old one's cleanup), which belongs with the auto-dial and dial-retry work.

## 2026-09-19 — mqdb-agent 0.8.29, mqdb-cluster 0.4.14, mqdb-cli 0.8.38

### Added

- **Presence feed in cluster mode**, behind the same opt-in `--presence` / `MQDB_PRESENCE` flag as agent mode. Each node publishes a retained QoS 0 message to `$DB/_presence/{client_id}` on connect and disconnect for the clients attached to it, and broadcasts that message to its peers, which publish it locally. Every node that receives it ends up holding the retained set, so a janitor sees the current state immediately on subscribe. A node only honours presence it receives if it was itself started with `--presence`.
- **`mqdb dev test --presence`** — a multi-node E2E suite covering same-node presence, cross-node presence in both directions, retained state reaching a late janitor on a different node, and a client's attempt to forge a presence message being rejected.

### Notes

- Cross-node delivery deliberately uses a broadcast rather than the normal publish routing. `TopicTrie::match_topic` returns no matches for any `$`-prefixed topic, so a `$DB/_presence/#` subscriber can never be resolved as a remote target; routing would silently deliver nothing across nodes while appearing to work on a single node. `_presence` is also added to the `$DB/` pass-through list in the cluster publish handler so the message is delivered to subscribers instead of being taken for a database operation.
- A session takeover reports its disconnect after the replacing connection's connect, so the cluster tracks live connections per `client_id` and reports `disconnect` only when the last one closes, exactly as agent mode does. A client that reconnects to a *different* node is covered too: a node suppresses its `disconnect` when the cluster already shows that client connected elsewhere. Without both, a reconnecting holder would be retained as disconnected and could be reclaimed while still connected.
- **Presence reaches the nodes a node is peered with.** Like the existing wildcard and topic-subscription broadcasts, a presence broadcast is a single hop over the sender's peer connections and is not relayed, so cluster-wide delivery requires a full peer mesh — every node peered with every other. This is the cluster's existing assumption (cross-node pub/sub behaves the same way), not something specific to presence; every `mqdb dev start-cluster` topology forms a full mesh. A cluster where each node is seeded from only one other node will deliver presence to a subset of nodes.
- Presence is emitted by the node a client is attached to, so if that node dies, no `disconnect` is emitted and its clients stay retained as connected. Reclaiming those holds falls to the TTL backstop. The retained publish is also best-effort: under a connect storm it can be dropped, leaving a stale retained value.

## 2026-09-12 — mqdb-agent 0.8.28, mqdb-cli 0.8.37

### Added

- **Presence feed (agent mode), opt-in via `--presence` / `MQDB_PRESENCE`.** When enabled, the broker publishes a retained QoS 0 JSON message to `$DB/_presence/{client_id}` on every client connect and disconnect: `{client_id, user_id, event, unexpected, ts}`. `event` is `connect` or `disconnect`; `unexpected` distinguishes an abnormal drop from a clean DISCONNECT. This is the third primitive of on-disconnect hold reclaim (`docs/design/hold-reclaim.md`): a janitor subscribes to `$DB/_presence/#`, applies a grace period, and releases an abandoned hold with a version-guarded (`_expected_version`) delete. Unlike Last Will, presence fires on **both** clean and unexpected disconnects. Internal `mqdb-` clients never produce presence events, and the feed stays silent unless explicitly enabled.
- **`$DB/_presence/#` is a `ReadOnly` protected topic**, so a non-admin janitor may subscribe while no client — not even an admin — can publish to it and forge a presence message; only the internal service publisher can. Without this rule the `_`-prefixed topic would also have denied the janitor's subscribe outright.

### Notes

- Presence is a **hint**, not a ledger: messages may be dropped under load (the queue is bounded) and can be reordered across a flap, so `ts` is authoritative. The two directions are not equally benign — a dropped `disconnect` merely delays reclaim to the TTL backstop, whereas a dropped `connect` can leave a live client retained as disconnected. Correctness therefore still rests on the TTL backstop plus a returning holder re-asserting its hold; see the invariant model in `specs/AbandonedHoldReclaim.tla`.
- A session takeover (a client reconnecting with the same `client_id`) fires the displaced connection's disconnect *after* the new connection's connect, so presence tracks live connections per client and only reports `disconnect` when the last one closes. Without that, a reconnecting holder would be retained as disconnected and could be reclaimed while still connected.
- Because messages are retained, the broker keeps one retained message per distinct `client_id`, overwritten in place on each transition. That is bounded by the client population, but a deployment that uses a fresh random `client_id` for every session will accumulate retained entries — prefer stable client ids when enabling presence. Note that the `ReadOnly` rule also prevents operators from clearing an entry by publishing an empty payload; only the internal service publisher can overwrite one.
- Any authenticated subscriber may read the whole feed: it is not scoped per user, so every subscriber sees every `client_id`, `user_id` and connection timing. Enable `--presence` only where that is acceptable, and restrict `$DB/_presence/#` by ACL if subscribers are not all trusted.
- Client ids that cannot form a valid topic (those containing `+` or `#`) are skipped, and internal `mqdb-`-prefixed clients are excluded by client-id prefix, so a client naming itself `mqdb-…` simply omits itself from the feed and falls back to the TTL backstop.
- Cluster-mode presence is a follow-up. The cluster's wildcard matcher deliberately drops every `$`-prefixed topic (`cluster/topic_trie.rs`), so a `$DB/_presence/#` subscriber cannot be resolved as a cross-node target; cluster support will broadcast presence to all nodes for local delivery rather than relying on that routing.

## 2026-09-07 — mqdb-agent 0.8.27, mqdb-cluster 0.4.13, mqdb-vault 0.1.5, mqdb-cli 0.8.36

### Changed

- **Upgraded `mqtt5` from a git dependency (`0.35.1`) to the published crate `0.39.2`** (pulling `mqtt5-protocol 0.15.0`), and removed the `[patch.crates-io]` git override so all builds resolve mqtt5 from crates.io. The upgrade is API-compatible for everything MQDB uses (client, broker config/auth/events/bridge/acl, message types) — no source changes were needed. `mqtt5 0.39` adds `user_id` to the broker's client connect/disconnect events, which the upcoming presence feed depends on.
- **Pinned the Rust toolchain to 1.98.0** via `rust-toolchain.toml`, matching the mqtt5 library, and changed CI from `dtolnay/rust-toolchain@stable` to `@1.98.0` so local, CI, and the upstream library build on the same compiler. This removes the local-vs-CI clippy skew that previously let a lint pass locally and fail in CI.

## 2026-09-05 — mqdb-core 0.7.12, mqdb-agent 0.8.26, mqdb-cluster 0.4.12, mqdb-vault 0.1.4, mqdb-wasm 0.3.6

### Added

- **Client-facing compare-and-set on update and delete.** A write may now carry a reserved `_expected_version` in its payload; the server rejects the operation if the row's current `_version` differs from it. This is the second primitive of on-disconnect hold reclaim (`docs/design/hold-reclaim.md`): a janitor reclaims an abandoned hold with `delete` guarded on the version it last observed, so a holder that renewed in the meantime is never clobbered. The check is **terminal** — it fails with `PreconditionFailed` (transport code 412), which the write-retry loops treat as non-retryable, distinct from an optimistic-concurrency `Conflict` that is retried. Enforced identically in agent mode (`update_with_expected`/`delete_with_expected`) and in both cluster write paths (client-dispatched local-primary and forwarded). Omitting `_expected_version` leaves behavior unchanged.

### Notes

- `_expected_version` is stripped from the payload before validation and storage, so it never persists as a field. Embedded (WASM) mode ignores it (no versioned write path).

### Fixed

- **TTL cleanup now routes through the replicated delete path (cluster mode).** The cluster TTL sweep removed expired rows with a raw in-memory `entities.remove` — it never released the row's unique-constraint guards (so an expired `unique` value became permanently unclaimable), emitted no change event (so watchers and cross-node subscribers never learned of the deletion), and did not replicate (each node independently mutated its own copy). The sweep now reaps each expired row this node is the data-partition **primary** for through the same path as a normal delete (`db_delete_prepare` + `db_commit` + `release_unique_for_deleted_record` + change event, plus resource-grant clearing), so the delete releases guards, emits a change event, and replicates to the replicas. Runs under the controller write lock so the scan and the deletes are atomic with respect to other controller messages. Companion to the agent-mode fix in 0.8.25; part of on-disconnect hold reclaim (`docs/design/hold-reclaim.md`). FK cascade on TTL expiry remains a follow-up (holds are leaf entities).

## 2026-09-01 — mqdb-agent 0.8.25

### Fixed

- **TTL cleanup now releases unique guards and is version-guarded (agent mode).** The TTL sweep deleted expired rows with a bare `batch.remove` — it never released the row's unique-constraint guards, so a row with a `unique` field that expired left its guard behind and the value became **permanently unclaimable** (a new create for that value kept hitting the stale guard); and it carried no precondition, so a row renewed between the sweep's scan and its commit was deleted on the stale snapshot (**silent data loss**). The sweep now mirrors the normal delete: `expect_value` on the exact scanned bytes plus `release_unique_guards`, per row (each expired row is reaped in its own batch, so one concurrently-renewed row no longer aborts the rest). Groundwork for on-disconnect hold reclaim (`docs/design/hold-reclaim.md`); the race and the reclaim invariant are model-checked in `specs/AbandonedHoldReclaim.tla`.

### Added

- **Cluster identity/OAuth-mode grantee resolution for diagram sharing.** When the cluster runs with an OAuth identity key, sharing to an email now works cross-node, matching agent mode. On a `share`/`unshare`, the email is lowercased and blind-indexed into `grantee_key`, and for a share the email is also stored encrypted in `grantee_email`. A share resolves the email to its canonical identity id so the grant matches the signed-in grantee: the resource-entry node first checks its local `_identity_links`, and on a miss fans out a filtered `_identity_links` scatter to the other primaries, then writes the grant to the resolved canonical id (or as a pending grant when the email is not yet registered). `shares` listings decrypt `grantee_email` on the primary before returning. Password/username-mode sharing (no identity key) is unchanged and still routed verbatim.
- **Resurrection guard for a revoked grant.** Because email resolution is asynchronous, an `unshare` issued while a share is still resolving could otherwise be undone when the resolution completes and writes the grant. An `unshare` now invalidates any in-flight resolution for the same `(resource, grantee)` on the node holding it, and a completing resolution that was invalidated writes nothing. Invalidation is authorized (the share's issuer, an admin, or the resource owner when co-located) so a non-owner cannot cancel someone else's in-flight share. The race and the guard are model-checked in `specs/ShareResolveRace.tla` (the unguarded model violates a no-resurrection invariant; the guarded model holds).

### Notes

- Every node in an OAuth-mode cluster must be started with the **same** identity key (`MQDB_IDENTITY_KEY` / `--identity-key-file`); otherwise blind indexes and encrypted fields differ per node and resolution cannot match across partitions. A start-time guard for a divergent/generated key, and the live multi-node email-path E2E, are follow-ups. The pending-grant sign-in sweep and cross-partition cascade remain tracked in #122.
- The resurrection guard is enforced on the node holding the in-flight resolution, which is the same node a single owner's share and unshare both arrive on. An owner who issues the share and the unshare on two different nodes within the same resolution window is a narrower residual, in the same bounded-transient class as the documented failover access window.
- Known follow-ups tracked in #122: identity resolution currently runs before the primary-side owner/admin check, so a non-owner's `share` can trigger one `_identity_links` scatter before the write is rejected (bounded, authenticated, identity-mode only) — the durable fix is to authorize on the resource primary before resolving; a transient window with no alive peers writes an under-resolved pending grant (healed by the pending-grant sweep); and the scatter `request_id` reuses the existing wall-clock scheme shared with list scatters.

## 2026-08-28 — mqdb-cli 0.8.35

### Added

- **`mqdb dev test --sharing`** — a multi-node E2E suite for diagram sharing, modeled on the ownership runner. It spins up an authenticated, ownership-configured cluster and drives the `mqdb share/unshare/shares/shared` commands across nodes: view/edit grant grading, cross-node reads/updates (grantee connected to a node other than the resource primary), `shared` returning hydrated resources across the multi-node scatter, and revocation.

### Fixed

- **`mqdb dev test --ownership`/`--sharing` clusters now pass `--quic-ca`**, so inter-node mTLS forms and cross-node request forwarding works. The ownership suite never exercised cross-node ops, so the missing CA went unnoticed. The ownership suite's create-id parse was also corrected (`data.id`, not top-level `id`).

## 2026-08-27 — mqdb-cli 0.8.34

### Added

- **`mqdb share`, `unshare`, `shares`, and `shared` commands.** Diagram/resource sharing was previously reachable only by hand-publishing to the `$DB/{entity}/{id}/share` MQTT topics; there was no CLI surface for it. `mqdb share <entity> <id> <grantee> [--permission view|edit] [--no-cascade]` grants access, `mqdb unshare <entity> <id> <grantee>` revokes it, `mqdb shares <entity> <id>` lists the grants on a record you own, and `mqdb shared <entity>` lists records others have shared with you.

## 2026-08-26 — mqdb-cli 0.8.33, mqdb-cluster 0.4.9

### Fixed

- **Cluster `$DB/{entity}/shared` now returns the shared resource records, not raw grant rows** (parity with agent mode's `list_shared_with`). Each resource primary hydrates the co-located resource for every matching grant before returning it — the grant for a resource lives on the resource's own partition, so the hydration is a local read on the node that already holds the grant. Applies on both the single-node and the cross-partition scatter path. Vault-encrypted fields of a shared resource are returned as stored (ciphertext), matching agent mode: vault uses per-user keys, so a grantee cannot decrypt fields sealed under the resource owner's key.

## 2026-08-24 — mqdb-cli 0.8.32, mqdb-agent 0.8.24

### Fixed

- **Clippy now passes under the CI toolchain.** A Rust toolchain update surfaced `clippy::result_large_err` on three HTTP OAuth handlers that return an `HttpResponse` in the `Err` position; the `Err` variant is now boxed (`Box<HttpResponse>`), matching the pattern already used elsewhere in the module. The `cargo make clippy` task's native pass now runs `--all-features -D warnings` to match the CI clippy command exactly, so this class of failure is caught locally instead of only in CI.

## 2026-08-24 — mqdb-cli 0.8.31, mqdb-core 0.7.11, mqdb-agent 0.8.23

### Fixed

- **`$DB/_sub` control operations now verify subscription ownership.** Since `$DB/_sub/#` is publishable by any authenticated non-admin, a user who learned another user's `sub_id` could `unsubscribe` (cancel) or `heartbeat` it — cancelling another user's subscription or interfering with its consumer-group membership. Subscriptions now record the creating user as their owner. A caller who is neither the owner nor an admin is treated as if the subscription does not exist: `unsubscribe` is a no-op success and `heartbeat` returns not-found — identical to acting on an unknown id, so a caller cannot probe for another user's subscriptions. Ownerless subscriptions (e.g. anonymous / dev-insecure mode) remain unrestricted.

## 2026-08-16 — mqdb-cli 0.8.30, mqdb-core 0.7.10, mqdb-agent 0.8.22

### Fixed

- **`add_index` no longer leaves an index silently incomplete after a crash mid-backfill.** The index definition was persisted and committed to disk *before* the loop that backfills existing rows' entries. A crash between the two left the field advertised as indexed on restart while pre-existing rows had no entries, so an index-backed lookup returned silently incomplete results (a wrong-answer bug). The definition is now committed to disk **last**, after the backfill completes; the field is still advertised in-memory during the backfill (the reindex loop reads the live field set), and if anything fails before the definition is durably persisted the in-memory registry is rolled back to its prior state. A crash mid-backfill now leaves the field un-advertised on restart — a correct full-scan fallback instead of incomplete index results — while preserving the existing guarantee that a failed `add_index` leaves the registry and disk consistent.
- **Concurrent `add_index` calls on the same entity can no longer leave the in-memory registry and the on-disk definition disagreeing.** Moving the definition commit after the backfill widened the window in which the definition mutation and its persist were no longer a single locked step, so two concurrent adds (or an add racing another add's rollback) could end with memory and disk advertising different field sets. `add_index` now serializes the whole operation under a per-database admin lock, restoring the atomicity the pre-refactor single-lock hold provided. The interleaving and the fix were checked with a TLA+ model (`specs/AddIndexConcurrency.tla`).

## 2026-08-14 — mqdb-cli 0.8.29, mqdb-agent 0.8.21

### Fixed

- **The resource owner is now notified when someone else unshares a grant the owner created themselves (scoped events, agent mode).** Owner notification for `_shares` events suppressed the owner whenever the grant's stored `granted_by` was the owner — but on the unshare path `granted_by` is the grant's original creator, not the actor performing the unshare. So if an owner shared their own resource and an admin later revoked that grant, the owner was not told. The suppression now keys off the actual actor: the request sender is threaded through the unshare/delete path (`share_revoke` → `clear_grant` → `delete_grants` → `delete` → `event_recipients`) and the owner is skipped only when the owner is the one performing the change. The create path is unchanged (there the actor is the grant creator). This also corrects the reverse case (an owner revoking an admin-created grant is no longer needlessly self-notified). Cluster mode shares a separate data path and is tracked under the cluster-sharing follow-up.

## 2026-08-12 — mqdb-cli 0.8.28, mqdb-cluster 0.4.8

### Added

- **Diagram sharing now works in cluster mode for password/username-mode deployments.** The cluster runs a separate data path from the agent, so the share API (`$DB/{e}/{id}/share|unshare|shares`, `$DB/{e}/shared`) had no effect there. Grants are now stored as a partitioned `_shares` entity **co-located with the resource** (a grant for `(entity, id)` is written on the resource's partition), so access checks scan only the local partition. Read requires a `view` grant, update requires `edit`, and delete stays owner-only; a resource delete clears its grants; direct CRUD on `_shares` is rejected; `share` is owner/admin-only. Cascade shares walk the self-reference closure held on the resource's primary. To avoid honoring a revoked grant from a stale replica, a share-gated access check is always resolved on the resource's **primary** (a revoked grant may still be honored within replication lag across a primary failover — a bounded, documented window). Identity/OAuth-mode grantee resolution, the pending-grant sign-in sweep, cross-partition cascade, and full `shared`-response resource hydration are not yet included (tracked as a follow-up).

## 2026-08-03 — mqdb-cli 0.8.27, mqdb-core 0.7.9, mqdb-agent 0.8.20

### Added

- **Sharing a resource with an unregistered email now stores a pending grant instead of returning 404 (agent mode, identity deployments).** Diagram sharing previously resolved a grantee email to a canonical id only for already-registered users. A share is now keyed by a stable `grantee_key` separate from the resolved `grantee` (the canonical id, or `null` while pending). A grant to an unregistered email is stored with `grantee = null`, which matches no one, so the grant is inert until the recipient first signs in. On that first verified sign-in, `_shares` is swept by `grantee_key` and each pending grant's `grantee` is filled with the new canonical id, granting access without re-sharing. Pending grants can be re-shared (updated in place) and revoked before they are filled, and cascade shares create pending rows across the whole reference closure that a single sign-in sweep fills together. Password-mode deployments are unaffected (grantee equals grantee_key and grants are active immediately).
- **Grantee emails are no longer stored in plaintext in `_shares` (identity mode).** `grantee_key` holds a blind index of the lowercased email (matching the identity subsystem's `email_hash` pattern), and the email itself is retained only encrypted in `grantee_email`, decrypted on the fly when the owner lists a resource's grants. Nothing persists the grantee email in the clear. `_shares` change events therefore carry the opaque `grantee_key` and the encrypted `grantee_email`; the plaintext email appears only in the owner's `shares` listing response.
- **Re-sharing no longer leaves a duplicate `_shares` row or a stale higher-level grant.** A re-share clears the grant under every known key (the current key and any resolved canonical id) before writing, so a grant created under an older key shape is replaced in place. Previously a re-share could leave a second row whose higher permission won the effective level, silently defeating a demotion.
- The sign-in sweep runs only in agent mode; over the cluster/MQTT DB path it logs a warning and is a no-op (cluster parity is tracked in #75).

## 2026-08-02 — mqdb-cli 0.8.26, mqdb-agent 0.8.19

### Fixed

- **A resource owner is notified when an admin shares or unshares their resource (scoped events).** Share/unshare already delivered a `_shares` event to the affected grantee's `$DB/u/{grantee}/events/#` namespace, but the resource owner was not told when someone else (e.g. an admin acting on their behalf) changed their resource's share set. `event_recipients` now also routes a `_shares` event to the resource owner, skipping the owner when they performed the share themselves (no self-notification for the ordinary owner-initiated flow).

## 2026-08-01 — mqdb-cli 0.8.25, mqdb-core 0.7.8, mqdb-agent 0.8.18

### Fixed

- **Indexing a second field on an entity no longer de-registers the first (agent mode).** `IndexManager::add_index` replaced an entity's index definition instead of merging it, and the agent persisted only the newly-added fields. So registering a second indexed/unique field on the same entity (e.g. a `email` unique constraint followed by a `username` unique constraint) silently dropped the first field from the index registry: its `idx/{entity}/{field}/…` entries were orphaned, equality/range filters on it quietly fell back to full scans, and rows created afterward were never indexed on it. `add_index` now merges fields into the existing definition (an entity's index is the union of every field ever indexed on it, since entries are stored per field), and the agent persists the merged definition (computed, persisted, and committed before the in-memory registry is updated, so a failed commit leaves memory and disk consistent). This also removes the blocker for a future narrowed stale-index self-heal (#90). Migration note: a database created before this fix persisted only the last-registered field, so an earlier field lost to the old bug stays de-registered on upgrade — re-declare it via `add index` / the unique constraint to re-register and reindex. Re-declaring backfills current values but does not purge entries orphaned during the de-registered window; if the field's value was updated in that window a stale entry can linger and produce a false positive on a lookup of the old value, so a full index rebuild for the entity is needed to fully clean such entries.

## 2026-07-31 — mqdb-cli 0.8.24, mqdb-agent 0.8.17

### Fixed

- **`mqdb subscribe` works for non-admin users.** `$DB/_sub/subscribe` (and the `$DB/_sub/{id}/heartbeat` / `unsubscribe` control topics the `mqdb subscribe` command publishes) were treated as internal `$DB/_*` topics, so any non-admin publish was rejected with `internal entity access denied`. The `$DB/_sub/#` channel is now a new **WriteOnly** protection tier: any authenticated user may **publish** subscribe requests (subject to ACL, like a normal topic), but **subscribing** to `$DB/_sub/#` is denied for non-service clients so one user cannot snoop another's requests or response topics. The server (internal service) bypasses topic protection and still consumes the requests.

## 2026-07-30 — mqdb-cli 0.8.23, mqdb-agent 0.8.16, mqdb-cluster 0.4.7

### Fixed

- **Agent and cluster nodes shut down gracefully on SIGINT/SIGTERM, and wipe temp secret files.** Neither `mqdb agent start` nor `mqdb cluster start` installed signal handlers, so `Ctrl-C`/`docker stop`/`systemctl stop` killed the process immediately — skipping graceful shutdown, and leaving inline-secret temp files (passwd/ACL/SCRAM/JWT/QUIC content passed via `MQDB_*` env vars, written to `${TMPDIR}/mqdb-env-secrets-{pid}/` with `0o600`) on disk until reboot. Both commands now handle `Ctrl-C` (all platforms) and `SIGTERM` (unix): they signal the agent's existing shutdown channel, await graceful task drain, and remove the process-scoped temp secret directory. The agent's `run`/`start` also now race the broker against the shutdown channel, so `MqdbAgent::shutdown()` actually stops the broker instead of only signalling the auxiliary tasks. `ClusteredAgent` gains a `shutdown_handle()` so a signal task can trigger shutdown while `run(&mut self)` is executing.

## 2026-07-27 — mqdb-cli 0.8.22, mqdb-core 0.7.7, mqdb-agent 0.8.15, mqdb-cluster 0.4.6

### Changed

- **Server-generated ids are now UUID v7 (time-ordered).** `generate_id_for_partition` used a `DefaultHasher` over entity/data/node/timestamp, producing ids that were not time-ordered — prefix scans over `data/{entity}/` returned records in hash order. The base is now a UUID v7 (48-bit millisecond timestamp prefix + random), so ids sort lexicographically by creation time and prefix scans return records in insertion order. The partition-targeting suffix loop is unchanged, so an id still maps to its intended partition. Existing hash-based ids remain valid; they simply do not sort chronologically alongside new ids. The `node_id`/`data` parameters are dropped from `generate_id_for_partition` (UUID v7 randomness supplies uniqueness), a breaking change to that `mqdb-core` function.

## 2026-07-26 — mqdb-cli 0.8.21, mqdb-agent 0.8.14

### Fixed

- **Per-user event namespace `$DB/u/#` is now publish-protected unconditionally.** The per-user publish/subscribe guards were gated on `--scoped-events`; with the flag off, no rule matched `$DB/u/...` and any authenticated user could publish to (or subscribe to) another user's `$DB/u/{anyone}/events/#`. A static `$DB/u/#` read-only rule now blocks all publishes to the namespace regardless of the flag (the internal service still publishes there); the cross-user subscribe restriction remains flag-gated, since scoped events are the only feature that uses the namespace.
- **Grantees are notified when a resource is shared or unshared (scoped events).** Under `--scoped-events`, sharing a diagram with a user emitted no event the grantee could see — the `_shares` change event is a Global entity and broadcast to the admin-only `$DB/_shares/events/...` topic. Share grant/revoke events are now scoped to the affected grantee's `$DB/u/{grantee}/events/_shares/{id}` namespace (a `_shares` event's recipient is its grantee), so a client learns of gained or lost access without polling. With scoped events off, `_shares` events stay admin-only as before.

## 2026-07-25 — mqdb-cli 0.8.20, mqdb-core 0.7.6, mqdb-agent 0.8.13, mqdb-cluster 0.4.5, mqdb-wasm 0.3.5

### Fixed

- **`on_delete=set_null` foreign keys can no longer null a typed field and corrupt the surviving record.** A `SetNull` cascade writes `null` straight into the referencing field during a parent delete, skipping schema and constraint validation. On a typed field (e.g. a `String` `author_id`) that stores a value violating the field's own schema, which then makes the surviving record un-updatable — every later update re-validates the whole record and fails on the lingering `null`. Combined with a `NotNull` constraint on the same field, the delete silently violated the constraint. Because the schema type system has no nullable flag, `set_null` on any typed field is inherently unsafe. This is now closed on every path that writes the null:
  - **Agent — definition time.** `add_foreign_key` rejects `on_delete=set_null` on a field with a concrete (non-null) schema type or an existing `NotNull` constraint, and `add_not_null` rejects a field that already carries a `set_null` foreign key.
  - **Agent — delete time.** The ownership-aware cascade converts a cross-owned `Cascade` child into a `set_null` (to avoid deleting another user's record); that path is a legitimate `Cascade` foreign key, so the definition-time guard cannot see it. The delete now fails closed when any `set_null` operation it produces would write `null` into a typed field, mirroring the existing `NotNull` cascade guard.
  - **Cluster — definition time and delete time.** The cluster constraint API rejects a `set_null` foreign key on a typed field (cluster mode has no `NotNull` constraint, so only the type guard applies), and the cascade side-effect preparation fails the delete closed when a `set_null` (direct or cross-owned) would target a typed field.
  - **WASM.** `addForeignKey`/`addForeignKeyAsync` reject `set_null` on a schema-declared field or one with a `NotNull` constraint, and `addNotNull`/`addNotNullAsync` reject a field that already carries a `set_null` foreign key.

  `set_null` remains allowed on null-typed and schema-less fields, where writing `null` is valid.

## 2026-07-22 — mqdb-cli 0.8.19, mqdb-cluster 0.4.4

### Fixed

- **Unique seal fails closed on an empty voter set (multi-node).** When a node had no established unique-voter set — a fresh cluster before the leader founds it, or a node between a process restart and adopting the gossiped set — the majority/seal denominator fell back to the full partition-map membership. A restarted promoting primary could then seal over a membership larger than the established voter set a reservation was made a majority of, miss the reservation's holders, and oversell. A multi-node cluster with no established voter set now fails closed (reserves and seals wait until the set is founded or adopted, which happens within a tick / a heartbeat) rather than falling back to the full membership. A single-node cluster still self-serves — it is trivially its own voter set, so no larger membership can hold a conflicting reservation. Modeled in `specs/ClusterUniqueReconfigV7.tla` (the full-membership fallback oversells; failing closed is safe).

## 2026-07-21 — mqdb-cli 0.8.18, mqdb-cluster 0.4.3

### Fixed

- **Membership-change unique oversell closed with raft-gated voters.** A cluster membership change between a unique reserve and a post-failover seal could shift the seal majority off the reservation's holders and oversell the value — the residual documented under the prior "Unique quorum group is now consensus-consistent" entry. The unique majority/seal quorum now uses a leader-authoritative **voter set** rather than the raw partition-map membership: a newly-joined node is a learner (it receives every reserve/replicate/seal write so it stays caught up) and does not count toward the majority/seal until the leader promotes it. The leader converges the voter set toward the current membership one node per interval (longer than the reserve quorum timeout), so any single membership change keeps every outstanding reservation a majority of the voter set. Modeled in `specs/ClusterUniqueReconfigV4/V5/V6.tla` (paced single-step admission is safe; eager re-replication and unpaced changes oversell).
- **Correlated multi-node loss fails closed instead of overselling.** A departed voter is kept in the majority/seal denominator until the leader paces it out one node per interval, rather than being dropped the instant it leaves the partition map. Dropping it immediately could shrink the denominator by more than one node at once under a correlated failure (e.g. a dual-AZ outage stripping a reservation's holder majority within one window), letting a seal reach a majority that misses the holders. A departed voter cannot ack a reserve or seal, so keeping it counted only raises the quorum bar — the seal fails closed until pacing removes the surplus.

### Changed

- **Heartbeat wire bumped to version 3.** Heartbeats now carry the leader's unique-voter set (`voter_term`, `voter_seq`, and the voter node ids); receivers adopt a set with a strictly newer `(term, seq)`. For rolling upgrades, the trailer is appended after the existing bitmaps and the frame is self-delimited, so a version-2 node ignores it and a version-3 node reading a version-2 heartbeat treats it as carrying no voter set (falling back to the full membership) rather than dropping it.

## 2026-07-19 — mqdb-cli 0.8.17, mqdb-cluster 0.4.2

### Fixed

- **Deleting a record now releases its unique claim (cluster mode).** A cluster-mode record delete removed only the durable record and the FK reverse index, never the record's committed unique claim, so the value was leaked permanently — a new create for it hit a conflict forever (TTL only reclaims *uncommitted* claims, and the record-driven reconciler never revisits a deleted record). Agent mode already released on delete; this closes the parity gap. Every record-delete site — direct, binary, the db_ops parent delete, and FK cascade children — now releases via a shared `release_unique_for_deleted_record` helper.

### Changed

- **Unique reassert/release carry a data-partition epoch fence.** Across a data-partition-primary failover, a deposed primary's in-flight reassert could reorder past the new primary's release and re-establish a committed claim for a deleted record. `UniqueReassertRequest`/`UniqueReleaseRequest` now carry the data-partition epoch (wire version 2); the value site keeps a per-data-partition high-water mark and rejects reasserts below it, while releases always apply (they only touch their own record's claim) and bump the mark. The design is model-checked in `specs/ClusterUniqueReconcilerFence.tla`. For rolling upgrades, a version-2 node decodes a version-1 sender's reassert/release by treating it as unfenced (epoch 0), so mixed-version messages are applied rather than dropped.

## 2026-07-12 — mqdb-cli 0.8.16, mqdb-cluster 0.4.1, mqdb-core 0.7.5

### Fixed

- **Unique reconciler no longer stalls the node.** The periodic cluster unique reconciler cloned every record of every unique-constrained entity and held the controller write lock across the whole scan and its sends, stalling all DB ops on the node every 10s. It now runs in two passes: a cheap key-gather (`collect_unique_reconcile_keys`, no JSON parse) over the store under a brief read lock, then per 64-key chunk it parses the records (`project_unique_reconcile_work`, read lock) and applies the reasserts (write lock). Records are never cloned (new `DbDataStore::for_each_record`) and the dominant JSON-parse cost is chunked out of the long lock hold, so DB traffic interleaves. Splitting the lock is made safe by an apply-time re-check that a record still owns the value, so a record deleted mid-cycle cannot resurrect a committed claim.

- **Unique quorum group is now consensus-consistent.** The `DB_UNIQUE` quorum group derived from the heartbeat-discovered node set, which grows locally and divergently when a node first hears an unknown peer — nodes could compute different groups, and growth across a reserve/seal window could disjoin the reserve and seal majorities and reintroduce oversell. The group now derives from the replicated partition map (`PartitionMap::all_nodes`), which every node agrees on and which changes only through raft rebalance. A membership change that shifts the majority between a reserve and its seal is still not fully handled (needs joint-consensus reconfiguration) and is documented in `docs/design/cluster-unique-hardening.md`.

## 2026-07-11 — mqdb-cli 0.8.15, mqdb-cluster 0.4.0, mqdb-agent 0.8.12, mqdb-core 0.7.4

### Fixed

- **Unique-constraint oversell (agent mode).** `Database::create`/`update` could commit two records for the same unique value under concurrency because the check across the constraint reservation and the record write was not atomic. Unique enforcement is now an id-free compare-and-swap: a `uniq/{entity}/{field}/{value}` guard key is written under a new `expect_absent` storage precondition, so the guard claim and the record write commit or fail together. New `mqdb-core` API: an `expect_absent` precondition on the backend batch commit (in-memory, fjall, and encrypted backends). Verified in TLA+ (`specs/UniqueGuard.tla`) and by in-process barrier tests — 200 concurrent creates of the same value that previously all oversold now yield exactly one winner.

- **Unique-constraint oversell (cluster mode).** The distributed unique reservation was a fragile per-node in-memory lock, decoupled from the durable+replicated record, that could oversell through durability/TTL loss, the promotion gap, dual-primary failover, and dropped commits. The cluster unique path is now an epoch-fenced, quorum-durable, seal-on-promotion protocol (Option C, modelled and verified in `specs/ClusterUniqueQuorum.tla`):
  - reserve/commit/release are persisted, fsync'd, and replicated to a fixed quorum group (the registered cluster membership), decoupled from data replication factor;
  - a reserve returns success only after a **majority** of the group holds it, fail-closed on timeout, on both the primary MQTT create path and the forwarded (cross-node) create/update path — the latter now runs its majority-await outside the controller lock via the pending-work path (a prior inline await would have deadlocked, and also removed a latent up-to-5s stall);
  - on promotion a new primary **seals** the partition: it promises its epoch at a majority (fencing a superseded primary, whose stale-epoch group writes are then rejected so its reserves can't reach a majority) and **learns** any reservation it missed from the read quorum, so it cannot re-grant an already-held value; it refuses to serve reserves until sealed;
  - a member never reassigns a **committed** value to a different record;
  - a record-driven reconciler (leader-driven, periodic) repairs a reservation lost to failover/restart or a lost commit from the durable record, reclaims abandoned claims by TTL only when the record is absent, and surfaces any detected oversell.

  These mechanisms are individually load-bearing and jointly close the dual-primary oversell, verified in TLA+: `specs/ClusterUniqueMonotonic.tla` shows that dropping the seal's reservation-learning step reintroduces oversell (a promoted primary that missed an *uncommitted* reservation re-grants the value), so the seal-learning is required — the implementation now matches the verified `ClusterUniqueQuorum` model. A not-yet-durable reserve (partition unsealed, no primary, or quorum timeout) now returns a retryable `503` instead of a misleading `409 unique constraint violation`.

- `mqdb-cli`: replaced an `if let … else { return None }` with the `?` operator in license verification to satisfy a newer clippy `question_mark` lint (unblocks the pre-commit hook on the current toolchain).

## 2026-07-06 — mqdb-cli 0.8.14, mqdb-agent 0.8.11, mqdb-cluster 0.3.8, mqdb-vault 0.1.3

### Changed

- Updated mqtt5 to 0.35.1 and opentelemetry to 0.32, moving opentelemetry_sdk to 0.32.1 and clearing the remaining Dependabot advisory (#98).

## 2026-07-03 — mqdb-cli 0.8.13

### Security

- Patched the `rustls-webpki` and `openssl` dependency advisories flagged by Dependabot (#97).

### Docs

- Documented the owner-aware cascade null-owner protection behavior added in 0.8.12 (#96).

## 2026-07-02 — mqdb-agent 0.8.10, mqdb-cluster 0.3.7, mqdb-wasm 0.3.4, mqdb-cli 0.8.12

### Fixed

- Owner-aware foreign-key cascade delete now filters by ownership at every depth on both the local and remote (cross-node cluster) delete paths, and threads the deleter's identity through the remote cascade fan-out. A cascade only removes child records the deleter owns; cross-owned children are preserved (set-null work on cross-owned references is retained). Records with no owner or a null owner are protected from cascade deletion by a foreign owner (#95).

## 2026-06-05 — mqdb-vault 0.1.2, mqdb-cli 0.8.11

### Fixed

- Vault passphrase change (`admin_change`) could corrupt a user's records if the migration's finalize write failed after the records were already re-encrypted. `admin_change` rotates in three steps: install the new salt/check plus `vault_old_check`/`vault_old_salt` resume markers (`migration_start`), re-encrypt every owned record from the old key to the new key (`batch_vault_re_encrypt`), then clear the markers (`migration_done`). If `migration_done` failed after the batch succeeded, the identity was left `migration_status: pending, mode: re_encrypt` with records already under the new passphrase. On the next unlock, `resume_pending_migration` derived `old_crypto` from the supplied (now **new**) passphrase plus the old salt — a key that decrypts nothing — and unconditionally re-ran `batch_vault_re_encrypt`, double-encrypting the already-rotated records (the wrong-key decrypt is a graceful no-op, then the re-encrypt wraps the existing ciphertext again). The records became permanently unrecoverable. The `re_encrypt` resume now verifies the supplied passphrase against `vault_old_check` (with the old salt) before re-running the batch: it only re-encrypts when the old passphrase genuinely matches, otherwise it recognises the half-finalized state, skips the destructive batch, and clears the markers. The `decrypt` resume path (`admin_disable`) was already safe because `decrypt_record` is a no-op on plaintext. Verified end-to-end against the release binary: a reproduced half-finalized rotation now decrypts cleanly to plaintext where the previous build returned ciphertext. (#66)

## 2026-05-30 — mqdb-agent 0.8.9, mqdb-cli 0.8.10

### Fixed

- `Database::list` self-heals stale secondary-index entries instead of only logging `index pointed to non-existent entity: …`. When `list_from_index_ids` reads an index entry whose data row is missing (`Error::NotFound`), it now scans `idx/{entity}/` for every key ending in `/{id}` and removes them in a single batch. The purge is race-safe via a pre-scan re-check (`storage.get(&data_key).is_none()`): if the row was re-created before the heal runs, the helper returns `Ok(0)` and the next `list` call sees the live row. The atomic row+index delete shipped in 0.8.8 (#84 / 95c138c) prevents new stale entries on the agent delete path; this heals pre-existing entries and any future entries that might be left by paths outside `mqdb-agent` (e.g. cluster snapshot/replication). The NotFound log level moves from `warn!` to `info!`/`debug!` depending on whether a heal actually ran, so a quiet system stays quiet. (#89, follow-up perf optimisation tracked in #90.)

## 2026-05-29 — mqdb-core 0.7.3, mqdb-agent 0.8.8, mqdb-cli 0.8.9

### Fixed

- Optimistic-lock (CAS) conflicts on `Database::update`/`delete` could stall single-process embedded callers and, on the persistent backend, silently drop writes. `update` reads a record, merges fields across several `.await` points (schema, constraint, index locks), then commits under a compare-and-swap on the originally-read bytes; two concurrent writers to the same key both read version N, the first commits, and the second's swap failed with `Error::Conflict`. `update` is now a thin wrapper over `try_update_once` that retries on `Error::Conflict` (bounded at 32 attempts), re-reading the latest committed value and re-applying the partial-field merge each time, so concurrent same-process updates converge to a field-level last-writer-wins instead of erroring. Retry is skipped when `update` carries precomputed vault-constraint plaintext (`update_constraint_data`), which was derived upstream against a now-stale read and cannot be re-merged here; those still surface `Error::Conflict` for the caller to retry. The typed `Error::Conflict` variant is unchanged and remains the backstop after attempts are exhausted.
- `Database::delete` left stale secondary-index entries under concurrent load (the `index pointed to non-existent entity` warning). `delete` had no compare-and-swap, so a delete that read an older version committed unconditionally; if a concurrent `update` had already changed an indexed field and committed first, the delete removed only the old index key plus the data row and stranded the new index key. `delete` now CAS-guards the primary entity and retries, re-reading the fresh record so it removes the current index keys. (Cascade/set-null child rows are not individually CAS-guarded; the reported case was the primary entity.)
- `mqdb-core` fjall backend: the batch `commit` checked CAS preconditions against a snapshot and then applied the writes in a separate batch — a check-then-act that was not atomic. Under concurrency two commits could both pass their precondition check and both apply, producing a silent lost update with no `Error::Conflict` and, via the same race, stale index entries. The in-memory backend was already correct (its data write lock spans check and apply); the encrypted backend delegates the CAS to its inner backend. The fjall `commit` now serializes the precondition check and apply under a per-backend lock (the fsync stays outside the lock, so durability cost is unchanged). A before/after benchmark (agent mode, `--durability none`, concurrency=1, 20k ops/run) showed no write-throughput regression: insert ~5.5k ops/s and update ~6.9k ops/s in both builds, within run-to-run noise. New `mqdb-agent` concurrency tests cover update convergence and delete/index consistency.

## 2026-05-28 — mqdb-agent 0.8.7, mqdb-cli 0.8.8

### Added

- Recipient-scoped event confidentiality (diagram sharing phase 3, #78), behind a new opt-in `--scoped-events` flag (env `MQDB_SCOPED_EVENTS`, default off). Until now every authenticated subscriber to `$DB/{entity}/events/#` received all change events, including for records they cannot read. With the flag on, change events for ownership-enabled and derived (child) entities are published once per recipient to `$DB/u/{recipient}/events/{entity}/{id}`, where recipients are the resource owner plus its share grantees (child events resolve recipients through the parent diagram). Recipients are resolved at write time and travel with the change event, so cascade deletes still reach the owner and grantees after the parent record and its shares are removed. Global entities (no ownership/derivation) keep the single broadcast publish, unchanged. The broker enforces that a user may only subscribe to their own `$DB/u/{me}/events/#` namespace (admins may read any; only the internal event service may publish there); the legacy `$DB/+/events/#` topic is unaffected because owned-entity events are no longer published to it. Clients must subscribe to `$DB/u/{me}/events/#` instead of `$DB/{entity}/events/#` — a breaking change gated behind the flag. Authorization core verified in TLA+ (`specs/DiagramSharing.tla`: `InvEventConfidentiality` and `InvEventCompleteness` hold across 52,488 states, including reparented child states). Agent mode only; cluster parity tracked in #75; public/anonymous event topics tracked with phase 4 (#79).

## 2026-05-28 — mqdb-core 0.7.2, mqdb-agent 0.8.6, mqdb-cli 0.8.7

### Added

- Child-entity access derivation (diagram sharing phase 2, #77). A new opt-in `--ownership-derive` flag (env `MQDB_OWNERSHIP_DERIVE`) maps a child entity to its parent: `child=fk_field>parent_entity` pairs, comma-separated (e.g. `nodes=diagramId>diagrams,edges=diagramId>diagrams`). A derived child inherits access from the referenced parent record — read requires `view` on the parent, and create/update/delete require `edit`. The parent reference is immutable on update, so an editor cannot reparent a child into a diagram they cannot edit. Absent a mapping a child entity stays unrestricted (prior behavior), so the change is opt-in per deployment. This closes the pre-existing hole where any authenticated user could read or edit a child record (e.g. a diagram's nodes/edges) just by knowing its id. New `mqdb-core` API: `OwnershipConfig::with_derivations`/`derivation` and the `OwnershipDecision::Derive` variant. Agent mode only; cluster parity tracked in #75. Verified in TLA+: `specs/DiagramSharing.tla` now models a mutable parent with an unrestricted reparent action, and all 13 invariants still hold across reparented states (52,488 states), confirming derived access cannot leak when a child moves between parents.

## 2026-05-28 — mqdb-cli 0.8.6

### Fixed

- `mqdb agent start` (and `cluster start`) panicked at startup on every invocation in debug builds: `thread 'main' panicked ... Long option names must be unique ... '--' is in use by both 'passwd_data' and 'acl_data'`. Seventeen optional inline-content args (`passwd_data`, `acl_data`, `scram_data`, the `*_data`/`*_key`/`*_secret` variants in both agent and cluster) were declared `#[arg(long = "")]`, which clap registers as the empty long option `--`; the duplicates tripped clap's `debug_assert`, crashing every debug-build command before parsing (release builds skip the assert, so the flags were silently mis-defined and never parsed). Each now has a distinct hidden long name (`--passwd-data`, `--acl-data`, `--scram-data`, …), so debug builds run and the inline-content flags parse correctly while staying hidden from `--help`. Added a `Cli::command().debug_assert()` regression test so a future empty/duplicate long name fails CI instead of only crashing debug binaries.
- `mqdb agent start --memory-backend` no longer requires `--db`. The flag is now `required_unless_present = "memory_backend"`; in memory mode without a path it defaults to a temp directory, which the in-memory backend never touches. Callers no longer need to pass a dummy `--db`.

## 2026-05-28 — mqdb-core 0.7.1, mqdb-agent 0.8.5, mqdb-vault 0.1.1, mqdb-wasm 0.3.3, mqdb-cli 0.8.5

### Added

- Resource sharing for agent mode. An owner can grant another user `view` or `edit` on any ownership-enabled entity (the motivating case is diagrams) through four new resource-scoped MQTT topics: `$DB/{entity}/{id}/share` (`{"grantee","permission":"view|edit","cascade":true}`), `$DB/{entity}/{id}/unshare` (`{"grantee","cascade":true}`), `$DB/{entity}/{id}/shares` (owner/admin lists a resource's grants), and `$DB/{entity}/shared` (caller lists resources shared with them). Grants are stored in a server-managed `_shares` entity that is not reachable through generic CRUD — direct `$DB/_shares/...` returns 403. Read now requires `view` and update requires `edit`; delete stays owner-only, and deleting a resource clears its grants so a record reusing the same id cannot inherit them. `share`/`unshare` cascade by default over self-referencing diagram→diagram references (bounded at 256, cycle-safe; a direct share sets the level while a cascade only raises an existing grant). In OAuth deployments the grantee email is resolved to its canonical id via `_identity_links` (resolve-existing only — sharing with an unregistered email returns 404; password/SCRAM use the username verbatim). The authorization core is verified in TLA+ (`specs/DiagramSharing.tla`, `CascadeClosure.tla`, `GrantLifecycle.tla`).
- New `mqdb-core` public API backing the feature: `AccessLevel` (`View`/`Edit`, ordered), `SHARES_ENTITY`, and the `Share`/`Unshare`/`Shares`/`Shared` variants on `Request` and `DbOp`. Cluster parity is tracked in #75; the embedded `mqdb-wasm` build rejects these operations with "sharing is not supported in embedded mode".

## 2026-05-24 — mqdb-agent 0.8.4

### Removed

- Dead `jwt: String` field on `Session`, `NewSession`, and `SessionRef`. After 0.8.3 wired the JTI directly into the session, no code path read the stored JWT anymore: `handle_logout` uses `session.jti`, `destroy_others_by_canonical_id` returns JTIs, and `handle_ticket` mints fresh ticket JWTs from session claims rather than the stored one. The session-time JWT was never returned to the client either — callback, register, and login all set just the session-id cookie plus a user-info JSON body. Dropped the field and removed `mint_callback_jwt` entirely; its three callers now generate a JTI inline via `JtiRevocationStore::generate_jti()`. `handle_login` no longer needs to construct a `ProviderIdentity` or destructure `email_verified`. No behavior change; the affected types are crate-private.

## 2026-05-23 — mqdb-agent 0.8.3

### Fixed

- MQTT password change and reset (`$DB/_auth/password/change`, `$DB/_auth/password/reset/submit`) updated `_credentials` and returned success without invalidating any HTTP sessions for the same user, leaving every cookie-backed session live until its 24h TTL — the HTTP-only fix in 0.8.2 (#68) only closed the HTTP scope of #37. `SessionStore`, `JtiRevocationStore`, and the existing HTTP-session-invalidation step now reach both MQTT handlers via Option-wrapped `Arc` references threaded through `MqdbAgent` → `MessageContext` → `AdminContext` (Option because the cluster-agent code path does not run an HTTP server). After the MQTT credential write succeeds, `invalidate_http_sessions` calls `destroy_others_by_canonical_id(canonical_id, None)` (no live caller session at MQTT request time) and revokes the returned JTIs via the new `JtiRevocationStore::revoke_many`.
- Cleanup along the way: `Session`/`NewSession`/`SessionRef` now carry the `jti` directly (captured when the session's JWT is minted), so `destroy_others_by_canonical_id` returns JTIs rather than JWTs and `handle_logout` no longer decodes its own session's JWT to find the JTI. `mint_callback_jwt` returns `(jwt, jti)` so all 3 callers (callback, register, login) pass the JTI through to `SessionStore::create`; the dev-login session keeps an empty JTI and is filtered out of revocation results. `verify_jwt_ignore_expiry` is no longer called from the password-change/logout paths (only the refresh path still needs it). `HttpServerConfig` now owns the `Arc<SessionStore>` and `Arc<JtiRevocationStore>` so the same instances back both the HTTP server and the MQTT handler task — closing the architectural gap noted as the reason for partial scope in #68.
- Code-review nit from #68 addressed: `JtiRevocationStore::revoke` now `warn!`s when the `MAX_REVOKED_JTIS` cap is hit and the JTI is dropped (was silent).
- Test coverage: 2 new unit tests in `session_store.rs` (`destroy_others_skips_empty_jti_sessions`, `revoke_many_revokes_all_jtis`); the existing 3 destroy-others tests rewritten around JTIs instead of JWTs to match the new return type.

## 2026-05-23 — mqdb-agent 0.8.2

### Fixed

- Password changes left every other HTTP session for the same user valid until the 24h TTL expired (`SessionStore` only exposed `destroy(session_id)`, so `POST /auth/password/change` updated `_credentials` and returned 200 with the attacker's session still live). Added `SessionStore::destroy_others_by_canonical_id(canonical_id, keep_session_id)` returning the JWTs of removed sessions so the caller can revoke their JTIs. `handle_password_change` now keeps the caller's session and destroys the rest; `handle_password_reset_submit` destroys all sessions for the target canonical_id (the user has no live session at reset time). Each destroyed session's JWT is decoded with `verify_jwt_ignore_expiry` and its `jti` added to `JtiRevocationStore`, matching the pattern already used by `handle_logout` so reissued MQTT tickets bound to those JWTs are rejected. The MQTT password-change path (`$DB/_auth/password/change`) intentionally still does not invalidate HTTP sessions — `AdminContext` has no reference to `SessionStore`; tracked as follow-up to issue #37.
- Test coverage: 3 unit tests for `destroy_others_by_canonical_id` covering keep-current-session, destroy-all (`None` keep), and unknown-user (empty result).
- Observability for security-sensitive silent failures along the new path: `destroy_others_by_canonical_id` now `warn!`s on a poisoned `SessionStore` lock (was a silent empty return); `revoke_jwt_jtis` `warn!`s when a destroyed session's JWT fails to decode or is missing the `jti` claim (was a silent skip); `handle_password_reset_submit` now `error!`s and returns 500 when the verified challenge record is missing `canonical_id` (was `.unwrap_or("")` → silent no-op on `destroy_others_by_canonical_id`).

## 2026-05-22 — mqdb-agent 0.8.1, mqdb-cluster 0.3.6, mqdb-cli 0.7.7

### Fixed

- `http-api` feature flag was effectively a lie at every layer: declared in `mqdb-agent`'s `Cargo.toml` with `default = ["http-api"]`, but three pieces of `MqdbAgent` referenced `crate::http::*` unconditionally — the `http_config` field, the `with_http_config` builder, and the two call sites of `spawn_http_task` in `run` / `start`. `cargo check -p mqdb-agent --no-default-features` failed with five compile errors (`E0433` on the missing `crate::http`, `E0609` on the gated `identity_crypto` field, and an `E0282` inference failure cascading from those). Even after gating those, the flag was still meaningless at the CLI level because `mqdb-cli`, `mqdb-cluster`, and `mqdb-vault` all depended on `mqdb-agent` without `default-features = false` — so the HTTP server was always compiled in regardless of what `mqdb-cli --features` said. Fixed by: (1) gating the three `mqdb-agent` items behind `#[cfg(feature = "http-api")]`; (2) extracting `RateLimiter` out of `mqdb_agent::http::rate_limiter` to a top-level `mqdb_agent::rate_limiter` module so `mqdb-vault` no longer needs `http-api`; (3) flipping `mqdb-cli`, `mqdb-cluster`, and `mqdb-vault` to `default-features = false` on their `mqdb-agent` dep; (4) feature-gating the HTTP wiring in `mqdb-cluster` (`http_config` fields, `with_http_config`, `spawn_http_task`) and `mqdb-cli` (`build_http_config`, `build_identity_crypto`, both `--http-bind` call sites). `cargo build --bin mqdb --no-default-features` now actually drops the HTTP server: `jsonwebtoken` symbols go from present to zero, and `hyper`-related code drops ~60% (residual `hyper`/`argon2` come from `mqtt5`, not our HTTP server). `--http-bind` without `http-api` logs a warning and is otherwise ignored. Added a `cargo make clippy-no-default` task wired into the default `clippy`/`ci` chain so this regression cannot reach `main` silently again.

### Docs

- Corrected stale feature-flag names in user-facing docs. `README.md`, `docs/distributed-design.md`, and `docs/testing/01-setup.md` all referenced `--features agent-only` and a `native` feature flag that don't exist on the `mqdb` CLI or `mqdb-agent`. (A `native` feature does exist in `mqdb-core/Cargo.toml`, but it gates `tokio` for non-native targets and is unrelated to the agent/cluster split the README described.) The actual `mqdb` CLI features are `cluster` (default), `http-api` (default), `opentelemetry`, and `dev-insecure`; agent-only builds use `--no-default-features` (optionally adding `--features http-api`). Added a feature-flag reference table in `README.md` under "CLI Tool → Installation" documenting all four flags and their defaults — the `http-api` flag was previously undocumented anywhere outside its `Cargo.toml` declaration.

## 2026-05-19 — mqdb-cluster 0.3.5

### Removed

- `StoreManager::clear_partition` (the 15-line aggregator at `partition_io.rs:206`). It had **no callers anywhere in the codebase** — production, tests, or otherwise — and aggregated per-partition wipes across stores that included the broadcast catalog (schemas, constraints). With schemas and constraints now treated as broadcast state on the export side (every partition snapshot ships the full catalog, per the 0.3.2 / 0.3.4 work), the aggregator was wrong-by-construction: a partition wipe must not drop catalog entries that every node is supposed to hold.
- `SchemaStore::clear_partition` and its `clear_partition_removes_only_target` unit test. The method was referenced only by its own test; nothing in the migration, rebalance, or snapshot paths called it.
- `ConstraintStore::clear_partition` and its `clear_partition_removes_only_target` unit test. Same dead-code-with-self-test status as above.
- Per-partition `clear_partition` on `DbDataStore`, `IndexStore`, `UniqueStore`, `FkValidationStore`, and the MQTT-side stores (sessions, retained, topics, wildcards, inflight, offsets, idempotency, qos2) is intentionally preserved — those stores are genuinely partition-scoped.

### Changed

- Added struct-level doc comments on `SchemaStore` and `ConstraintStore` documenting the broadcast-catalog invariant: every node holds the full catalog, every partition snapshot ships all entries, and there is intentionally no per-partition clearing API. Makes the invariant explicit at the point where a future contributor would otherwise consider adding a clearing method.

### Notes

- Follow-up to the broadcast-catalog model established by PR #61 (the export-side counterpart). 83 deletions across `partition_io.rs`, `schema_store.rs`, and `constraint_store.rs`; 12 lines of documentation added.

## 2026-05-06 — mqdb-cli 0.7.6

### Fixed

- `--timeout` did not apply during the MQTT CONNECT handshake. `connect_client` in `crates/mqdb-cli/src/common.rs` only wrapped the request/response wait in `tokio::time::timeout`; the `MqttClient::connect[_with_options]` calls themselves had no timeout, so any command (`mqdb list`, `read`, `create`, `update`, `delete`, etc.) would hang indefinitely against a TCP listener that accepts the connection but never sends CONNACK (silent broker, half-open NAT, firewall drop after SYN-ACK).
- Extracted a shared `connect_with_timeout(client, client_id, conn)` helper in `common.rs` that wraps both `MqttClient::connect[_with_options]` calls in `tokio::time::timeout(Duration::from_secs(conn.timeout), …)` and surfaces `connect to {broker} timed out after {N}s` on expiry. The helper also honors `conn.insecure` for self-signed TLS — previously only the bench paths set this, the CRUD path silently skipped it.
- Routed every CLI bench/dev_bench connect through the new helper to close the same bug class for `mqdb bench db` (sync + async + cascade + unique + changefeed), `mqdb bench pubsub`, `mqdb dev bench` (db/pubsub/sub-pub), and the broker-readiness probes in both `bench/common.rs::wait_for_broker_ready` and `dev_bench/helpers.rs::wait_for_broker_ready`. Removed two now-redundant local `connect_client` helpers in `db_cascade.rs` and `db_changefeed.rs`. The `pubsub.rs` paths use custom `ConnectOptions` (clean-start, custom keep-alive) so their connect calls are wrapped inline with the same timeout pattern rather than going through the helper.
- Regression test `test_cli_connect_timeout_against_silent_listener` in `crates/mqdb-cli/tests/cli_test.rs` spawns a TCP listener that accepts the connection without speaking MQTT and asserts `mqdb list ... --timeout 2` exits within 5 seconds with a "timed out" error. Verified to fail on main (pre-fix exits at ~6s with "Connection reset by peer") and pass with the fix in place.

## 2026-05-06 — mqdb-cluster 0.3.4

### Fixed

- **Partition snapshot import did not populate `FkReverseIndex`.** This was the "Known gap" called out in the 0.3.2 entry. After a rebalance-driven replica promotion, the new primary held the imported `db_data` records and FK constraints but its in-memory reverse-index cache (`(target_entity, target_id, source_entity, source_field) → {source_id, …}`) was empty for those records. `start_fk_reverse_lookup` and `handle_fk_reverse_lookup_request` would return empty for any record sitting on a newly-imported partition, causing ON DELETE CASCADE to miss children that the new primary owned and ON DELETE RESTRICT to silently allow deletes that should have been blocked.
- `StoreManager::import_partition` now calls a new private `rebuild_fk_indexes_after_import` step at the end of the import. It iterates every registered FK constraint and calls the existing `rebuild_fk_index_for_constraint` helper, which walks `db_data.list(source_entity)` (now populated with the just-imported records) and seeds the reverse index. Mirrors the existing pattern at `apply.rs:215` where constraint Insert via Raft replication triggers the same rebuild.
- Test coverage: 12 new tests (466 → 478 in the cluster lib). Direct `FkReverseIndex` unit tests in `data_store.rs` (insert/lookup/remove, idempotent inserts, removing unknown source ids, field-scoped keys), `update_fk_reverse_index` and `rebuild_fk_index_for_constraint` unit tests in `constraint_ops.rs` (Insert/Update/Delete paths, no-op when no constraints, malformed JSON, non-FK constraint), and a regression test `import_partition_rebuilds_fk_reverse_index` in `partition_io.rs` that confirmed by fail-on-disable / pass-on-restore that the rebuild call is what makes the assertion pass.
- E2E in `examples/cluster-rebalance-stores/run.sh` now creates 20 extra child comments (2 per parent) spread across all 10 parents and adds a cascade-via-node-4 observation: deletes every parent through node 4 after rebalance, then prints how many of the eligible children were cascade-removed. Surfaced as an observation rather than a hard assertion because cascade outcomes through any specific node depend on whether that node has the FK constraint locally, which is governed by schema/constraint replication topology (separate concern; see below).

### Discovered while running the new E2E (separate follow-up)

- **Constraints don't reach all nodes uniformly.** Across runs of the new E2E, only the leader (node 1) consistently held both the unique and FK constraints locally; nodes 2/3 sometimes had a subset, and a freshly-joined node 4 had none. Because constraints route through `schema_partition(entity)`, any node that doesn't own that partition reaches the constraint only via forwarding — not in its local `db_constraints` store. The FkReverseIndex rebuild this PR adds is correct in its scope (it rebuilds for whatever constraints the importing node has locally), but a fully-correct cascade through every node requires constraints to be cluster-wide broadcast state. Tracked as future work alongside the schema replication topology issue first noted in the 0.3.2 CHANGELOG entry.

## 2026-05-03 — mqdb-cluster 0.3.3

### Fixed

- Unified `import_*` error handling across all six DB stores. Previously `IndexStore::import_entries` propagated `SerializationError` on a malformed entry while the other five (`DbDataStore`, `SchemaStore`, `ConstraintStore`, `UniqueStore`, `FkValidationStore`) silently skipped — a corrupt snapshot stream would either truncate or abort depending on which store hit the bad bytes first. All six now propagate `SerializationError` on deserialize failure.
- Fixed `IndexStore::import_entries` counter accuracy. It previously incremented `imported` even when `add_entry` returned `AlreadyExists`, inflating the count on idempotent snapshot replay. Now only successful inserts are counted; `AlreadyExists` is treated as benign replay and silently swallowed.

## 2026-04-25 — mqdb-cluster 0.3.2

### Fixed

- **Partition snapshot was missing five DB stores.** Following PR #50 (which added `db_data` to the snapshot), `SchemaStore`, `IndexStore`, `UniqueStore`, `FkValidationStore`, and `ConstraintStore` still had **no `export_for_partition` method at all**. A cluster carrying schemas, indexes, unique reservations, in-flight FK validations, or constraints would silently lose them on a rebalance-driven replica promotion — the new primary would have empty metadata and reject queries that depended on them.
- Added `export_for_partition` / `import_*` / `clear_partition` to all five stores. Each filters by the partition function appropriate to that store: `schema_partition(entity)` for schemas and constraints, `index_partition(entity, field, value)` for index entries, `unique_partition(entity, field, value)` for unique reservations, and `data_partition(target_entity, target_id)` for FK validation requests. Wired all five into `StoreManager::export_partition` / `import_partition` / `clear_partition`.
- Added `ClusterConstraint::partition()` helper returning `schema_partition(entity_str())`, since constraints are entity-scoped and live on the same partition as their entity's schema.
- Per-store roundtrip + `clear_partition` tests, plus an integrated test in `partition_io.rs` populating all six DB stores with entries spanning multiple partitions and asserting that exporting one partition correctly partition-filters every store on the destination.

### Known gaps not addressed here

- `FkReverseIndex` (cluster-wide cache of child-to-parent FK references) is **not** included in partition snapshots. It's not partition-scoped — should be either rebuilt during import via the FK constraint discovery path or treated as a separate broadcast entity. Tracked as future work. _Closed in 0.3.4 via the rebuild-during-import approach._

## 2026-04-25 — mqdb-cli 0.7.5

### Fixed

- Release workflow updated for the `LICENSE` file rename (introduced by the 0.7.0/0.8.0 license split). The npm publish step in `.github/workflows/release.yml` was still running `cp LICENSE pkg/` and declaring `"license": "AGPL-3.0-only"` in `pkg/package.json` — both incorrect after `LICENSE` was split into `LICENSE-APACHE` + `LICENSE-AGPL` and `mqdb-wasm` was relicensed to Apache-2.0. The v0.7.4 tag's workflow run failed at the `Copy LICENSE` step before the npm publish could happen, so `mqdb-wasm 0.3.2` was not published. Bumping `mqdb-cli` to 0.7.5 lets us cut a fresh `v0.7.5` tag whose workflow run will use the fixed steps and complete the npm publish.

## 2026-04-24 — mqdb-core 0.7.0, mqdb-agent 0.8.0, mqdb-wasm 0.3.2, mqdb-vault 0.1.0, mqdb-cluster 0.3.1, mqdb-cli 0.7.4

### Added

- New `mqdb-vault` crate (AGPL-3.0-only) housing all vault transparent-encryption logic behind a `VaultBackend` trait defined in `mqdb-agent`. The CLI instantiates `VaultBackendImpl` after the license check; unlicensed agents bind `NoopVaultBackend` and every `$DB/_vault/*` admin topic returns `vault not available`.
- `DbAccess` trait in `mqdb-agent::db_helpers` so vault admin methods work in both agent (direct `Database`) and cluster (MQTT-mediated `MqttDbAccess`) modes without duplicating logic.
- `.githooks/pre-commit` running `cargo make format-check` + `cargo make clippy` on every commit. Activation is per-clone: `git config core.hooksPath .githooks` (documented in `CONTRIBUTING.md`).
- Four unit tests in `mqdb-core::license` covering `check_runtime_expiry` past/future/boundary semantics and the `is_expired` wrapper.
- 11 integration tests in `crates/mqdb-vault/tests/backend_integration.rs` covering NoopBackend `Unavailable` responses, admin passphrase/identity error paths, encrypt-on-write / decrypt-on-read roundtrip with ciphertext-at-rest assertion, admin_change rotation, and admin_disable clearing vault state.
- `export_import_roundtrip_preserves_db_data` test in `mqdb-cluster::store_manager::partition_io` guarding against future regressions in partition snapshot export.

### Changed

- **License split.** `mqdb-core`, `mqdb-agent`, and `mqdb-wasm` are now **Apache-2.0** so downstream consumers can embed them without copyleft obligations. `mqdb-vault`, `mqdb-cluster`, and `mqdb-cli` remain **AGPL-3.0-only** (Pro/Enterprise features + the network-service binary). Dep graph is unidirectional: Apache crates never depend on AGPL crates.
- `LICENSE` renamed to `LICENSE-AGPL`; new `LICENSE-APACHE` added; `NOTICE` rewritten to describe the split; `README.md` licensing section updated; `deny.toml` AGPL exceptions narrowed to the three AGPL crates.
- `VaultBackend` uses native `Pin<Box<dyn Future>>` futures (no `async_trait` crate), matching the existing `AuthProvider` pattern in `topic_protection.rs`.
- `MqdbAgent` no longer owns `vault_key_store`, `vault_min_passphrase_length`, or `vault_unlock_limiter` — those are backend-internal now.
- Six MQTT and six HTTP vault admin handlers in `mqdb-agent` collapsed into thin dispatchers that delegate to the backend (~1000 lines deleted, net shrinkage).
- `handle_message` gates `vault_backend.encrypt_request` and `decrypt_response` on the sync `is_eligible` check so the NoopBackend path costs zero `Box::pin` allocations.
- Cluster HTTP vault admin now works end-to-end via `MqttDbAccess`. Cluster MQTT vault admin remains intentionally unsupported (returns "vault admin not supported in cluster mode" as before).
- `examples/vault-mqtt-admin/run.sh` and `examples/vault-cluster/run.sh` now require `MQDB_LICENSE_FILE` and pass `--license` to the agent/cluster.

### Fixed

- **Partition snapshot export was missing user data.** `StoreManager::export_partition` in `mqdb-cluster` was exporting 9 of 15 entity store types and omitting `db_data`. Not visible in normal operation (primaries write locally and replicate via the Raft log) but on rebalance-driven replica promotion the new primary returned `entity not found` for pre-rebalance records. Fix adds `db_data` to the export array, the `import_partition` match arm, and `clear_partition`.
- Cluster E2E probe loop in `examples/vault-cluster/run.sh` now reads `.data.id` from `mqdb create` output (had been reading `.id` since the script landed, silently leaving 20 ghost records per run and skewing count-based test assertions by 20).
- Cluster vault E2E node 4 `--peers` expanded to all three predecessors so QUIC connections are established to every prior node. Peer auto-discovery via Raft/gossip is tracked as future work.
- Regressions caught in self-review of the vault extraction: `$DB/_vault/change` and `POST /vault/change` parse `old_passphrase` (not `current_passphrase`); MQTT `VaultError::RateLimited` returns `ErrorCode::RateLimited` (429); `identity not found` returns `NotFound` (404); MQTT `InvalidPassphrase` returns `ErrorCode::Forbidden` (matching pre-refactor behavior).

### Removed

- `mqdb-agent::vault_ops` module (560 lines). Replaced by `mqdb-vault::backend::VaultBackendImpl` behind the `VaultBackend` trait.
- `mqdb-core::vault_keys` module. Moved to `mqdb-vault::key_store`.
- `mqdb-agent::vault_transform` module. Moved to `mqdb-vault::transform`.
- `mqdb-agent::http::vault_crypto`. Moved to `mqdb-vault::crypto`.

### Breaking changes

- `mqdb-core` 0.6.0 → **0.7.0**: `vault_keys` module removed from public API; consumers should depend on `mqdb-vault` directly (AGPL) or rely on the `VaultBackend` trait.
- `mqdb-agent` 0.7.2 → **0.8.0**: `vault_ops` module removed; `MqdbAgent` lost vault-specific public fields; six vault admin handlers re-shaped as thin dispatchers over `VaultBackend`. Downstream callers that previously imported vault types from `mqdb-agent` must now import the trait from `mqdb-agent::vault_backend` and the implementation from `mqdb-vault` (under AGPL).

## 2026-04-22 — mqdb-core 0.6.0, mqdb-wasm 0.3.1, mqdb-agent 0.7.2, mqdb-cli 0.7.3

### Added

- New `mqdb-core::query` module — shared helpers for filter matching (`matches_all_filters`), sorting (`sort_results`, `compare_json_values`), range-bound collection, index-key construction, and id extraction — used by both `mqdb-agent` and `mqdb-wasm`
- `FilterOp::from_js_op`, `FilterOp::is_equality`, `FilterOp::is_range`, `Filter::matches_document` helpers
- `WASM_INDEX_PREFIX` constant in `mqdb-core::keys` for the WASM backend's `index/` key prefix
- All 12 WASM example pages redesigned: per-page hero, "How it works" section with Mermaid flow diagrams, numbered "Try it" tour, inline pass/fail test summary panel next to every Run All Tests button
- Schema and constraints pages now use form builders with dropdowns for type / operator / on-delete action instead of free-text JSON

### Fixed

- `mqdb-wasm` `listConstraints` returned `[{}, {}]` in JS because `serde_wasm_bindgen::to_value(&Vec<serde_json::Value>)` loses `Value::Object` map contents — now routes through `serde_json::to_string` + `JSON.parse` (same workaround used by `listRelationships`). Two new regression tests cover this and the parallel fix in `getSchema` for non-primitive defaults.

### Changed

- `mqdb-agent` and `mqdb-wasm` now delegate filter / sort / range-bound / index-key logic to `mqdb-core::query` instead of maintaining parallel copies (~300 duplicated lines removed)
- Deleted `mqdb-wasm/src/encoding.rs` — superseded by `mqdb-core::keys::encode_value_for_index`

## 2026-04-20 — mqdb-wasm 0.3.0

### Added

- Persistent metadata reload: `openPersistent` and `openEncrypted` now restore schemas, constraints, indexes, relationships, and ID counters from IndexedDB on reopen
- Async admin variants: `addSchemaAsync`, `addUniqueConstraintAsync`, `addNotNullAsync`, `addForeignKeyAsync`, `addIndexAsync`, `addRelationshipAsync` — persist definitions to IndexedDB
- Index backfill on `addIndex` / `addIndexAsync` — existing records are indexed immediately
- camelCase JavaScript API: all multi-word methods use camelCase (`addSchema`, `readSync`, etc.) and structs drop the `Wasm` prefix (`Database`, `Cursor`)
- `in` filter operator for set-membership queries
- `$DB/_admin/index/*/add` and `$DB/_catalog` admin operations via `execute()`
- Atomic batch writes for CRUD operations (data + index entries written in a single transaction)
- CAS precondition on update and delete via `expect_value` in batch writes

### Fixed

- SetNull cascade now bumps `_version`, updates index entries, and dispatches update events
- Unique constraint validation uses index lookup (O(1)) instead of full entity scan (O(N))
- `serde_wasm_bindgen` Map/Object mismatch: `to_value` produces JS `Map` for struct options, causing `#[serde(default)]` to silently drop filter/sort/pagination fields — fixed by routing through `JSON.parse` for struct deserialization targets

## 2026-04-15 — mqdb-core 0.5.2, mqdb-agent 0.7.1

### Added

- Index definitions persist to `meta/index/{entity}` and reload on agent startup — indexes survive restarts without re-issuing `index add`

## 2026-04-10 — mqdb-core 0.5.1, mqdb-agent 0.7.0, mqdb-cli 0.7.2

### Added

- `MqdbAgent::start()` method that returns a `JoinHandle` and a `watch::Receiver<bool>` readiness signal, firing only after both the TCP accept loop and the internal `$DB/#` handler are ready
- Handler readiness oneshot in `spawn_handler_task` — signals after the `$DB/#` subscribe succeeds

### Fixed

- Replace hardcoded 500ms sleep in CLI tests with deterministic `start()` + `ready_rx` readiness signal
- Replace `wait_for_port` + `wait_for_ready` polling in admin tests with `start()` + `ready_rx`
- Replace static port counters with OS-assigned ephemeral ports in all test suites (agent, cli, cluster) to eliminate cross-binary port collisions
- Ensure database directory tree exists before fjall open to prevent EBADF on `FROM scratch` Docker images
- Direct tracing subscriber output to stderr in CLI to prevent log lines from corrupting JSON stdout

## 2026-04-10 — mqdb-core 0.5.1, mqdb-agent 0.6.1

### Security

- Cap password length at 256 bytes to prevent Argon2id CPU exhaustion
- Add rate limiters to vault enable/change MQTT handlers and OAuth token refresh endpoint
- Validate entity names (alphanumeric, `_`, `-`, max 128 chars) and record IDs (reject `+`, `#`, `/`, max 512 bytes) in topic parsers
- Reject JSON payloads over 4 MiB before parsing
- Normalize challenge error messages to prevent internal status leakage
- Replace bare SHA256 with HMAC-SHA256 for email hash fallback

## 2026-04-05 — mqdb-core 0.5.0, mqdb-agent 0.6.0, mqdb-cli 0.7.0

### Added

- Password reset endpoints: `POST /auth/password/reset/start` and `POST /auth/password/reset/submit` (HTTP, unauthenticated) for "forgot password" flow
- Password reset MQTT topics: `$DB/_auth/password/reset/start` and `$DB/_auth/password/reset/submit` for authenticated users
- Challenge `purpose` field to distinguish password reset from email verification challenges
- Purpose guard in `handle_verify_submit` to reject password reset challenges
- `--no-rate-limit` now disables all HTTP rate limiters (login, register, verify, password change, password reset)
- `AdminRequired` topic protection now falls through to ACL for non-admin users, enabling operator-provisioned service accounts

### Security

- Promote `$DB/_verify/#` to `AdminRequired` topic protection tier to prevent leakage of verification codes and receipt spoofing

## 2026-04-04 — mqdb-core 0.4.0, mqdb-agent 0.5.0, mqdb-cluster 0.3.0, mqdb-cli 0.6.0

### Added

- Password change endpoint: `POST /auth/password/change` (HTTP) and `$DB/_auth/password/change` (MQTT) for email-auth users with verified email
- `$DB/_auth/` topic namespace for self-service auth operations, exempt from topic protection
- MQTT 5.0 `correlation_data` echoing in all DB and admin response handlers, enabling `mqttv5 --wait-response` and standard request-response clients
- Dedicated `password_change_rate_limiter` (HTTP) and reuse of `vault_unlock_limiter` (MQTT) for brute-force protection

### Changed

- Cluster mode returns explicit error for `$DB/_auth/` topics (agent-only)

## 2026-04-03 — mqdb-core 0.3.0, mqdb-agent 0.4.0, mqdb-cluster 0.2.0, mqdb-cli 0.5.0

### Added

- MQTT vault admin operations: `$DB/_vault/{enable,unlock,lock,disable,change,status}` — self-service vault management over MQTT 5.0 request-response, no HTTP session required
- Shared `vault_ops` module extracting transport-agnostic vault batch operations from HTTP handlers
- Direct-DB vault operations (`_db` variants) for the MQTT handler path, avoiding deadlock from nested MQTT round-trips in the sequential message handler loop
- `ErrorCode::RateLimited` (429) for vault unlock brute-force protection over MQTT
- Topic protection exemptions for `$DB/_vault/*` and `$DB/_verify/*` (non-admin users can access these)
- `--vault-min-passphrase-length` flag (env: `MQDB_VAULT_MIN_PASSPHRASE_LENGTH`, default 0) to enforce minimum passphrase length on vault enable and change operations

### Changed

- Vault HTTP handlers refactored to thin wrappers over shared `vault_ops` functions
- Cluster mode returns explicit error for vault admin topics (vault requires agent mode)

## 2026-04-02 — mqdb-agent, mqdb-cli

### Added

- Email/password registration and login via `--email-auth` flag (`POST /auth/register`, `POST /auth/login`)
- Provider-agnostic email verification protocol over MQTT (`POST /auth/verify/start`, `POST /auth/verify/submit`, `GET /auth/verify/status`)
- MQTT verifier contract: challenges published to `$DB/_verify/challenges/{method}`, receipts on `$DB/_verify/receipts/{challenge_id}`
- Background receipt handler for delivery/failure/attestation status updates
- Periodic cleanup of expired verification challenges
- Argon2id password hashing with configurable parameters
- Rate limiting on register, login, and verification endpoints
- `MQDB_EMAIL_AUTH` environment variable

### Changed

- OAuth client secret no longer required when `--email-auth` is used without OAuth providers

## 2026-03-30 — mqdb-cli

### Added

- Environment variable support for all `agent start` and `cluster start` CLI flags (`MQDB_BIND`, `MQDB_DB`, `MQDB_DURABILITY`, `MQDB_NODE_ID`, etc.)
- Inline content environment variables for file-path flags: `MQDB_PASSWD`, `MQDB_ACL`, `MQDB_SCRAM`, `MQDB_JWT_KEY`, `MQDB_PASSPHRASE`, `MQDB_LICENSE`, `MQDB_QUIC_CERT`, `MQDB_QUIC_KEY`, `MQDB_QUIC_CA`, `MQDB_OAUTH_CLIENT_SECRET`, `MQDB_IDENTITY_KEY`, `MQDB_FEDERATED_JWT_CONFIG`, `MQDB_CERT_AUTH`
- Precedence: CLI flags > inline env vars (`MQDB_*`) > file-path env vars (`MQDB_*_FILE`)

## 2026-03-28 — mqdb-core, mqdb-agent, mqdb-cli

### Added

- OpenTelemetry tracing with OTLP export for agent mode (`--otlp-endpoint`, `--otel-service-name`, `--otel-sampling-ratio`)
- `#[instrument]` spans on all DB operations (create, read, update, delete, list) and schema/constraint changes
- `Request::operation_label()` method on mqdb-core transport types
- W3C traceparent correlation from incoming MQTT messages through to DB operation spans

### Changed

- Switched to independent per-crate versioning (workspace version removed)
- Deferred tracing subscriber initialization for `agent start` to avoid conflict with mqtt-lib's OTLP subscriber
- Extracted `AgentStartFields` struct from `AgentAction::Start` enum variant (clippy large_enum_variant fix)

## 2026-03-23 — initial release

### Added

- MQTT 5.0 broker with embedded JSON document database
- Standalone agent mode with full CRUD operations (create, read, update, delete, list)
- Distributed clustering with 256-partition sharding and RF=2 replication
- QUIC transport for inter-node communication with mTLS
- Raft consensus for cluster coordination
- Cross-node pub/sub routing with topic index and wildcard subscriptions
- Schema validation (JSON Schema draft 2020-12)
- Unique constraints with distributed 2-phase protocol
- Cascade delete with cross-ownership protection
- Owner-aware access control per entity
- ACL/RBAC for MQTT topic authorization
- Password authentication (plaintext file and SCRAM-SHA-256)
- JWT authentication (HS256, HS384, RS256, RS384, ES256, ES384)
- Vault integration for transparent field-level encryption (AES-256-GCM)
- Session migration and cleanup on node departure
- QoS 0/1/2 with state replication across cluster
- Last Will and Testament support
- Retained messages with TTL-based dedup
- WebSocket transport
- TLS support (TCP and WebSocket)
- WASM client library (mqdb-wasm) for browser-based applications
- CLI with CRUD commands, benchmarking, cluster management, and dev tooling
- Change event subscriptions (`$DB/{entity}/events/#`)
- Filter operators: `=`, `<>`, `>`, `<`, `>=`, `<=`, `~` (glob), `?` (null), `!?` (not null)
- Field projection on read and list operations
- Async pipelined benchmarking mode with QoS 1 backpressure

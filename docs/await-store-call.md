# Await an in-flight store call

Design note only. This is not a landed API. No library code, SQL, versions, tags, or Hex packages change in this document. A reviewer reads this before any implementation. Do not merge this note as if the API already exists.

This revision answers Granskaren's review of store head `2bb4a39`. The earlier rules stay: the session lock is taken before `in_flight` is visible, a dead locking session is not retried, hierarchical writers use the named functions, `CallId` carries the epoch, a closed row stays until a late start is refused, named calls keep the shared fence lock, and the marker lives in its own row.

Aron approved this design on 2027-01-02 21:40 and later gave go-ahead for implementation. This revision is docs only. The HTTP client does not wait on calls in v1, and `sql_stream_store_http` stays on 1.2. The store packages go from 1.1.0 to 1.2.0. Named-call registration takes a shared lock on the fence row. The wrapper holds that shared lock while it waits for the named call. A call already registered under that lock continues under it and does not take a new shared lock. Shred, epoch change, and rotation take an exclusive lock and wait for shared holders. The marker lives in its own row, keyed by the logical id.

The hierarchical-key design needs this wait:

- [SQLEncryptedStreamStore_erlang pull request 5](https://github.com/Cutecurtain/SQLEncryptedStreamStore_erlang/pull/5), `docs/hierarchical-keys.md`
- [SQLStreamStoreActors_erlang pull request 13](https://github.com/Cutecurtain/SQLStreamStoreActors_erlang/pull/13), `docs/hierarchical-keys.md`

Those notes keep the copied C# SQL unchanged. They also say the epoch must not advance until every in-flight store call for that logical id is known to have finished. A write block does not stop a store call that already started. If the wrapper process dies, the existing store API cannot tell the next leader that the call has committed or aborted.

SQL files under `apps/*/priv` are copied from the C# library. This note does not change them.

## Why the wait is required

`sql_stream_store:append_to_stream/4`, `delete_stream/3`, `delete_message/3`, and `set_stream_metadata/6` take a store handle, a stream id, and the operation arguments. They take no connection and no transaction. The public delete of one message is `delete_message/3`. The MySQL and SQL Server scripts name that operation `delete_stream_message`. The PostgreSQL function is `delete_stream_messages`.

The crypto wrapper holds a fence-row lock on its own connection. It then calls the store. The store uses a different connection and commits on its own. The fence transaction and the store call are not one transaction.

If the wrapper process dies:

- The fence lock is released.
- The store call is not cancelled. On the SQL stores, `gen_server:call` delivers the request to the store process. That process continues the call after the caller has died, and the reply is discarded. The request may also still be in the store mailbox.
- The existing store API gives the next leader no name for that call and no wait that returns only when the call has finished.

A later read cannot close that hole. Seeing the new rows proves that a commit already happened. Not seeing them does not prove the call aborted, because another store connection may still commit after the read. The same gap exists for a delete and for a metadata write: the read shows a snapshot, and the in-flight call may still change that snapshot.

A durable write block may refuse new wrapper calls. The store call that already started does not check that block. The block does not stop it. The epoch must not advance until the call is known to have finished.

If the wrapper process is still alive, the return of the existing store call is that knowledge. This note is for the case where that process has died, and for any later leader that did not receive the reply.

## What the store does today

Each SQL store and the in-memory store is a `gen_server`. A public write is a `gen_server:call` with timeout `infinity`. The store process runs one such call at a time.

PostgreSQL, MySQL, and SQL Server open a connection for the call and close it afterwards. SQLite keeps one connection on the store process. The in-memory store keeps the streams in that process.

The write SQL stays inside that call:

| Operation | Erlang call | What commits |
| --- | --- | --- |
| Append | `append_to_stream/4` | One append. PostgreSQL runs `append_to_stream`. MySQL calls the append procedures in one transaction. SQL Server runs the append script. SQLite appends in `BEGIN` / `COMMIT`. After a successful append the store may scavenge. |
| Delete stream | `delete_stream/3` | The stream delete, and the metadata-stream delete, in the store's transaction. SQLite then appends `$deleted` messages after that transaction commits, still inside the same store call. |
| Delete message | `delete_message/3` | The message delete, and the `$deleted` append when deletion tracking is on. |
| Metadata write | `set_stream_metadata/6` | The metadata function or procedure. PostgreSQL and MySQL then scavenge the data stream. SQL Server may purge before the call returns. |

PostgreSQL append retries once on a new connection after a deadlock. `append_with_retry/1` in `sql_stream_store_postgres_store.erl` lines 397–426 closes the failed connection and opens another. Delete, read, and set-metadata do not use that retry.

PostgreSQL scavenge after append is asynchronous by default. `maybe_scavenge/2` sends `{scavenge, Info}` to the store process and the append call returns. The scavenge then runs in `handle_info`, on a new connection, in `do_scavenge/2`. MySQL `scavenge_quietly/2` runs after the append or metadata connection is closed. `scavenge_count/2` then opens a new connection with `with_connection/2`. SQL Server purges after the append connection is closed. SQLite scavenges on the store's own connection.

A read can also start a scavenge. That scavenge is not a named call.

An empty append with expected version at least 0 reads the head and returns. It writes nothing. A named call still has to cover that path, because the caller cannot tell from the outside whether the store treated the batch as empty.

The HTTP client is a store handle too. Its writes run in the caller process after a short checkout. The HTTP client does not wait on calls in v1. `sql_stream_store_http` stays on 1.2.

## The current store cannot name a call after the caller dies

The current API cannot name an in-flight call after the caller dies.

- No write takes or returns a call id.
- The `gen_server` request is tied to the caller pid. That pid is not stored, and it is gone when the caller dies.
- The store process does not keep the request after `handle_call` returns.
- A second store process, on the same node or on another node, never saw the call. Leadership can move to a process that does not share the original store pid.
- If the original store process has also died, a new store process has no memory of the call. Closing the database connection ends an uncommitted transaction, but a commit that already succeeded stays committed. Until that session is known to have ended, a read still cannot prove the call will not commit.

Message ids do not replace a call name. An append can be recognized later if those ids are present. Their absence does not prove the append will not still commit. A delete or a metadata write is even less identifiable from a later read.

## Proposed API

Add one wait:

```erlang
await_store_call(Store, CallId) ->
    ok | {error, disposed | term()}.
```

`CallId` carries the epoch and a unique nonce. `await_store_call/2` returns `ok` only when that named call can no longer commit or abort any further write. That includes a call whose write transaction committed, a call whose write transaction aborted, and a call that was closed before it started. Returning `ok` does not delete the call row. A late call with that `CallId` is refused. The wait does not return the original append, delete, or metadata result. The original caller is gone. The next leader needs to know that the call has finished. A read after `ok` may then observe the outcome, because the call can no longer still commit.

`await_store_call/2` uses the existing write SQL for the named call. It does not change the copied C# scripts, functions, or procedures. The wait itself is new Erlang code.

The existing arities stay as they are, for callers that are not hierarchical writers. They do not register a call id. A hierarchical writer must use the named functions below. A hierarchical writer must not call `append_to_stream/4`, `delete_stream/3`, `delete_message/3`, or `set_stream_metadata/6`. Those arities cannot be named after the caller dies, and the epoch wait cannot see them.

Proposed named functions, each taking `CallId` as the last argument:

```erlang
append_to_stream(Store, StreamId, ExpectedVersion, Messages, CallId).
delete_stream(Store, StreamId, ExpectedVersion, CallId).
delete_message(Store, StreamId, MessageId, CallId).
set_stream_metadata(Store, StreamId, ExpectedVersion, MaxAge, MaxCount, MetadataJson, CallId).
```

These callbacks, and `await_store_call/2`, are optional on the store behaviour. An existing adapter that does not export them still loads. Hierarchical mode refuses to start on an adapter that lacks them.

The marker stores the `CallId`, the writer, and the epoch. The marker is its own row, with a unique logical id. It is not a field of the fence row. The wrapper inserts that marker row before it calls the store. If the insert conflicts, another writer already holds the marker, and the new write is refused. The old marker is not overwritten. The next leader reads `CallId` from the marker row and calls `await_store_call/2`. The leader deletes the marker row only after that wait returns `ok`, and only then advances the epoch.

The nonce in `CallId` is unique for the life of that store database. The caller creates `CallId` before the marker row is inserted. Reuse of a finished or closed id is refused.

## CallId carries the epoch

Every named call refuses a `CallId` from an old epoch. One transaction takes a shared lock on the fence row, then the session lock is taken, then that same transaction checks the epoch, the block, and the closed row, and inserts `in_flight`. Those checks and that insert are one transaction. A check that commits before the insert is not enough. A late call cannot pass the checks and then insert `in_flight` after a waiter has closed the id.

The current epoch is the epoch on the fence row for that logical id, in the same schema as the stream. If the fence row is missing, or the epoch in `CallId` is not the current epoch, the named call is refused. A late call that was already in a store mailbox is refused by this check. An old epoch cannot create a new `in_flight` row and cannot write.

After shred, the epoch may stay unchanged. A named call is refused before it writes when the id is blocked, and when any ancestor is blocked. The child id itself may have no block row. A blocked id or a blocked ancestor cannot create a new `in_flight` row.

The store reads the crypto fence table, the crypto marker table, and the crypto block table through a callback or an abstraction supplied to the store. The store application does not depend on the crypto application. Hierarchical mode refuses to start when that callback is missing.

Named-call registration takes a shared lock on the fence row: `FOR SHARE`, or the dialect equivalent. The wrapper takes that same shared lock and holds it across the marker insert and while it waits for the named call. Shared locks are compatible, so the registration proceeds while the wrapper holds its shared lock. A call already registered under that shared lock continues while the wrapper holds it. It does not take a new shared lock, and it does not wait for an exclusive lock.

The fence row holds the epoch and the generation. It does not hold the marker. A shared lock lets two writers read the same fence row at the same time. If the marker lived in that row, both writers could see an empty marker, and the later write could overwrite the earlier marker or deadlock. The marker row has a unique logical id. The wrapper inserts that row. A conflict means the marker is already held. The second writer refuses. The insert does not upgrade the shared fence lock.

Shred, epoch change, and rotation take an exclusive lock on the fence row and therefore wait for shared holders. They take that exclusive lock as their first lock on the fence row. They do not take a shared lock and then ask for exclusive. They also read the marker row. An exclusive fence lock waits until shared holders of that fence row have finished.

## Fence lock order

The lock order is the fence lock first, then the session lock. Registration takes the shared fence lock, then the session lock, then inserts `in_flight`. The registration transaction commits that insert. The wrapper keeps holding its shared fence lock until the named call returns. The registered call continues while that wrapper lock is held. It does not take the shared fence lock again. Shred, epoch change, and rotation take the exclusive fence lock, then wait for in-flight calls. A registration that is waiting for the shared fence lock does not hold the session lock. An exclusive holder that is waiting for a shared holder can still finish the in-flight call. The two waits cannot form a cycle.

A transaction that holds the shared fence lock does not upgrade that lock to exclusive. An upgrade while another transaction holds a shared lock waits, and two shared holders that both upgrade can deadlock. A shared holder that later needs exclusive ends its transaction, which releases the shared lock, then starts a new transaction that takes exclusive first and re-reads the fence row.

PostgreSQL shared lock: `SELECT ... FOR SHARE`. Exclusive lock: `SELECT ... FOR UPDATE`.

MySQL shared lock: `SELECT ... FOR SHARE`. On a server that lacks `FOR SHARE`, the equivalent is `LOCK IN SHARE MODE`. Exclusive lock: `SELECT ... FOR UPDATE`. If a MySQL transaction holds `FOR SHARE` and later asks for `FOR UPDATE` on the same fence row, InnoDB upgrades the shared record lock to an exclusive record lock. If another transaction holds a shared lock on that row, the upgrade waits. If two transactions each hold a shared lock and both ask for exclusive, InnoDB reports a deadlock and rolls one transaction back. A named call on MySQL does not make that upgrade.

SQL Server shared lock: `SELECT ... WITH (ROWLOCK, HOLDLOCK)`. `HOLDLOCK` keeps the shared lock until the transaction ends. Exclusive lock: `SELECT ... WITH (XLOCK, ROWLOCK, HOLDLOCK)`. `UPDLOCK` is an update lock, and it is not the shared lock used here. If a SQL Server transaction holds a shared lock and later asks for exclusive on the same fence row, SQL Server converts the shared lock to exclusive. If another session holds a shared lock, the conversion waits. If two sessions each hold a shared lock and both convert to exclusive, SQL Server can detect a deadlock and choose a victim. A named call on SQL Server does not make that conversion.

SQLite has no row-level `FOR SHARE`. A named call uses the SQLite shared lock for that transaction. Shred, epoch change, and rotation use a reserved or exclusive lock and wait for shared holders. A SQLite transaction that holds the shared lock does not upgrade it in place.

## Exclusive-lock priority

A waiting exclusive lock must not starve. Exclusive-lock priority applies only to a new registration. A new registration does not take a shared lock on that fence row while an exclusive lock for that row is waiting. The exclusive waiter is granted the lock when the current shared holders finish. A new registration that arrives after the exclusive wait starts backs off and tries again after that exclusive operation has finished. The backoff does not upgrade a shared lock.

The wrapper holds the shared fence lock while it waits for the named call. A call already registered under that shared lock continues under it. That call does not take a new shared lock, and it does not wait for an exclusive lock. If that call refused a new shared lock because the exclusive lock was waiting, the wrapper would keep holding the shared lock, the exclusive lock would keep waiting for the wrapper, and the call would deadlock. The registered call finishes, the wrapper releases the shared lock, and then the exclusive waiter proceeds.

PostgreSQL queues lock requests. A waiting `FOR UPDATE` blocks a later `FOR SHARE` on the same row. A new registration treats that wait as the exclusive waiter having priority, and it does not jump the queue. A call already registered under the wrapper's shared lock does not request `FOR SHARE` again.

MySQL InnoDB checks a new lock request against waiting locks as well as granted locks. A new `FOR SHARE` waits when an exclusive lock for that fence row is already waiting. A new registration does not enter that wait. It detects the waiting exclusive request with one read of `performance_schema.data_locks`. The read looks for that fence row's primary key with `LOCK_STATUS` equal to `WAITING` and a `LOCK_MODE` that starts with `X`. That read is the detection. It is not repeated. The registration does not sleep and read the table again. If the read finds a waiting exclusive request, the new registration backs off. If `performance_schema.data_locks` cannot be read, the new registration refuses. A call already registered under the wrapper's shared lock does not perform this read and does not take `FOR SHARE` again.

SQL Server queues a conflicting lock request behind a waiting exclusive lock. A new registration does not take its shared lock ahead of that waiter. If the shared lock is not granted because the exclusive lock is waiting, the new registration backs off and retries after the exclusive operation has finished. A call already registered under the wrapper's shared lock does not request the shared lock again.

## Gap locks and lock escalation

MySQL gap locks: under the default `REPEATABLE READ`, InnoDB can lock the gap next to a record. A lookup that finds no row can take a gap lock, and that gap lock can block an insert of a different logical id. The fence lock is an equality lookup on the primary key of an existing row. The marker insert uses the unique logical id and treats a duplicate as a conflict. These transactions use `READ COMMITTED`, so InnoDB does not keep a gap lock that blocks another logical id. A missing fence row is refused. The named call does not insert a fence row.

SQL Server lock escalation: SQL Server can escalate many row locks to a page lock or a table lock. A table lock on the fence table or the marker table would block other logical ids. Each fence lock and each marker lock names one row and uses `ROWLOCK`. Lock escalation is disabled on the fence table and the marker table. A named call locks one fence row, so that statement stays under the escalation threshold even before that setting. A page lock or a table lock is not held across the named call.

A closed row is not deleted when `await_store_call/2` returns. Deleting it then would let a late call still in a mailbox insert a new `in_flight` row and write after shred or after an epoch change. The closed row stays until a late start of that `CallId` is already refused. After the epoch advances, the old epoch is refused. After shred, the blocked id or a blocked ancestor is refused. The durable block stays after the keys are deleted. The waiter returning does not clear that block.

## Smallest addition that can name the call

The store must publish the name where another store process can see it. A name kept only in the original store process disappears when that process dies, and it is invisible to a leader on another node.

The session lock is taken before the row becomes visible as `in_flight`. Publishing `in_flight` first is not allowed. If the row were visible while the lock was still free, a waiter could read that free lock as "call finished", return `ok`, and a late commit could still land after the wrapper connection died mid-write.

Named writes and `await_store_call/2` use a direct database connection. A transaction pooler, including PgBouncer in transaction mode and any pool that returns the server session between transactions, is not allowed. Session locks are session state. A pooler can move that session to another client, and the lock would no longer prove that the write session has ended.

Smallest addition, without changing C# SQL:

1. A store-owned table, created by this library's own schema step. It is not a copied C# SQL file. The row is keyed by `CallId` and records the customer, the epoch, and `in_flight`, `finished`, or `closed`. The customer column is what the per-customer cap counts.
2. The named write opens a direct connection. Registration takes a shared lock on the fence row in one transaction. Then it takes the session lock for `CallId` on that connection. The session lock is held before any row for that id is visible as `in_flight`. A call already registered under the wrapper's shared lock does not take that shared fence lock again.
3. In that same transaction, while the shared fence lock is held, the named call refuses a `CallId` from an old epoch, refuses the id or any blocked ancestor, refuses a `closed` or `finished` id, and inserts `in_flight`. The checks and the insert commit together. A refused call does not write. The shared fence lock is not upgraded to exclusive.
4. The existing write SQL runs on the same connection that holds the session lock. The wrapper still holds its shared fence lock. The registered call continues while that lock is held. It does not take a new shared lock, and it does not wait for an exclusive lock.
5. Scavenge, purge, and a `$deleted` append of that named call run on that same locking connection. The same session lock stays held until those follow-up writes have finished. The call is not finished, and the lock is not released, before that.
6. When that call finishes, the store marks the row `finished` and then releases the lock.
7. If the locking session dies, the database releases the session lock only after that session's transaction has committed or aborted. The row may still say `in_flight`. The lock being free, together with that visible `in_flight` row, means the locking session has ended and the call can no longer still commit.
8. If the locking session dies, the store must not retry and must not continue writing for that `CallId`. A new connection must not resume the write.
9. `await_store_call/2` does not poll. If the row is `in_flight`, the waiter blocks on the same session lock. It returns only after it holds that lock, which means the writer released it or the writer session died. It then marks a dead `in_flight` row `finished` and returns `ok`. It does not delete that row.
10. If the row is absent, the call may still be taking the lock, or it may never have been sent. The waiter takes the session lock for that `CallId`. It does not write `closed` without that lock. After it holds the lock, it writes `closed` only if the row is still absent. A later named write that already holds the lock sees `closed`, sees an old epoch, or sees the id or an ancestor blocked, and refuses before it writes. If the write published `in_flight` first, the waiter sees that row and blocks on the lock. The unique key decides the race. The waiter does not delete the closed row when it returns.

The waiter never treats a free lock as finished when the row is absent. Absence means the call has not published `in_flight`. The close in step 10 refuses a late start while that closed row remains. The old-epoch refusal stops a late start after the epoch has advanced. The block refusal, including a blocked ancestor, stops a late start after shred.

The session lock is dialect SQL in the Erlang store, not an edit to a copied C# file:

- PostgreSQL: `pg_advisory_lock` / `pg_advisory_unlock`, held on the write connection.
- MySQL: `GET_LOCK` / `RELEASE_LOCK`, held on the write connection.
- SQL Server: `sp_getapplock` / `sp_releaseapplock`, held on the write connection.
- SQLite: the write connection keeps a reserved lock, or an equivalent exclusive claim, until the store call has finished. A second connection waits on that claim.

A lock wait that ends without the waiter holding the lock is not `ok`. The waiter does not sleep and re-read the row.

### Deadlock retry

The current PostgreSQL append retry opens a new connection after `40P01`. A named append must not use that path.

- If the locking connection is still alive and still holds the lock, a deadlock retry may run only on that same connection.
- If the locking session died, retry is forbidden and further writing for that `CallId` is forbidden.
- The unnamed `append_to_stream/4` may keep today's retry. A hierarchical writer must not call that arity.

### Scavenge, delete, and metadata on the locking connection

A named write is finished only when every write that call still performs has finished. The same session lock covers that whole call. Scavenge of a named call runs on the locking connection. Holding the lock on one connection while scavenge runs on another is forbidden. If the original connection dies, the lock is released, and a scavenge on a new connection could still commit. Today's MySQL path opens a new connection for scavenge. A named MySQL call runs that scavenge on the locking connection.

- PostgreSQL named append does not use asynchronous scavenge. The scavenge that belongs to that call runs on the locking connection while that session still holds the lock. The named call does not return, and the lock is not released, until that scavenge has finished.
- MySQL named append and named metadata write run scavenge on the locking connection. The lock stays held until that scavenge has finished.
- SQL Server named append and named metadata write keep the lock held through `maybe_purge`, and that purge runs on the locking connection.
- SQLite named writes keep the lock held through scavenge and through `$deleted` appends that follow a delete, on the store connection that holds the claim.
- A named delete stream or named delete message keeps the lock held until the delete and any `$deleted` append of that call have committed or aborted.
- A named metadata write keeps the lock held until the metadata write and any scavenge or purge of that call have committed or aborted.

After `await_store_call/2` returns `ok`, that named delete or metadata write cannot still commit, and no scavenge or `$deleted` append of that call can still commit.

### Read-triggered scavenge

A read-triggered scavenge is not a named call and is not an already registered call. It takes a new shared lock on the fence row first, and exclusive-lock priority applies to that new lock. The shared fence lock does not stop a marker insert, because that insert writes the marker row. Before the scavenge deletes, it claims the same unique logical id. If the marker row is absent, the scavenge inserts a claim row for that logical id. If the marker row exists, the scavenge does not start. A writer insert that conflicts with the claim is refused. The scavenge deletes the claim when it finishes. It starts only while the shared fence lock is held, and only if neither the id nor any ancestor is blocked. It runs on the connection that holds the fence lock, and it keeps that lock until the scavenge finishes. If that fence connection dies, the database ends the scavenge with that session. A scavenge on another connection is not allowed. A marker cannot be inserted after the claim and before the scavenge finishes. The scavenge does not delete a message the copy still needs, and it does not race the shred.

### Call table schema and growth

The call table lives in the same schema as the streams that store handle writes.

- A customer store puts the table in the customer schema.
- A control store puts the table in the control schema.
- The table does not live in a separate database.
- MySQL has no schema prefix. The table lives in the same database as the streams that store writes.

`in_flight` rows are never deleted by cleanup or by the growth bound.

A finished or closed row is deleted only when the marker row that named it is gone and a late start of that `CallId` is already refused. The waiter returning leaves the row in place. A finished call has already run, so that call cannot start late. Its row may be deleted when the marker is gone. After that deletion, a hierarchical writer still uses a new nonce for each call. A closed call may still be in a mailbox. Its row stays until the named call refuses that `CallId` because the epoch is old, or because the id or an ancestor is blocked. A finished row is cleaned when its marker is gone, during the same epoch, so finished rows do not fill a shared customer schema.

The cap is per customer. Each call row stores the customer. This note proposes 10 000 rows per customer. A customer store refuses a new named write for one customer when that customer already has 10 000 call rows. Other customers in the same schema keep writing. A control store has its own cap of 10 000 rows. The caps are approval items. Dropping an `in_flight` row to make room is not allowed.

### In-memory store

The in-memory store has no database session. The live store process records `CallId` in its own state. `await_store_call/2` on that pid waits until the serialized call has finished. The wait does not poll. If that pid is dead, the call cannot still commit, and the wait returns `ok` only after the id is recorded closed. The closed record stays until a late start of that `CallId` is refused. An in-memory store is a test store. The hierarchical design's fence is a SQL fence.

### Wait errors

The wait has no success timeout. A timeout that returned before the call finished would let the epoch advance while the call could still commit. The caller of `await_store_call/2` may stop waiting. Stopping is not proof that the call finished.

A database error during the wait is `{error, Reason}`. It is not `ok`.

## How each write is covered

**Append.** The hierarchical writer chooses `CallId`, including the current epoch, inserts it on the marker row, and calls `append_to_stream/5`. Registration takes the shared fence lock, then the session lock. In one transaction it refuses an old epoch, refuses the id or any blocked ancestor, refuses a closed row, and inserts `in_flight`. The wrapper keeps holding its shared fence lock. The registered call does not take a new shared lock and does not wait for an exclusive lock. It then runs the existing append SQL on that locking connection, finishes scavenge on that same connection, marks the call finished, releases the session lock, and returns. If the wrapper dies, the next leader awaits `CallId`. The epoch stays unchanged until that wait returns. If the locking session dies, the append is not retried on a new connection.

**Delete stream.** Same session lock and the same fence transaction around `delete_stream/4`, including refusal of an old epoch and of the id or any blocked ancestor. The wait covers the stream delete, the metadata-stream delete, and any `$deleted` append that the same store call still performs. After the waiter is told the call finished, that delete cannot still commit.

**Delete message.** Same order around `delete_message/4`, including refusal of an old epoch and of the id or any blocked ancestor. The SQL operation is `delete_stream_message` on MySQL and SQL Server. The wait covers the delete and the `$deleted` append when tracking is on. After the waiter is told the call finished, that delete cannot still commit.

**Metadata write.** Same order around `set_stream_metadata/7`, including refusal of an old epoch and of the id or any blocked ancestor. The wait covers the metadata write and any scavenge or purge that belongs to the same call, on the locking connection. After the waiter is told the call finished, that metadata write cannot still commit.

## Upgrade

When this API is later implemented, each changed application ships a tested `.appup` from its published versions since 1.1.0.

The store `gen_server` is updated with `{update, StoreModule}`. Suspend waits until `handle_call` returns, so an in-flight named call finishes and releases its session lock before the module loads.

If process state gains a call map, the instruction is `{update, Mod, {advanced, Extra}}` and a real `code_change/3`. Upgrade adds an empty map. Downgrade refuses while a named call is in flight, and otherwise drops the map. The stubs already in `sql_stream_store_sqlite_store` and `sql_stream_store_in_memory_store` do not run for `{update, Mod}`. `sql_stream_store_postgres_store`, `sql_stream_store_mysql_store`, and `sql_stream_store_mssql_store` have no `code_change/3` today. A state change requires adding one. `code_change` does not treat a missing in-memory call record as a finished store call. The durable call row and the session lock stay the source of truth.

SQL store durable state is the call table and the session lock. Upgrade does not drop the table. Downgrade refuses while any row is `in_flight`.

A common appup cannot name a store module. If `sql_stream_store_common` changes, the store application suspends its store callback in the same relup before the common modules load.

This document does not change any version and does not publish to Hex.

## Semver

An additive API is a minor bump unless an existing call changes meaning.

This proposal leaves `append_to_stream/4`, `delete_stream/3`, `delete_message/3`, and `set_stream_metadata/6` with their current meaning for non-hierarchical callers. It adds optional callbacks: `await_store_call/2` and the named functions. An existing adapter that does not export them still loads. A hierarchical writer must use the named functions. That requirement is on the hierarchical caller. It does not change the meaning of the existing arities. Aron approved the store packages going from 1.1.0 to 1.2.0, when the API is later implemented. `sql_stream_store_http` stays on 1.2, because the HTTP client does not wait on calls in v1.

| Package | Current version | Approved version |
| --- | --- | --- |
| `sql_stream_store_common` | 1.1.0 | 1.2.0 |
| `sql_stream_store_postgres` | 1.1.0 | 1.2.0 |
| `sql_stream_store_mysql` | 1.1.0 | 1.2.0 |
| `sql_stream_store_mssql` | 1.1.0 | 1.2.0 |
| `sql_stream_store_sqlite` | 1.1.0 | 1.2.0 |
| `sql_stream_store_in_memory` | 1.1.0 | 1.2.0 |
| `sql_stream_store_http` | 1.2.0 | 1.2.0 |

If an existing arity is later required to register a call id, that changes the meaning of a current call and is a major bump. This note does not propose that.

## Decisions

Aron approved this design on 2027-01-02 21:40. `await_store_call/2` is still not a landed API. This document does not change versions, tags, or Hex.

1. The design note is accepted. Point 39 stays as written: `in_flight` is inserted in the same transaction that locks the fence row and checks the epoch, the block, and the closed row; a waiter that sees no row takes the session lock before it writes `closed`; the store reads the fence, marker, and block tables through a callback; each call row stores the customer; the block check covers blocked ancestors; a read-triggered scavenge ends if the fence connection dies. Point 40 is written in items 17 through 19.
2. Add `await_store_call/2`, returning only when the named call can no longer commit or abort a further write.
3. `CallId` carries the epoch. The marker row stores that id. The current store cannot name a call after the caller dies.
4. Add the named functions `append_to_stream/5`, `delete_stream/4`, `delete_message/4`, and `set_stream_metadata/7`. Leave the current arities unchanged for non-hierarchical callers. A hierarchical writer must use the named functions and must not use the current arities.
5. The new callbacks are optional. An existing adapter that does not export them still loads. Hierarchical mode refuses to start on an adapter that lacks them.
6. Add a store-owned call table, and the dialect session lock in Erlang. Neither change edits a copied C# SQL file. Each row stores the customer. The named call reads the current epoch from the fence row and refuses an old epoch. The named call also reads the durable block and refuses the id or any blocked ancestor.
7. Take the shared fence lock, then the session lock, before the row becomes visible as `in_flight`. If the locking session dies, forbid retry and forbid further writing for that `CallId`. A named PostgreSQL append must not retry on a new connection.
8. A closed row is not deleted when the waiter returns. The closed row stays until a late start of that `CallId` is refused.
9. Scavenge, purge, and `$deleted` appends of a named call run on the locking connection, including MySQL. A named delete or metadata write cannot commit after the waiter has been told the call finished. Named PostgreSQL append does not use asynchronous scavenge.
10. The wait blocks on the session lock and does not poll. Named writes and the wait use a direct database connection. Transaction poolers are not allowed.
11. The call table lives in the customer schema for a customer store and in the control schema for a control store. On MySQL it lives in the same database as the streams. A finished or closed row is deleted only when its marker is gone and a late start is refused. The cap is 10 000 rows per customer, and 10 000 rows for a control store. One customer at its cap does not stop another customer's writes. `in_flight` rows are not dropped to make room.
12. `await_store_call/2` has no success timeout. A database error is not success.
13. The HTTP client does not wait on calls in v1. `sql_stream_store_http` stays on 1.2.
14. The store packages go from 1.1.0 to 1.2.0, when the API is implemented, with tested `.appup` and `code_change` where process state changes. Agents do not publish to Hex.
15. No copied C# SQL file changes.
16. Named-call registration takes a shared lock on the fence row: `FOR SHARE`, or the dialect equivalent. The wrapper holds that shared lock while it waits for the named call. A call already registered under that lock continues under it and does not take a new shared lock. Shred, epoch change, and rotation take an exclusive lock and wait for shared holders. The fence lock is taken before the session lock. A shared holder does not upgrade that lock to exclusive. On MySQL, a later `FOR UPDATE` upgrades the shared record lock, and two such upgrades can deadlock. On SQL Server, a later exclusive request converts the shared lock, and two such conversions can deadlock. A named call does not upgrade or convert the shared fence lock.
17. The marker is its own row, with a unique logical id. The wrapper inserts that row before the store call. A conflict refuses the new write and does not overwrite the marker. The fence row stays shared-locked for named calls. A read-triggered scavenge claims that same logical id before it deletes.
18. The wrapper holds the shared fence lock while it waits for the named call. A call already registered under that shared lock continues under it. It does not take a new shared lock, and it does not wait for an exclusive lock. Exclusive-lock priority applies only to a new registration. A new registration that arrives after the exclusive wait starts backs off and retries after the exclusive operation finishes. A new MySQL registration detects a waiting exclusive request with one read of `performance_schema.data_locks`. That read is not repeated.
19. MySQL fence and marker transactions use `READ COMMITTED`, and the locks are primary-key lookups, so a gap lock does not block another logical id. SQL Server fence and marker locks use `ROWLOCK`, and lock escalation is disabled on those tables.

## Out of scope

- Implementing `await_store_call/2` or the named write functions.
- Changing versions, tags, or Hex.
- Changing any SQL file copied from the C# library.
- Merging this note.
- Changing the crypto fence or the actors handover. Those stay in their own design notes.

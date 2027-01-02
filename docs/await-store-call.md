# Await an in-flight store call

Design note only. This is not a landed API. No library code, SQL, versions, tags, or Hex packages change in this document. A reviewer reads this before any implementation. Do not merge this note as if the API already exists.

This revision answers Granskaren's review of store head `314bb3a`, together with crypto head `e4fc9c6` and actors head `4b8d8cf`. Points 33, 34, and 35, and the minors named in that review, are written below.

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
- The store call is not cancelled. On the SQL stores, `gen_server:call` delivers the request to the store process. That process continues the call after the caller has died, and the reply is discarded.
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

PostgreSQL scavenge after append is asynchronous by default. `maybe_scavenge/2` sends `{scavenge, Info}` to the store process and the append call returns. The scavenge then runs in `handle_info`, on a new connection, in `do_scavenge/2`. MySQL scavenges on a new connection after the append or metadata connection is closed. SQL Server purges after the append connection is closed. SQLite scavenges on the store's own connection.

An empty append with expected version at least 0 reads the head and returns. It writes nothing. A named call still has to cover that path, because the caller cannot tell from the outside whether the store treated the batch as empty.

The HTTP client is a store handle too. Its writes run in the caller process after a short checkout. This note's wait is aimed at the SQL stores the crypto wrapper calls. Whether the HTTP client must offer the same wait is an approval item.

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

`CallId` is a binary chosen by the caller. `await_store_call/2` returns `ok` only when that named call can no longer commit or abort any further write. That includes a call whose write transaction committed, a call whose write transaction aborted, and a call that was closed before it started and is refused if it arrives later. The wait does not return the original append, delete, or metadata result. The original caller is gone. The next leader needs to know that the call has finished. A read after `ok` may then observe the outcome, because the call can no longer still commit.

`await_store_call/2` uses the existing write SQL for the named call. It does not change the copied C# scripts, functions, or procedures. The wait itself is new Erlang code.

The existing arities stay as they are, for callers that are not hierarchical writers. They do not register a call id. A hierarchical writer must use the named functions below. A hierarchical writer must not call `append_to_stream/4`, `delete_stream/3`, `delete_message/3`, or `set_stream_metadata/6`. Those arities cannot be named after the caller dies, and the epoch wait cannot see them.

Proposed named functions, each taking the caller-chosen `CallId` as the last argument:

```erlang
append_to_stream(Store, StreamId, ExpectedVersion, Messages, CallId).
delete_stream(Store, StreamId, ExpectedVersion, CallId).
delete_message(Store, StreamId, MessageId, CallId).
set_stream_metadata(Store, StreamId, ExpectedVersion, MaxAge, MaxCount, MetadataJson, CallId).
```

The crypto fence marker today names the writer and the epoch. For this wait, the wrapper also stores `CallId` in that marker before it calls the store. The next leader reads `CallId` from the marker and calls `await_store_call/2`. The leader clears the marker only after that wait returns `ok`, and only then advances the epoch.

`CallId` is unique for the life of that store database. The caller creates it before the fence marker is committed. Reuse of a finished or closed id is refused.

## Smallest addition that can name the call

The store must publish the name where another store process can see it. A name kept only in the original store process disappears when that process dies, and it is invisible to a leader on another node.

The session lock is taken before the row becomes visible as `in_flight`. Publishing `in_flight` first is not allowed. If the row were visible while the lock was still free, a waiter could read that free lock as "call finished", return `ok`, and a late commit could still land after the wrapper connection died mid-write.

Named writes and `await_store_call/2` use a direct database connection. A transaction pooler, including PgBouncer in transaction mode and any pool that returns the server session between transactions, is not allowed. Session locks are session state. A pooler can move that session to another client, and the lock would no longer prove that the write session has ended.

Smallest addition, without changing C# SQL:

1. A store-owned table, created by this library's own schema step. It is not a copied C# SQL file. The row is keyed by `CallId` and records `in_flight`, `finished`, or `closed`.
2. The named write opens a direct connection and takes the session lock for `CallId` on that connection. The lock is held before any row for that id is visible as `in_flight`.
3. Only after that lock is held, the store inserts `in_flight` and commits that row. If the id is already `closed` or `finished`, the write is refused and no stream write runs.
4. The existing write SQL runs on the same connection that holds the lock.
5. The same session lock stays held through every follow-up write of that named call, including scavenge, purge, and a `$deleted` append that happens after the delete transaction commits. The call is not finished, and the lock is not released, until those follow-up writes have finished.
6. When that call finishes, the store marks the row `finished` and then releases the lock.
7. If the locking session dies, the database releases the session lock only after that session's transaction has committed or aborted. The row may still say `in_flight`. The lock being free, together with that visible `in_flight` row, means the locking session has ended and the call can no longer still commit.
8. If the locking session dies, the store must not retry and must not continue writing for that `CallId`. A new connection must not resume the write.
9. `await_store_call/2` does not poll. If the row is `in_flight`, the waiter blocks on the same session lock. It returns only after it holds that lock, which means the writer released it or the writer session died. It then marks a dead `in_flight` row `finished` and returns `ok`.
10. If the row is absent, the call may still be taking the lock, or it may never have been sent. The waiter inserts `closed` for that `CallId` if the row is still absent. A later named write that already holds the lock sees `closed` and refuses before it writes. If the write published `in_flight` first, the waiter sees that row and blocks on the lock. The unique key decides the race. After `closed` is committed, the call cannot start.

The waiter never treats a free lock as finished when the row is absent. Absence means the call has not published `in_flight`. The close in step 10 is what stops a late start.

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

### Scavenge, delete, and metadata under the same lock

A named write is finished only when every write that call still performs has finished. The same session lock covers that whole call.

- PostgreSQL named append does not use asynchronous scavenge. The scavenge that belongs to that call runs while the locking session still holds the lock. The named call does not return, and the lock is not released, until that scavenge has finished. Today's default, where append returns and scavenge runs later in `handle_info`, would let the waiter see the call finished while a delete could still commit.
- MySQL named append and named metadata write keep the lock held while scavenge runs, including the scavenge that today opens a new connection after the write connection closes.
- SQL Server named append and named metadata write keep the lock held through `maybe_purge`.
- SQLite named writes keep the lock held through scavenge and through `$deleted` appends that follow a delete.
- A named delete stream or named delete message keeps the lock held until the delete and any `$deleted` append of that call have committed or aborted.
- A named metadata write keeps the lock held until the metadata write and any scavenge or purge of that call have committed or aborted.

After `await_store_call/2` returns `ok`, that named delete or metadata write cannot still commit, and no scavenge or `$deleted` append of that call can still commit.

A store-internal delete started by a read, with no `CallId`, is not a wrapper call and has no fence marker. This proposal does not name those internal calls. The fence wait names the wrapper's append, delete stream, delete message, and metadata write.

### Call table schema and growth

The call table lives in the same schema as the streams that store handle writes.

- A customer store puts the table in the customer schema.
- A control store puts the table in the control schema.
- The table does not live in a separate database.
- MySQL has no schema prefix. The table lives in the same database as the streams that store writes.

`in_flight` rows are never deleted by the growth bound. A finished or closed row may be deleted only after no fence marker names that `CallId` and the epoch that used it has advanced. If the table still holds more than 10 000 rows after that deletion, a new named write is refused. The cap is an approval item. Dropping an `in_flight` row to make room is not allowed.

### In-memory store

The in-memory store has no database session. The live store process records `CallId` in its own state. `await_store_call/2` on that pid waits until the serialized call has finished. The wait does not poll. If that pid is dead, the call cannot still commit, and the wait returns `ok` only after the id is recorded closed. An in-memory store is a test store. The hierarchical design's fence is a SQL fence.

### Wait errors

The wait has no success timeout. A timeout that returned before the call finished would let the epoch advance while the call could still commit. The caller of `await_store_call/2` may stop waiting. Stopping is not proof that the call finished.

A database error during the wait is `{error, Reason}`. It is not `ok`.

## How each write is covered

**Append.** The hierarchical writer chooses `CallId`, stores it on the fence marker, and calls `append_to_stream/5`. The store takes the session lock, publishes `in_flight`, runs the existing append SQL on that locking connection, finishes any scavenge that belongs to this call under the same lock, marks the call finished, releases the lock, and returns. If the wrapper dies, the next leader awaits `CallId`. The epoch stays unchanged until that wait returns. If the locking session dies, the append is not retried on a new connection.

**Delete stream.** Same lock-then-publish order around `delete_stream/4`. The wait covers the stream delete, the metadata-stream delete, and any `$deleted` append that the same store call still performs. After the waiter is told the call finished, that delete cannot still commit.

**Delete message.** Same order around `delete_message/4`. The SQL operation is `delete_stream_message` on MySQL and SQL Server. The wait covers the delete and the `$deleted` append when tracking is on. After the waiter is told the call finished, that delete cannot still commit.

**Metadata write.** Same order around `set_stream_metadata/7`. The wait covers the metadata write and any scavenge or purge that belongs to the same call. After the waiter is told the call finished, that metadata write cannot still commit.

## Upgrade

When this API is later implemented, each changed application ships a tested `.appup` from its published versions since 1.1.0.

The store `gen_server` is updated with `{update, StoreModule}`. Suspend waits until `handle_call` returns, so an in-flight named call finishes and releases its session lock before the module loads.

If process state gains a call map, the instruction is `{update, Mod, {advanced, Extra}}` and a real `code_change/3`. Upgrade adds an empty map. Downgrade refuses while a named call is in flight, and otherwise drops the map. The stubs already in `sql_stream_store_sqlite_store` and `sql_stream_store_in_memory_store` do not run for `{update, Mod}`. `sql_stream_store_postgres_store`, `sql_stream_store_mysql_store`, and `sql_stream_store_mssql_store` have no `code_change/3` today. A state change requires adding one.

SQL store durable state is the call table and the session lock. Upgrade does not drop the table. Downgrade refuses while any row is `in_flight`.

A common appup cannot name a store module. If `sql_stream_store_common` changes, the store application suspends its store callback in the same relup before the common modules load.

This document does not change any version and does not publish to Hex.

## Semver

An additive API is a minor bump unless an existing call changes meaning.

This proposal leaves `append_to_stream/4`, `delete_stream/3`, `delete_message/3`, and `set_stream_metadata/6` with their current meaning for non-hierarchical callers. It adds `await_store_call/2` and the named functions. A hierarchical writer must use the named functions. That requirement is on the hierarchical caller. It does not change the meaning of the existing arities. That is a minor bump, when the API is later implemented:

| Package | Current version | Proposed bump |
| --- | --- | --- |
| `sql_stream_store_common` | 1.1.0 | 1.2.0 |
| `sql_stream_store_postgres` | 1.1.0 | 1.2.0 |
| `sql_stream_store_mysql` | 1.1.0 | 1.2.0 |
| `sql_stream_store_mssql` | 1.1.0 | 1.2.0 |
| `sql_stream_store_sqlite` | 1.1.0 | 1.2.0 |
| `sql_stream_store_in_memory` | 1.1.0 | 1.2.0 |
| `sql_stream_store_http` | 1.2.0 | 1.3.0, only if the HTTP client must implement the new callback |

If an existing arity is later required to register a call id, that changes the meaning of a current call and is a major bump. This note does not propose that.

## Approval items for Aron

1. Accept this document as a design note. `await_store_call/2` is not a landed API.
2. Add `await_store_call/2`, returning only when the named call can no longer commit or abort a further write.
3. The caller names the call with a `CallId` chosen before the store call. The crypto fence marker stores that id. The current store cannot name a call after the caller dies.
4. Add the named functions `append_to_stream/5`, `delete_stream/4`, `delete_message/4`, and `set_stream_metadata/7`. Leave the current arities unchanged for non-hierarchical callers. A hierarchical writer must use the named functions and must not use the current arities.
5. Add a store-owned call table, and the dialect session lock in Erlang. Neither change edits a copied C# SQL file. The table is a schema addition and needs explicit approval.
6. Take the session lock before the row becomes visible as `in_flight`. If the locking session dies, forbid retry and forbid further writing for that `CallId`. A named PostgreSQL append must not retry on a new connection.
7. Keep that same session lock held through scavenge, purge, and `$deleted` appends of the named call. A named delete or metadata write cannot commit after the waiter has been told the call finished. Named PostgreSQL append does not use asynchronous scavenge.
8. The wait blocks on the session lock and does not poll. Named writes and the wait use a direct database connection. Transaction poolers are not allowed.
9. The call table lives in the customer schema for a customer store and in the control schema for a control store. On MySQL it lives in the same database as the streams. Finished and closed rows are deleted only after no fence marker names them. New named writes are refused above 10 000 remaining rows. `in_flight` rows are not dropped to make room.
10. `await_store_call/2` has no success timeout. A database error is not success.
11. A missing id is closed by the waiter, and a later write with that id is refused.
12. Whether `sql_stream_store_http` must implement the same wait.
13. Minor version bumps in the table above, only when the API is implemented, with tested `.appup` and `code_change` where process state changes. Agents do not publish to Hex.
14. No copied C# SQL file changes.

## Out of scope

- Implementing `await_store_call/2` or the named write functions.
- Changing versions, tags, or Hex.
- Changing any SQL file copied from the C# library.
- Merging this note.
- Changing the crypto fence or the actors handover. Those stay in their own design notes.

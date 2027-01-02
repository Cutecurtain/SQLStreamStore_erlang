# Await an in-flight store call

Design note only. This is not a landed API. No library code, SQL, versions, tags, or Hex packages change in this document. A reviewer reads this before any implementation. Do not merge this note as if the API already exists.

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
| Append | `append_to_stream/4` | One append. PostgreSQL runs `append_to_stream`. MySQL calls the append procedures in one transaction. SQL Server runs the append script. SQLite appends in `BEGIN` / `COMMIT`. After a successful append the store may scavenge before the call returns. |
| Delete stream | `delete_stream/3` | The stream delete, and the metadata-stream delete, in the store's transaction. SQLite then appends `$deleted` messages after that transaction commits, still inside the same store call. |
| Delete message | `delete_message/3` | The message delete, and the `$deleted` append when deletion tracking is on. |
| Metadata write | `set_stream_metadata/6` | The metadata function or procedure. PostgreSQL and MySQL then scavenge the data stream before the call returns. SQL Server may purge before the call returns. |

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

The existing arities stay as they are. They do not register a call id. A hierarchical writer that must be awaited uses the new arities below. An old arity cannot be named after its caller dies.

Proposed new arities, each taking the caller-chosen `CallId` as the last argument:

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

Smallest addition, without changing C# SQL:

1. A store-owned table, created by this library's own schema step. It is not a copied C# SQL file. The row is keyed by `CallId` and records `in_flight`, `finished`, or `closed`.
2. The named write inserts `in_flight` and commits that row before it runs the existing write SQL. The insert is visible to other connections while the write is still running.
3. On the same database session that runs the write, the store holds a session lock named by `CallId` until the whole store call has finished. The lock covers the write transaction and the follow-up work that the same call still performs, including scavenge and a `$deleted` append that happens after the delete transaction commits.
4. When that call finishes, the store marks the row `finished` and releases the lock.
5. If the session dies, the database releases the session lock only after that session's transaction has committed or aborted. The row may still say `in_flight`. The lock being free, together with that row, means the call can no longer still commit.
6. `await_store_call/2` waits until the named call is `finished`, or until the row is `in_flight` and the session lock is free. It then marks a dead `in_flight` row `finished` and returns `ok`.
7. If the row is absent, the call may still be in a store mailbox, or it may never have been sent. The waiter inserts `closed` for that `CallId` if the row is still absent. A later named write with that id is refused. If the write inserted `in_flight` first, the waiter sees that row and waits. The unique key decides the race. After `closed` is committed, the call cannot start.

The session lock is dialect SQL in the Erlang store, not an edit to a copied C# file:

- PostgreSQL: `pg_advisory_lock` / `pg_advisory_unlock`, held on the write connection.
- MySQL: `GET_LOCK` / `RELEASE_LOCK`, held on the write connection.
- SQL Server: `sp_getapplock` / `sp_releaseapplock`, held on the write connection.
- SQLite: the write connection keeps a reserved lock, or an equivalent exclusive claim, until the store call has finished. A second connection waits on that claim.

The in-memory store has no database session. The live store process records `CallId` in its own state. `await_store_call/2` on that pid waits until the serialized call has finished. If that pid is dead, the call cannot still commit, and the wait returns `ok` only after the id is recorded closed so a new process cannot be confused with the dead one. An in-memory store is a test store. The hierarchical design's fence is a SQL fence.

The wait has no success timeout. A timeout that returned before the call finished would let the epoch advance while the call could still commit. The caller of `await_store_call/2` may stop waiting. Stopping is not proof that the call finished.

A database error during the wait is `{error, Reason}`. It is not `ok`.

## How each write is covered

**Append.** The wrapper chooses `CallId`, stores it on the fence marker, and calls `append_to_stream/5`. The store claims `CallId`, runs the existing append SQL, finishes any scavenge that this call performs, marks the call finished, and returns. If the wrapper dies, the next leader awaits `CallId`. The epoch stays unchanged until that wait returns.

**Delete stream.** Same claim around `delete_stream/4`. The wait covers the stream delete, the metadata-stream delete, and any `$deleted` append that the same store call still performs.

**Delete message.** Same claim around `delete_message/4`. The SQL operation is `delete_stream_message` on MySQL and SQL Server. The wait covers the delete and the `$deleted` append when tracking is on.

**Metadata write.** Same claim around `set_stream_metadata/7`. The wait covers the metadata write and any scavenge or purge that the same store call performs before it returns.

A store-internal delete, such as max-age or max-count scavenging started by a read, is not a wrapper call and has no fence marker. This proposal does not name those internal calls. The fence wait names the wrapper's append, delete stream, delete message, and metadata write.

## Semver

An additive API is a minor bump unless an existing call changes meaning.

This proposal leaves `append_to_stream/4`, `delete_stream/3`, `delete_message/3`, and `set_stream_metadata/6` with their current meaning. It adds `await_store_call/2` and the named arities. That is a minor bump, when the API is later implemented:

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

A release that changes a running store module needs a tested `.appup`. This document does not change any version and does not publish to Hex.

## Approval items for Aron

1. Accept this document as a design note. `await_store_call/2` is not a landed API.
2. Add `await_store_call/2`, returning only when the named call can no longer commit or abort a further write.
3. The caller names the call with a `CallId` chosen before the store call. The crypto fence marker stores that id. The current store cannot name a call after the caller dies.
4. Add the named arities `append_to_stream/5`, `delete_stream/4`, `delete_message/4`, and `set_stream_metadata/7`. Leave the current arities unchanged.
5. Add a store-owned call table, and the dialect session lock in Erlang. Neither change edits a copied C# SQL file. The table is a schema addition and needs explicit approval.
6. `await_store_call/2` has no success timeout. A database error is not success.
7. A missing id is closed by the waiter, and a later write with that id is refused.
8. Whether `sql_stream_store_http` must implement the same wait.
9. Minor version bumps in the table above, only when the API is implemented. Agents do not publish to Hex.
10. No copied C# SQL file changes.

## Out of scope

- Implementing `await_store_call/2` or the named write arities.
- Changing versions, tags, or Hex.
- Changing any SQL file copied from the C# library.
- Merging this note.
- Changing the crypto fence or the actors handover. Those stay in their own design notes.

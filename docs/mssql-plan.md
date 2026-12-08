# MSSQL port plan

Erlang port of the Microsoft SQL Server provider in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres and MySQL are done.

MSSQL acceptance is green. SQLite is `docs/sqlite-plan.md`. In-memory is `docs/in-memory-plan.md`. HAL is `docs/hal-plan.md`. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`. Do not change the Postgres or MySQL stores, their SQL, or the default `rebar3 ct` factory.

The store to port is `MsSqlStreamStoreV3`. Schema version 3. `MsSqlStreamStore` (v2) is obsolete. Skip it. Do not copy its scripts, its metadata cache, or `Migrate`.

## Goal

One-to-one behavioral parity with the live C# acceptance tests, run against SQL Server.

The contract is `tests/SqlStreamStore.AcceptanceTests`. `MsSqlStreamStoreV3AcceptanceTests` supplies a fixture and adds its own live tests. Reuse `apps/sql_stream_store_acceptance`. Do not fork assertions. Keep the same test names, inputs, and assertions.

The four skipped subscription tests stay skipped, with the same reasons. The two timing tests in the V3 class have no assertions. Neither is the definition of done.

`MigrationTests` migrates a v2 database. Skip it with v2.

## Current state

Already done:

- `sql_stream_store` behaviour, records, sentinels, subscriptions, polling notifier.
- Acceptance suites. A Common Test hook injects `store_factory`.
- Metadata JSON shape and deterministic metadata message ids, in the Postgres and MySQL stores.
- Gap reload and max-age filtering, in those stores. Copy the behavior. Do not lift it into the behaviour.

Not done:

- No MSSQL app, no scripts, no driver.
- Root `rebar.config` always injects the Postgres factory. An MSSQL suite picked up by default `rebar3 ct` would talk to Postgres. Isolate the factory before writing store code.

## What "one-to-one" means

Same rules as the Postgres and MySQL ports.

- Each live C# test is already one Common Test function. The MSSQL app only supplies a factory.
- JSON is compared structurally. Do not require identical whitespace.
- Read-stream theories ignore `Position`. Do not invent stricter checks.
- Errors are `{error, wrong_expected_version}` and `{error, disposed}`.

Message ids in the suite are `00000000-0000-0000-0000-` plus a 12-digit number. Those ids do not exercise `uniqueidentifier` endianness. A spike must, or metadata idempotency will lie.

## Architecture

The scripts own append, expected version, delete, read, and list. Erlang calls them. It does not reimplement them. Idempotency read-back, max-count purge, and max-age filtering are client behavior. They are not in the SQL.

```
apps/sql_stream_store_common/       unchanged behaviour, records, poller
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        unchanged
apps/sql_stream_store_mssql/        odbc store, priv/*.sql
apps/sql_stream_store_acceptance/   reused, not forked
```

Driver is OTP `odbc` plus Microsoft ODBC Driver 18 for SQL Server (`msodbcsql18`). There is no maintained Erlang TDS client that can bind a table-valued parameter. Do not depend on Elixir `tds`. Do not use FreeTDS. FreeTDS does not implement table-valued parameters, and that is what the live permission test exercises.

`odbc` is an OTP application, not a hex package. If `application:ensure_all_started(odbc)` fails, stop and say so. If `odbcinst -q -d` does not list the Microsoft driver, stop and say so. Do not install packages, and do not switch drivers, unless the user asks.

The scripts are batches, not stored procedures. They reference `@streamId`, `@newMessages`, and the rest without declaring them. ADO.NET sends those as `sp_executesql` parameters. The file text stays intact. Do not rewrite `@name` to `?`. A positional marker is a different bind: the same name is used more than once, and one ADO.NET parameter covers every use.

Hold one connection for the call. A failed append and the idempotent read-back share it, inside the same transaction when the caller passed one. Do not return the connection between them.

### Public API

The behaviour is unchanged. Tests keep calling `sql_stream_store:*` on `{store, Module, State}`.

MSSQL-only, not part of the behaviour: `create_schema_if_not_exists/1`, `drop_all/1`, `check_schema/1`, `get_schema_creation_script/1`, `grant_read/2`, `grant_append/2`.

There is no `ScavengeAsynchronously` setting. Do not add one. Max-count purge after append and after set-metadata is synchronous. A purge failure is not swallowed. Unlike MySQL.

There is no fixture knob for deadlock retries. The retry count is hardcoded. Do not make it configurable.

### Sentinels

Same numbers as `sql_stream_store.hrl`. The scripts compare them as ints.

| Name | Value |
|---|---|
| `expected_version` no_stream / any / empty_stream | -3 / -2 / -1 |
| `stream_version` start / end | 0 / -1 |
| `position` start / end | 0 / -1 |
| empty head | -1 |
| schema version | 3 |

V3's first schema version constant is 1. That is only the "table exists, no extended property" path in `CheckSchema`. The expected version is 3.

## Do not copy these habits

- No MySQL `ConvertPosition`. `Messages.Position` is `IDENTITY(0,1)`. Public positions are the column values. Do not subtract 1.
- No per-message `CALL`, and no client batch rule that the first message's existence decides the rest. Idempotency is a read-back after the script fails.
- No MySQL deadlock mapping. Errors `1205` and `1222` are retried. Exhausted retries are rethrown, not `{error, wrong_expected_version}`.
- No scavenge procedure. Max count is a client loop of `delete_message`. Failures propagate.
- No `NULL` deleted-message parameters. When tracking is off, do not append to `$deleted`.
- No Postgres `bpchar` pad, no `__schema__`, no refcursors, no composite array.
- No metadata cache. V3 uses the two-argument base constructor. The cache belonged to the obsolete v2 store. Do not port it.
- No Service Broker, no query notifications. Subscriptions stay on the common poller.
- The empty-append shortcut for `expected_version >= 0` does exist here. That is the base class. MySQL does not have it. Do not skip it, and do not invent a `create_empty_stream` script. V3 has none.

## Client behavior that is not in the SQL

### Stream ids

Same rule as `StreamIdInfo`. If `Guid.TryParse` succeeds, store the original string. Do not normalize a GUID. Otherwise uppercase SHA1 hex of the UTF-8 bytes, no dashes.

Also bind `IdOriginal`, the unhashed id, `NVARCHAR(1000)`. The metadata id is `"$$" ++ Id`, and its original is `"$$" ++ IdOriginal`. Reads return `IdOriginal`. The client never reverses the hash.

The column is `CHAR(42)`. SQL Server equality ignores trailing spaces. Do not copy the Postgres space pad unless the spike shows a miss. Send the raw 36- or 40-character id. Bind it as a Unicode or char value of that length, not a 42-character padded value, until the spike says otherwise.

Public ids must not start with `$`. Internal ids (`$deleted`, `$$...`) bypass that check because they go through the internal append, not the public one. Copy the rule. Do not call the Postgres stream-id module: it pads.

### Message ids

`Messages.Id` is `UNIQUEIDENTIFIER`. The wire layout is mixed-endian, the same bytes as .NET `Guid.ToByteArray()` and the MySQL `Binary16` layout:

`00112233-4455-6677-8899-aabbccddeeff` is

```
33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff
```

Acceptance ids only have non-zero bytes in the last group, so they will not catch a wrong layout. Metadata message ids will. JSON still uses the dashed string.

Prefer the driver's uniqueidentifier type if a round-trip of that GUID comes back as that dashed string. A canonical string bind is acceptable if the dashed form round-trips. Do not invent a third layout. Verify with a query that returns the id as a string, not only as raw bytes.

### Positions

`Messages.Position` starts at 0. `Streams.Position` defaults to `-1`. `Streams.Version` defaults to `-1`.

- Read SQL returns `Position` as stored. Those are the public positions. Do not subtract.
- `ReadHeadPosition` returns `MAX(Messages.Position)`. `NULL` (empty table) becomes `-1`. A single message means the head is `0`.
- `ReadStreamHeadPosition` returns `Streams.Position`. No row becomes `-1`. An existing empty stream is already `-1`.
- `ReadStreamHeadVersion` returns `Streams.Version`. No row becomes `-1`.
- Append returns `SCOPE_IDENTITY()` raw. The first message in an empty database is position `0`. Do not convert append results.
- An empty stream created with expected version any or no-stream and no messages is version `-1`, position `-1`. A test asserts that position is less than `MinPosition` (`0`).

`Prepare` drops and recreates the tables, so identity starts at 0 again. Do not copy the Postgres sequence restart or the MySQL `DELETE` plus `AUTO_INCREMENT` reset.

### How a script is called

Wrap the file text in `sp_executesql`. Declare every parameter the script uses. Do not edit the file.

```
EXEC sp_executesql
  N'<script text, dbo already replaced>',
  N'@streamId CHAR(42), @count INT',
  @streamId = ..., @count = ...
```

Parameter names and types come from the C# calls. List scripts use `@MaxCount`, `@AfterIdInternal`, `@Pattern`. The others use `@streamId`, `@streamIdOriginal`, `@expectedStreamVersion`, `@newMessages`, `@hasMessages`, `@count`, `@streamVersion`, `@position`, `@eventId`, `@messageId`, `@maxAge`, `@maxCount`. Do not rename them.

`@hasMessages` is compared to `1`. Bind `1` or `0`, not the atom `true`.

`@newMessages` is `SqlDbType.Structured`, type name `{schema}.NewStreamMessages`. That type is:

| Column | Notes |
|---|---|
| `StreamVersion` | `INT IDENTITY(0,1)`. The C# client does not set it. |
| `Id` | `UNIQUEIDENTIFIER` |
| `Created` | `DATETIME`. Client-supplied. The fixture always sets the clock, so the column default is not used. |
| `Type` | `NVARCHAR(128)` |
| `JsonData` | `NVARCHAR(max)` |
| `JsonMetadata` | `NVARCHAR(max)`, nullable |

Insert rows in message order and omit `StreamVersion`, so identity assigns `0, 1, 2, ...`. The append scripts add that to the current version. Starting at 1 shifts every version.

If the driver cannot bind a table-valued parameter, a wrapper may `DECLARE @newMessages {schema}.NewStreamMessages` and `INSERT` the rows, then run the original script in the same batch. That is a binding strategy, not an edit of the file. It is allowed only if the call spike shows both of these:

- `SELECT Id` for `00112233-4455-6677-8899-aabbccddeeff` comes back as that string, and the identity values are `0, 1`.
- An append by a user without `EXECUTE` on the type fails with a message that starts with `The EXECUTE permission was denied on the object 'NewStreamMessages'`.

If either fails, stop. Do not edit the SQL. Do not change that assertion. The permission test is live.

Empty any / no-stream passes a null table parameter and `@hasMessages = 0`. The script does not read `@newMessages` on that path. Do not insert a dummy row.

### Append

Pick the script from the expected version:

| Expected version | Script |
|---|---|
| -2 any | `AppendStreamExpectedVersionAny` |
| -3 no_stream | `AppendStreamExpectedVersionNoStream` |
| -1 empty_stream | `AppendStreamExpectedVersion` with `@expectedStreamVersion = -1` |
| `>= 0` | `AppendStreamExpectedVersion` |
| empty list and `>= 0` | no SQL. Return that version and the current head position |

The expected-version script always reads `@newMessages`. It has no `@hasMessages`. Empty-stream with an empty list still calls it, because `-1` is not `>= 0`. Do not special-case that.

The script returns one row: current version, current position, max count. Max count may be null.

After a successful append, if max count is greater than 0, count the messages. If the count is over the limit, read that many oldest messages and delete them one by one. This includes the idempotent-success path. Do not scavenge an empty append that never called SQL.

On the idempotent path the C# client builds `StreamMeta` as `new StreamMeta(maxAge, maxCount)` while the constructor is `(maxCount, maxAge)`. The value passed to the purge is the row's max age. Do not "fix" the swap. The non-idempotent path uses the max count column from the append result. Match both.

Deadlock is SQL Server error `1205` or `1222`. The loop allows two attempts, then rethrows. It is not configurable. Only the three append scripts go through it. Delete is not retried. A retry uses the same connection and the same transaction the caller passed. Do not open a new transaction to make the retry succeed.

Wrong expected version is message text `WrongExpectedVersion`. The expected-version script raises that with `RAISERROR`. Match the text. Delete uses `StartsWith`. Append's expected-version path checks the single error's message for equality.

Unique index violation is error `2601`.

- `IX_Messages_StreamIdInternal_Id` on the any-version path: read forward from the stored version of the first message id, prefetch off, and compare ids.
- `IX_Streams_Id` on the no-stream path: read forward from version 0 and compare ids.
- Any other `2601` is `{error, wrong_expected_version}`.

Error `2627` is also a unique violation. The client does not map it. Do not add it.

The read-back succeeds only if every new message id is already stored, in order, and the stored page is at least as long as the batch. Otherwise `{error, wrong_expected_version}`. The scripts do not do this. The read-back must see the rows the failed statement wrote, so it stays on that connection.

### Reads

Pass `count + 1`. If that many rows come back, drop the extra and set `is_end` false. `int.MaxValue` count becomes `count - 1` before the call. Backwards from end passes `int.MaxValue` as the version. Read-all backwards from end passes `long.MaxValue` (`9223372036854775807`), not `long.MaxValue - 1`.

A stream read returns two result sets. The first is one row: last version, last position, max age, max count. The SQL always returns that row. If the stream is missing, column 0 is null. That page is not-found: from is the requested start, next version `-1`, last version `-1`, last position `-1`, `is_end` true. Do not treat "no rows" as not-found unless the spike shows the driver drops an all-null row. If it does, stop and fix the read. Do not change the SQL.

The second result set is the messages. Prefetch selects the `*WithData` script. Without prefetch, `JsonData` is loaded later through `ReadMessageData` by stream id and version. Read-all is one result set. It has no header row.

Forwards next position is the last filtered message's position plus 1. The empty-reader path returns the requested position as both from and next. Do not add a guard for a page whose rows were all filtered. The C# code indexes the last filtered message.

Backwards next position is the position of the last row read, including the lookahead row, taken before that row is removed from the page. From position is the first filtered message's position, or `0` if none remain. An empty backwards read returns `0` for both, whatever was requested. Do not "fix" next position to the last returned message.

Stream next version is computed from the messages after the lookahead row is removed and before max-age filtering. Forwards: last of those versions plus 1, or the stream's last version plus 1 if there were none. Backwards: last of those versions minus 1, or `-1` if there were none.

`max_age` on the row feeds the client filter. `$` streams are kept. `null` or `=< 0` is kept. Otherwise `created_utc + max_age` seconds, using the fixture clock. The column is `DATETIME`, not `DATETIME2`. Resolution is about 3.33 ms, rounded to `.000`, `.003`, or `.007`. Compare at that resolution. Do not require microseconds. Always bind `Created` from the fixture clock. Do not omit it and rely on `GETUTCDATE()`.

Expired messages are removed from the page and deleted through `delete_message`, so deletion tracking still runs. Do not `gen_server:call` the store from inside itself. The base-class metadata cache is off, so this filter is the only one. Do not filter twice.

Read-all forwards still does the gap reload: if `is_end` and the page has more than one message, and positions are not contiguous from `from`, wait 3000 ms and read once more. Identity values gap on rollback. The SQL does not do this. Copy the logic already in the other stores.

### Delete

The client owns the transaction. The scripts also contain `BEGIN TRANSACTION` / `COMMIT`. In SQL Server the inner commit does not commit until the outer one does. Do not drop the outer transaction. A script commit is not the isolation boundary.

Expected version: run `DeleteStreamExpectedVersion`. On `WrongExpectedVersion`, roll back and return `{error, wrong_expected_version}`. Otherwise, if tracking is on, append a stream-deleted message to `$deleted` with expected version any. Then delete the `$$` metadata stream with expected version any. Then commit.

Expected version any: delete the stream, append to `$deleted` only if a row was deleted and tracking is on, delete the metadata stream the same way, then commit.

Deleting a stream that has metadata, with tracking on, writes two `$deleted` messages: one for the stream id, one for `$$` plus that id. Match that. Do not merge them.

`DeleteStreamMessage` returns `@@ROWCOUNT`. Append a message-deleted event only when that count is 1 and tracking is on. Same transaction, then commit.

Deletion JSON is the same PascalCase shape as `Deleted.CreateStreamDeletedMessage` / `CreateMessageDeletedMessage`. Message ids there are random. Reuse an existing encoder only if that does not require changing Postgres or MySQL. Otherwise copy the payload shape.

The flag is runtime state. Fixture default is tracking on (`DisableDeletionTracking = false`). `Prepare` sets it back to false. When it is true, do not append. The delete still happens.

The expected-version script compares the latest message version, not `Streams.Version`. An empty stream has no messages, so the comparison fails. Do not "fix" that.

### Metadata and max count

`set_stream_metadata` writes the same JSON the other stores write, same key order, in one transaction with `SetStreamMetadata`:

```
{"StreamId":"...","MaxAge":...,"MaxCount":...,"MetaJson":...}
```

Bind `maxAge` and `maxCount` as integers. C# sends `-1` when the value is null, not SQL `NULL`. `-1` is `=< 0`, so the client filter keeps the message. Do not send `NULL` on this path.

The append scripts also lift `"MaxAge":` and `"MaxCount":` out of the metadata JSON with `CHARINDEX`, and they treat the string `null` as SQL `NULL`. Reordering, pretty-printing, or a comma before `MaxCount` breaks that lift. Do not rewrite those scripts. Do not port the metadata cache.

The public get-metadata path does not call a get-metadata script. It reads the `$$` stream backwards, one message, prefetch on, and parses the JSON.

After the metadata transaction commits, run the same max-count purge, using the `maxCount` argument. Null means do not purge. Failure is not swallowed.

### List streams

Continuation token is the decimal `IdInternal`. Unparseable means `-1`. Scripts are `ListStreamIds`, `ListStreamIdsStartingWith`, `ListStreamIdsEndingWith`. Pass the pattern through. Do not escape `%` or `/` in the client. The acceptance cases cover both.

`ListStreamIds` has no `ORDER BY`. Do not add one. The other two order by `IdInternal`. Ending-with uses `IdOriginalReversed`. That column is computed. Do not maintain it in the client.

The C# list path opens a transaction and disposes it without `Commit`, which rolls the transaction back. Under read-committed snapshot the rows are the same. Do not add a commit. Do not depend on the rollback.

### Subscriptions

Polling notifier already in common. Not a query notification. Default poll is 1000 ms.

Fixture `max_subscription_count` is 500. `min_position` is 0.

### Schema version

Not a row. `sys.extended_properties` name `version`, value `3`, on the `Streams` table. `GetSchemaVersion` returns `0` when the table is missing. `check_schema` scans for the name `version`.

| What is stored | Current | Expected | Match |
|---|---|---|---|
| property `3` | 3 | 3 | yes |
| table missing, script returns `0` | 0 | 3 | no |
| table exists, no property | 1 | 3 | no |

The third row is the v1 path. The live tests cover the first two. Implement the third anyway. It is three lines, and it is what `CheckSchema` does.

### Schema name

One database can hold more than one store. The unit of isolation in the API is the SQL schema, default `dbo`. The fixture also uses one database per store.

`Scripts.cs` does `text.replace("dbo", Schema)`. Copy that replace. It is ordinal and case-sensitive. Do not replace `DBO`. Do not invent `__schema__`. Do not make it identifier-aware. `get_schema_creation_script` for `custom_schema` must equal the file after that replace. The export test compares the strings.

If the schema is not `dbo`, `CREATE SCHEMA` runs first, as its own batch, then `CreateSchema`. The C# text interpolates the name. Test schemas are `dbo`, `abc`, `notcreated`, `custom_schema`, `baz`. Do not add quoting the C# code does not have.

### Clock and session

The fixture clock is injectable. Stream-limit tests move it.

`Created` is `DATETIME` with no time zone. The Linux image is UTC. The first append/read must show `created_utc` round-trips in UTC, at `DATETIME` resolution. If it shifts, set the session. Do not change the image, and do not move to SQL Server 2019 or 2022.

Bind JSON and original ids as `NVARCHAR`. Acceptance data is ASCII, so a varchar bind will not be caught. A non-ASCII id would.

## Scripts

Copy the V3 files the client executes, unchanged, into `apps/sql_stream_store_mssql/priv/`. Do not copy `ScriptsV2/`. Do not copy `CreateSchema_v2.sql`, `Migration_v3.sql`, or `DropTestDBs.sql`. Those exist for the obsolete store and for `Migrate`.

They are not installed as procedures. `CreateSchema.sql` is the only script that creates objects. Send that file as one batch after the `dbo` replace. It has no `GO`. Do not split it on semicolons. It creates the tables, the indexes, the `NewStreamMessages` type, and the extended property. It also turns on `ALLOW_SNAPSHOT_ISOLATION` and `READ_COMMITTED_SNAPSHOT`. Do not duplicate that in the fixture, and do not remove it from the file.

The other files are command text, executed per call, after the same replace.

`DropAll.sql` checks the type with `OBJECT_ID(..., 'U')`. A type is not a user table, so the type may survive. Do not patch the file. `Prepare` is `drop_all` then `create_schema_if_not_exists`. A leftover type is what the script does. The create script's `IF NOT EXISTS` handles it.

## Test harness

Match `SqlServerContainer` and `MsSqlStreamStoreV3Fixture`.

- image `mcr.microsoft.com/mssql/server:2017-latest`
- name `sql-stream-store-tests-mssql`
- host port `11433`, container port `1433`
- `ACCEPT_EULA=Y`
- `SA_PASSWORD=E@syP@ssw0rd`
- user `sa`
- reuse the container if it is already running
- retry connect 30 times, 500 ms apart
- create database retries 3 times, 1 second apart
- one database per fixture, `sss-v3-` plus 32 hex digits
- always bracket the name: `CREATE DATABASE [sss-v3-...]`
- then `ALTER DATABASE [name] SET SINGLE_USER`, `SET COMPATIBILITY_LEVEL=110`, `SET MULTI_USER`

Compatibility level 110 is SQL Server 2012. The scripts use `THROW` and `CONCAT`. Do not raise it. Do not use a newer image. The 2017 image is what the tests run.

Do not pool fixtures. `Prepare` drops and recreates, so identity already starts at 0.

`docker version` must succeed. If the socket is `root:docker` and the session cannot talk to it, stop and say so. Do not change group membership. If port 11433 is already taken by something that is not this container, stop and say so. Do not remap.

The 2017 Linux image exits if the machine has under about 2 GB for it. If the container exits, stop and report the log. Do not switch images. Do not add environment variables the C# fixture does not set unless the image cannot boot at all. The only acceptable addition is the memory the image's own check requires, recorded after that failure.

ODBC Driver 18 defaults to `Encrypt=yes`. `Microsoft.Data.SqlClient` 2.1.2, which this fixture uses, defaults to encrypt off. If the first connect fails on TLS, set `Encrypt=no`. Do not install a certificate. Record the connection string the spike used.

The C# fixture sets `MultipleActiveResultSets=true`. The store does not overlap readers on one connection. Erlang `odbc` does not support MARS. Do not require it. Do not open a second connection to imitate it.

Command timeout default is 30 seconds. Match it. The fixture does not override it.

Copy the MySQL suite wrappers into the MSSQL app. They only delegate to acceptance. `end_per_testcase` in those wrappers calls the MySQL fixture. The copies must call the MSSQL fixture. Do not edit the Postgres or MySQL suites.

The MSSQL app `rebar.config` sets the hook:

```
{store_factory, {sql_stream_store_mssql_fixture, start, []}}
```

Root `rebar3 ct` stays on Postgres. Run MSSQL as that app's CT, not by replacing the root factory. The first smoke test must show the factory is the MSSQL fixture. If the root hook wins, stop and fix hook selection before any store code.

Fixture values: deletion tracking on (`disable_deletion_tracking` false), mutable at runtime; `min_position` 0; `max_subscription_count` 500; injectable clock; schema `dbo` unless a test passes another.

CT groups are the ones already in the acceptance suites: `append_stream`, `read_stream`, `read_all`, `read_head`, `delete_stream`, `delete_message`, `deletion_tracking`, `stream_metadata`, `stream_limits`, `list_streams`, `subscriptions`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres and MySQL `rebar3 ct` stay green after every phase.

### 0. App and Docker

- New app `sql_stream_store_mssql`. Depend on `sql_stream_store_common`. Depend on OTP `odbc`, not a hex driver.
- Copy the V3 scripts the client executes into `priv/`, unchanged.
- Do not register the app on the root CT hook.
- `rebar3 compile` succeeds, Postgres and MySQL included.
- `docker version` succeeds, or stop.
- `odbc` starts and the Microsoft driver is listed, or stop.
- Container module and one smoke test: start, create database, `SELECT 1`.

### 1. Call spike

Stop if any of these fail. Do not write append logic on a broken bind.

- `CreateSchema` installs as one batch. `GetSchemaVersion` returns version 3. A second call does not fail.
- A parameterized `sp_executesql` batch can see `@streamId`. The file text is unchanged.
- `ReadStreamForward` returns both result sets, including the header row of nulls for a missing stream.
- A `NewStreamMessages` value round-trips. Identity in that value is `0` then `1`. The no-rights error text matches the permission test, or this path is not allowed. See the table-valued parameter rule above.
- `UNIQUEIDENTIFIER` for `00112233-4455-6677-8899-aabbccddeeff` reads back as that dashed string.
- A 36-character id matches `CHAR(42)` without padding. Record it if it does not.
- `NVARCHAR(max)` longer than 8000 characters round-trips. ODBC long data is a common truncation.
- `created_utc` round-trips in UTC, at `DATETIME` resolution.
- `Encrypt=no` is recorded if TLS was the reason the first connect failed.

### 2. Schema, append, read stream

Stream id module. Append, including the empty-list shortcut, the idempotent read-back, and the max-count purge. Read stream forwards and backwards, prefetch and `ReadMessageData`. Wrong-expected-version mapping. Deadlock retry at two attempts.

This unblocks the append and read-stream groups.

### 3. Read all and head

No position conversion. Gap reload. Empty head is `-1`. Empty backwards page starts at 0. Backwards next position includes the lookahead row.

### 4. Delete stream, delete message, deletion tracking

One outer transaction. Two `$deleted` messages when the metadata stream existed and tracking is on. No append when tracking is off. `$deleted` payloads stay PascalCase.

### 5. Metadata, max age, max count

Same JSON key order. Null max age and max count are bound as `-1` on `SetStreamMetadata`. Purge after set-metadata. Failures propagate. Clock injection. Max-age filter uses the column on the read row.

### 6. List streams

Including `/` and `%`. Continuation token is `IdInternal`. Do not add `ORDER BY` to `ListStreamIds`.

### 7. Subscriptions

Common poller. The four skipped C# tests stay skipped, with the same reasons.

### 8. MSSQL-only operations

After the acceptance suite is green:

- `drop_all`
- `check_schema` matches at version 3
- schema not created reports current version 0
- `get_schema_creation_script` for `custom_schema` equals the file after the `dbo` replace
- a second schema on the same database does not see the first schema's streams
- `grant_read` / `grant_append`, including the denied cases

These are the live tests in `MsSqlStreamStoreV3AcceptanceTests`. The timing tests have no assertions. Do not treat them as required.

User creation is fixture code. Password is `{user}@1EasyPassword`. Login, then user in that database. `grant_read` adds `db_datareader`. `grant_append` grants `EXECUTE` on type `{schema}.NewStreamMessages`, adds `db_datawriter`, then grants read. The denied-append message must start with `The EXECUTE permission was denied on the object 'NewStreamMessages'`. The denied-read message must contain `The SELECT permission was denied`.

If `drop_all` leaves the table type behind, that is what `DropAll.sql` does. Do not edit it.

## Out of scope

V2, `Migrate`, and `MigrationTests`. They are skipped, not a later phase.

SQLite, in-memory, HAL, and the HTTP client are separate plans, and they are done. Do not change this store from those plans. Postgres or MySQL changes. Editing SQL. SQL Server 2019 or 2022. Service Broker subscriptions. The metadata cache.

## Definition of done

The MSSQL factory runs every live shared acceptance case. Failures name the C# test they came from. Skipped cases are skipped for the recorded reason. The extended property reads back as version 3. A missing schema reads back as current version 0. A second schema on the same database does not see the first schema's streams. The live V3 tests for drop, check, script export, and grant pass. Default `rebar3 ct` still runs the Postgres suite, and it still passes. The MySQL suite still passes.

## C# files to read before coding a phase

- `src/SqlStreamStore.MsSql/MsSqlStreamStoreV3*.cs` (skip `Migrate`)
- not `MsSqlStreamStore.cs` or `ScriptsV2/`
- `src/SqlStreamStore.MsSql/StreamIdInfo.cs`
- `src/SqlStreamStore.MsSql/SqlStreamId.cs`
- `src/SqlStreamStore.MsSql/MsSqlExceptionExtensions.cs`
- `src/SqlStreamStore.MsSql/CheckSchemaResult.cs`
- `src/SqlStreamStore.MsSql/ScriptsV3/Scripts.cs`
- `src/SqlStreamStore.MsSql/ScriptsV3/*.sql`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMessageIdGenerator.cs`
- `src/SqlStreamStore/Streams/Deleted.cs`
- `tests/SqlStreamStore.MsSql.V3.Tests/MsSqlStreamStoreV3Fixture.cs`
- `tests/SqlStreamStore.MsSql.V3.Tests/MsSqlStreamStoreV3FixturePool.cs`
- `tests/SqlStreamStore.MsSql.V3.Tests/MsSqlStreamStoreV3AcceptanceTests.cs`
- `src/SqlStreamStore.TestUtils/MsSql/SqlServerContainer.cs`

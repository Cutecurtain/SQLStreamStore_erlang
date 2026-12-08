# MySQL port plan

Erlang port of the MySQL provider in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres is done.

MySQL acceptance is green. MSSQL is `docs/mssql-plan.md`. SQLite is `docs/sqlite-plan.md`. In-memory is `docs/in-memory-plan.md`. HAL is `docs/hal-plan.md`. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`. Do not change the Postgres store, its SQL, or the default `rebar3 ct` factory.

## Goal

One-to-one behavioral parity with the live C# acceptance tests, run against MySQL.

The contract is `tests/SqlStreamStore.AcceptanceTests`. `MySqlStreamStoreAcceptanceTests` only supplies a fixture. Reuse `apps/sql_stream_store_acceptance`. Do not fork assertions. Keep the same test names, inputs, and assertions.

Commented-out tests in `MySqlStreamStoreAcceptanceTests.cs` are inventory. The four skipped subscription tests stay skipped, with the same reasons. Neither is the definition of done.

## Current state

Already done:

- `sql_stream_store` behaviour, records, sentinels, subscriptions, polling notifier.
- Acceptance suites. A Common Test hook injects `store_factory`.
- Metadata JSON shape and deterministic metadata message ids, in the Postgres store.

Not done:

- No MySQL app, no scripts, no driver.
- Root `rebar.config` always injects the Postgres factory. A MySQL suite picked up by default `rebar3 ct` would talk to Postgres. Isolate the factory before writing store code.
- `sql_stream_store_scripts` joins the Postgres load order and substitutes `__schema__`. MySQL has neither. Do not bend that module into a MySQL loader.

## What "one-to-one" means

Same rules as the Postgres port.

- Each live C# test is already one Common Test function. The MySQL app only supplies a factory.
- JSON is compared structurally. Do not require identical whitespace.
- Read-stream theories ignore `Position`. Do not invent stricter checks.
- Errors are `{error, wrong_expected_version}` and `{error, disposed}`.

Message ids in the suite are `00000000-0000-0000-0000-` plus a 12-digit number. Those ids do not exercise GUID endianness. A spike must, or metadata idempotency will lie.

## Architecture

The procedures own append, idempotency, expected version, delete, read, list, and max-count scavenge. Erlang calls them. It does not reimplement them.

```
apps/sql_stream_store_common/       unchanged behaviour, records, poller
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        mysql-otp store, priv/*.sql
apps/sql_stream_store_acceptance/   reused, not forked
```

Driver is mysql-otp, hex package `mysql` `1.9.1`. MySQL 5.6 speaks `mysql_native_password`, which that release supports. Do not use emysql.

Do not use `mysql:transaction/2`. It retries deadlocks by itself. Append retry is ours, and only append is retried.

Hold one connection for the call. OUT user variables are session state. Do not return the connection to a pool between `CALL` and the `SELECT` that reads them.

### Public API

The behaviour is unchanged. Tests keep calling `sql_stream_store:*` on `{store, Module, State}`.

MySQL-only, not part of the behaviour: `create_schema_if_not_exists/1`, `drop_all/1`, `check_schema/1`, `get_schema_creation_script/1`.

There is no `ScavengeAsynchronously` setting. Do not add one. Scavenge after append and after set-metadata is synchronous. A scavenge failure is swallowed. The append result still returns.

### Sentinels

Same numbers as `sql_stream_store.hrl`. The procedures compare them as ints.

| Name | Value |
|---|---|
| `expected_version` no_stream / any / empty_stream | -3 / -2 / -1 |
| `stream_version` start / end | 0 / -1 |
| `position` start / end | 0 / -1 |
| empty head | -1 |
| schema version | 1 |

`delete_stream.sql` comments `-1` as `NoStream`. That comment is wrong. `-1` is `empty_stream`, and the procedure rejects it unconditionally. Call the procedure. Do not "fix" the comment or the SQL.

## Do not copy these Postgres habits

- No composite `new_stream_message[]`. Append is one `CALL` per message, in one transaction.
- No refcursors. Procedures return result sets. Stream reads return two.
- No `__schema__`, no `bpchar` padding. See stream ids below.
- No client shortcut that skips SQL for an empty append when `expected_version >= 0`. Call `create_empty_stream`.
- Head position is 1-based in the table. Message rows are already converted in SQL. See positions below.
- Metadata cache stays off. MySQL uses the two-argument base constructor. Max age comes back on the read row.

## Client behavior that is not in the SQL

### Stream ids

Same rule as `MySqlStreamId` / `PostgresqlStreamId`. If `Guid.TryParse` succeeds, store the original string. Otherwise uppercase SHA1 hex of the UTF-8 bytes, no dashes.

Also bind `id_original`, the unhashed id, `NVARCHAR(1000)`. The metadata id is `"$$" ++ Original`, hashed the same way. Reads return `id_original`. The client never reverses the hash.

The column is `CHAR(42)`. `utf8mb4_unicode_ci` is PAD SPACE, so MySQL equality ignores trailing spaces. Do not copy the Postgres space pad unless the spike shows a miss. Send the raw 36- or 40-character id.

Public ids must not start with `$`. Internal ids (`$deleted`, `$$...`) bypass that check. Copy the rule. Do not call the Postgres module: it pads.

### Message ids

`messages.message_id` is `BINARY(16)`. The C# settings force `MySqlGuidFormat.Binary16`, which is `Guid.ToByteArray()` order: Data1 little-endian, Data2 little-endian, Data3 little-endian, Data4 as stored.

`00112233-4455-6677-8899-aabbccddeeff` encodes as

```
33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff
```

Acceptance ids only have non-zero bytes in Data4, so they will not catch a wrong layout. Metadata message ids will. Encode the existing UUID v5 string to this layout. Decode back to the dashed string on read. JSON still uses the dashed string. Do not put raw bytes in deletion payloads.

Verify with `SELECT HEX(message_id)`. If prepared `CALL` cannot bind a 16-byte binary, send `X'...'` on the text protocol. A quoted string will be charset-converted and will not match.

### Positions

`messages.position` is `AUTO_INCREMENT` and starts at 1.

- Read SQL already returns `position - 1`. Those are the public message positions. Do not subtract again.
- `read_head_position` returns `max(messages.position)`. `read_stream_head_position` returns `streams.position`. Apply `ConvertPosition`: `NULL` becomes `-1`, otherwise subtract 1.
- Append returns `LAST_INSERT_ID()` raw. `create_empty_stream` returns `streams.version, streams.position` raw. A new empty stream is version `-1`, position `-1`. A test asserts that position is less than `MinPosition` (`0`). Do not convert append results.
- The read-stream page's `last_stream_position` is the raw `streams.position` from the first result set. Not-found pages use `-1`.

Read-all forwards still does the base-class gap reload: if `is_end` and the page has more than one message, and positions are not contiguous from `from`, wait 3000 ms and read once more. InnoDB auto-increment gaps on rollback. The SQL does not do this.

### Append

Pick the procedure from the expected version:

| Expected version | Procedure |
|---|---|
| -2 any | `append_to_stream_expected_version_any` |
| -3 no_stream | `append_to_stream_expected_version_no_stream` |
| -1 empty_stream | `append_to_stream_expected_version_empty_stream` |
| `>= 0` | `append_to_stream_expected_version` |
| empty message list | `create_empty_stream` |

Each append procedure has OUT `_current_version`, `_current_position`, `_message_exists`, and a scalar `SELECT` that is the next expected version. Pass that scalar into the next message in the batch.

The batch rule is client-side, from `AppendMessagesToStream`. If the first message exists, every later message must exist, or roll back with `{error, wrong_expected_version}`. If the first does not exist, append the rest. The procedures do not enforce this across the batch.

After the append transaction commits, call scavenge. Do not scavenge an empty append.

Deadlock is MySQL error `1213`. Fixture retries 25 times. Production default is 0. Exhausted retries are `{error, wrong_expected_version}`, matching `WrongExpectedVersionException`. Other operations are not retried.

Wrong expected version is message text `WrongExpectedVersion`, or SQLSTATE `23000`. Delete and `create_empty_stream` signal `45000` with that text, so match the text, not only `23000`. Duplicate key is also `23000`. The C# store maps that too. Match it.

`_message_exists` comes back as `0`/`1`, not the atom `true`. Treat `1` as exists.

### Reads

Pass `count + 1`. If that many rows come back, drop the extra and set `is_end` false. `int.MaxValue` count becomes `count - 1` before the call. Backwards from end passes `int.MaxValue` as the version. Read-all backwards from end passes `long.MaxValue - 1`.

Prefetch selects the `*_with_data` procedure. Without prefetch, `json_data` is loaded later through `read_json_data` by stream id and version.

Empty read-all forwards returns the requested position as both from and next. Empty read-all backwards returns position start (`0`) for both, whatever was requested.

`max_age` on the row feeds the client filter. `$` streams are kept. `null` or `=< 0` is kept. Otherwise `created_utc + max_age` seconds, using the fixture clock. The column is `TIMESTAMP` with no fractional scale, so stored values are whole seconds. Compare at second resolution. Do not require microseconds.

Expired messages are removed from the page and deleted through `delete_message`, so deletion tracking still runs. Same idea as `purge_expired` in the Postgres store. Do not `gen_server:call` the store from inside itself.

Reserved names need backticks on `CALL`: `` `read` ``, `` `read_stream_forwards` ``, `` `read_stream_backwards` ``, `` `read_stream_forwards_with_data` ``, `` `read_stream_backwards_with_data` ``. The client does not call `` `read` ``. It still has to be installed.

### Delete

`delete_stream` deletes the stream, then its `$$` metadata stream, in one transaction. The metadata delete uses expected version any (`-2`).

Deletion JSON is the same PascalCase shape as `Deleted.CreateStreamDeletedMessage` / `CreateMessageDeletedMessage`. Message ids there are random. When tracking is disabled, bind SQL `NULL` for the deleted-message parameters. Not `""`, not `undefined`. The flag is runtime state. Fixture default is `false`.

Wrong expected version rolls the transaction back.

### Metadata and scavenge

`set_stream_metadata` writes the same JSON the Postgres store writes, same key order:

```
{"StreamId":"...","MaxAge":...,"MaxCount":...,"MetaJson":...}
```

`get_stream_metadata.sql` finds `"MaxAge":` and `"MaxCount":` with `INSTR` and reads until the next comma. MySQL 5.6 has no JSON type. Reordering, pretty-printing, or a comma before `MaxCount` breaks max age and max count. Do not rewrite that procedure. Do not port the metadata cache.

The public get-metadata path does not call that procedure. It reads the `$$` stream backwards, one message, prefetch on, and parses the JSON. The procedure exists so append can copy `max_age` / `max_count` onto a new `streams` row.

`scavenge` returns message ids over `max_count` only. It does not apply max age. Delete those ids in the same transaction, then commit. Skip `$deleted`. Failure is logged and ignored.

### List streams

Continuation token is the decimal `id_internal`. Unparseable means `-1`. Procedures are `list_streams`, `list_streams_starting_with`, `list_streams_ending_with`. Pass the pattern through. Do not escape `%` or `/` in the client. The acceptance cases cover both.

### Subscriptions

Polling notifier already in common. Not a binlog listener. Default poll is 1000 ms.

Fixture `max_subscription_count` is 500. The Postgres fixture is 100. Only the skipped multi-subscription test reads it. Set 500 anyway. `min_position` is 0.

### Schema version

Not a row. `streams.TABLE_COMMENT` is `{ "version": 1 }`. `read_properties` returns that comment. `check_schema` compares it to 1.

### Clock and session

The fixture clock is injectable. Stream-limit tests move it.

Bind UTC. The official `mysql:5.6` image is UTC. The first append/read must show `created_utc` round-trips in UTC. If it shifts, set `time_zone = '+00:00'` on connect. Do not change the image, and do not move to MySQL 8.

MySQL 5.6 ignores `CHECK`, uses `mysql_native_password`, and gives the first `TIMESTAMP` column implicit `ON UPDATE CURRENT_TIMESTAMP` unless the column says otherwise. `created_utc` is that column. The C# tests run on that server. An 8.0 image is a different store.

Do not set `sql_mode`. The C# driver does not.

## Script load order

Copy the files unchanged into `apps/sql_stream_store_mysql/priv/`. `Scripts.CreateSchema` joins them in this order. There is no `__schema__` replacement.

`Tables`, `AppendToStreamExpectedVersion`, `AppendToStreamExpectedVersionAny`, `AppendToStreamExpectedVersionEmptyStream`, `AppendToStreamExpectedVersionNoStream`, `CreateEmptyStream`, `DeleteStream`, `DeleteStreamMessage`, `GetStreamMetadata`, `ListStreams`, `ListStreamsStartingWith`, `ListStreamsEndingWith`, `ReadObsolete`, `ReadStreamForwards`, `ReadStreamForwardsWithData`, `ReadStreamBackwards`, `ReadStreamBackwardsWithData`, `ReadAllObsolete`, `ReadAllBackwards`, `ReadAllBackwardsWithData`, `ReadAllForwards`, `ReadAllForwardsWithData`, `ReadJsonData`, `ReadHeadPosition`, `ReadStreamHeadPosition`, `ReadStreamHeadVersion`, `ReadProperties`, `ReadStreamVersionOfMessageId`, `Scavenge`, `SetStreamMetadata`.

`ReadObsolete.sql` and `ReadAllObsolete.sql` are part of the schema. Install them even though the client never calls them.

The server splits a query on `;`. Procedure bodies contain `;`. mysql-otp will not do what MySqlConnector does. Split on the client: each `DROP` and each `CREATE` is one query, and semicolons inside `BEGIN`/`END` stay in that query. `Tables.sql` is two `CREATE TABLE` statements and can be split on `;`. Do not add `DELIMITER` lines to the files.

`DropAll.sql` does not drop every procedure the schema creates. Do not patch it.

## Test harness

Match `MySqlContainer` and `MySqlStreamStoreFixture`.

- image `mysql:5.6`
- name `sql-stream-store-tests-mysql`
- port `3306`
- `MYSQL_ALLOW_EMPTY_PASSWORD=1`
- user `root`, no password
- reuse the container if it is already running
- once it accepts connections, `SET GLOBAL max_connections = 1024`
- retry connect about 30 times, 500 ms apart, as the C# fixture does
- one database per fixture, `test_<32 hex>` so the name needs no quoting beyond backticks
- fresh database, so `AUTO_INCREMENT` already starts at 1

Do not pool fixtures unless a later phase has to. If a database is reused, `Prepare` deletes `messages` and `streams` and sets both `AUTO_INCREMENT` values back to 1. The first prepare after `CREATE SCHEMA` must not delete. `DELETE` alone does not restart auto-increment, and positions would no longer start at 1.

`docker version` must succeed. If the socket is `root:docker` and the session cannot talk to it, stop and say so. Do not change group membership. If port 3306 is already taken by something that is not this container, stop and say so. Do not remap.

Copy the Postgres suite wrappers into the MySQL app. They only delegate to acceptance. `end_per_testcase` in those wrappers calls `sql_stream_store_postgres_fixture:stop/1`. The copies must call the MySQL fixture. Do not edit the Postgres suites.

The MySQL app `rebar.config` sets the hook:

```
{store_factory, {sql_stream_store_mysql_fixture, start, []}}
```

Root `rebar3 ct` stays on Postgres. Run MySQL as that app's CT, not by replacing the root factory. The first smoke test must show the factory is the MySQL fixture. If the root hook wins, stop and fix hook selection before any store code.

Fixture values: deletion tracking off the disabled flag (`false`), mutable at runtime; append deadlock retries 25; `min_position` 0; `max_subscription_count` 500; injectable clock.

CT groups are the ones already in the acceptance suites: `append_stream`, `read_stream`, `read_all`, `read_head`, `delete_stream`, `delete_message`, `deletion_tracking`, `stream_metadata`, `stream_limits`, `list_streams`, `subscriptions`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres `rebar3 ct` stays green after every phase.

### 0. App and Docker

- New app `sql_stream_store_mysql`. Depend on `sql_stream_store_common` and `mysql` `1.9.1`.
- Copy `MySqlScripts/*.sql` into `priv/` unchanged.
- Do not register the app on the root CT hook.
- `rebar3 compile` succeeds, Postgres included.
- `docker version` succeeds, or stop.
- Container module and one smoke test: start, create database, `SELECT 1`.

### 1. Call spike

Stop if any of these fail. Do not write append logic on a broken bind.

- Client-side splitter installs the schema. `read_properties` returns version 1.
- `CALL` with OUT parameters. If the driver cannot surface them, pass user variables and `SELECT` them on the same connection, inside the transaction. Do not edit the procedures.
- `read_stream_forwards` returns two result sets.
- `HEX(message_id)` for `00112233-4455-6677-8899-aabbccddeeff` is `33221100554477668899AABBCCDDEEFF`.
- A 36-character id matches `CHAR(42)` without padding. Record it if it does not.
- `created_utc` round-trips in UTC, at second resolution.

### 2. Schema, append, read stream

Stream id module. Append per message, including the batch idempotency rule. `create_empty_stream`. Read stream forwards and backwards, prefetch and `read_json_data`. Wrong-expected-version mapping. Deadlock retry at the fixture value.

This unblocks the append and read-stream groups.

### 3. Read all and head

Position conversion only on head reads. Gap reload. Empty head is `-1`. Empty backwards page starts at 0.

### 4. Delete stream, delete message, deletion tracking

`NULL` parameters when tracking is off. `$deleted` payloads stay PascalCase. Reuse the Postgres encoder only if that does not require changing Postgres. Otherwise copy the payload shape.

### 5. Metadata, max age, max count, scavenge

Same JSON key order. Scavenge after append and set-metadata. Failures swallowed. Clock injection. Max-age filter uses the `max_age` column on the read row.

### 6. List streams

Including `/` and `%`. Continuation token is `id_internal`.

### 7. Subscriptions

Common poller. The four skipped C# tests stay skipped, with the same reasons.

### 8. MySQL-only operations

After the acceptance suite is green: `drop_all`, `check_schema`, repeatable `create_schema`, schema script export, two databases on one container, `try_scavenge` failure returns `-1`. These are the commented-out tests in `MySqlStreamStoreAcceptanceTests.cs`. Extra coverage, not a substitute for the suite.

If `drop_all` leaves routines behind, that is what `DropAll.sql` does. Do not edit it to empty `information_schema`.

## Out of scope

MSSQL, SQLite, in-memory, HAL, and the HTTP client are separate plans, and they are done. Do not change this store from those plans. Postgres changes. Editing SQL. MySQL 8. Binlog subscriptions. The metadata cache.

## Definition of done

The MySQL factory runs every live acceptance case. Failures name the C# test they came from. Skipped cases are skipped for the recorded reason. Schema comment reads back as version 1. A second database on the same container does not see the first database's streams. Default `rebar3 ct` still runs the Postgres suite, and it still passes.

## C# files to read before coding a phase

- `src/SqlStreamStore.MySql/MySqlStreamStore*.cs`
- `src/SqlStreamStore.MySql/MySqlStreamId.cs`
- `src/SqlStreamStore.MySql/StreamIdInfo.cs`
- `src/SqlStreamStore.MySql/MySqlExceptionExtensions.cs`
- `src/SqlStreamStore.MySql/MySqlScripts/Scripts.cs`
- `src/SqlStreamStore.MySql/MySqlScripts/Schema.cs`
- `src/SqlStreamStore.MySql/MySqlScripts/Parameters.cs`
- `src/SqlStreamStore.MySql/MySqlScripts/ConvertPosition.cs`
- `src/SqlStreamStore.MySql/MySqlScripts/*.sql`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMessageIdGenerator.cs`
- `src/SqlStreamStore/Streams/Deleted.cs`
- `tests/SqlStreamStore.MySql.Tests/MySqlStreamStoreFixture.cs`
- `src/SqlStreamStore.TestUtils/MySql/MySqlContainer.cs`

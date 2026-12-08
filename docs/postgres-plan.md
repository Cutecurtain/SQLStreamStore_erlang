# Postgres port plan

Erlang rewrite of [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore), starting with PostgreSQL. The C# tree is at `/home/arons/Projects/SQLStreamStore`. This repo is the rewrite.

Postgres acceptance is green. MySQL is `docs/mysql-plan.md`. MSSQL is `docs/mssql-plan.md`. SQLite is `docs/sqlite-plan.md`. In-memory is `docs/in-memory-plan.md`. HAL is `docs/hal-plan.md`. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`.

## Goal

One-to-one behavioral parity with the live C# acceptance tests, run against Postgres.

The contract is `tests/SqlStreamStore.AcceptanceTests` in the C# repo. `PostgresStreamStoreAcceptanceTests` only supplies a fixture; it inherits that suite. Port every live `[Fact]` and every `[Theory]` row. Keep the same test names, inputs, and assertions.

Commented-out C# tests and the four skipped subscription tests are inventory, not required for green. Mark them skipped with the same reason. Do not treat them as the definition of done.

## Current state

Already done:

- SQL scripts in `apps/sql_stream_store_postgres/priv/` match `src/SqlStreamStore.Postgres/PgSqlScripts/*.sql`. Do not edit them to make Erlang easier. Schema substitution replaces `__schema__`.

Not done:

- `apps/sql_stream_store_common/` is only a `rebar.config`. No `.app.src`, no source.
- Root `rebar.config` uses rebar2 `{sub_dirs, ...}`. Rebar3 ignores that and discovers `apps/*` that have an `.app.src`.
- `sql_stream_store_postgres.app.src` starts `sql_stream_store_postgres_app`, but the module on disk is `sql_stream_store_postgres`.
- A global `lager_transform` parse transform will break the build. Drop it. Use OTP `logger`.
- Docker is running, but the session user may not be able to talk to `/var/run/docker.sock` (`root:docker`). `docker version` must succeed before container tests. Do not change group membership unless the user asks. If access is denied, stop and say so.

## What "one-to-one" means

Port observable behavior, not C# types.

- Each live C# test becomes one Common Test function with the same name.
- Each `[InlineData]` or theory row becomes its own case, so a failure names one input.
- JSON is compared structurally, the way the C# tests use `JToken.DeepEquals`. Do not require identical whitespace.
- Read-stream theories ignore `Position`. Timestamps use the same tolerance the C# assertion uses. Do not invent stricter checks.
- Errors are `{error, wrong_expected_version}` and `{error, disposed}`, not thrown exceptions. Tests assert the condition.

Message ids in the suite are `00000000-0000-0000-0000-` plus a 12-digit number. Default payloads are `{ "data": "data" }` and `{ "meta": "data" }`.

## Architecture

The SQL functions own append, idempotency, expected version, delete, read, list, and scavenge. Erlang calls them. It does not reimplement them.

```
apps/sql_stream_store_common/          behaviour, records, subscriptions, script loader
apps/sql_stream_store_postgres/        epgsql store, priv/*.sql
apps/sql_stream_store_acceptance/      shared CT suites, one function per C# test
```

`sql_stream_store_acceptance` is test-only. It does not know about Postgres. A Common Test hook reads `store_factory` from config. The Postgres suite sets that factory, the same way `CreateFixture/0` does. Later stores reuse the suites.

There is no maintained Erlang Testcontainers or FluentDocker port. Common Test is the rebar3 equivalent of xUnit. A small module around the Docker CLI is the equivalent of `PostgresContainer`.

### Public API

A `sql_stream_store` behaviour. Tests call `sql_stream_store:append_to_stream(Store, ...)` on a handle `{store, Module, State}`. Callbacks match `IStreamStore` / `IReadonlyStreamStore`:

- `append_to_stream/4`
- `delete_stream/3`
- `delete_message/3`
- `set_stream_metadata/6`
- `read_stream_forwards/5`, `read_stream_backwards/5`
- `read_all_forwards/4`, `read_all_backwards/4`
- `read_head_position/1`, `read_stream_head_position/2`, `read_stream_head_version/2`
- `get_stream_metadata/2`
- `list_streams/3`, `list_streams/4` (pattern)
- `subscribe_to_stream/7`, `subscribe_to_all/6`
- `dispose/1`

Postgres-only, not part of the behaviour: `create_schema_if_not_exists/1`, `drop_all/1`, `check_schema/1`, `get_schema_creation_script/1`.

### Sentinels

Keep these numeric. The SQL compares them as ints.

| Name | Value |
|---|---|
| `expected_version` no_stream / any / empty_stream | -3 / -2 / -1 |
| `stream_version` start / end | 0 / -1 |
| `position` start / end | 0 / -1 |
| empty head | -1 |
| schema version | 1 |

### Client behavior that is not in the SQL

- Stream ids: if `Guid.TryParse` succeeds, use the original string. Otherwise uppercase SHA1 hex of the UTF-8 bytes (`BitConverter.ToString` style, no dashes). See `PostgresqlStreamId.cs`.
- The SQL parameter is `CHAR(42)`. SHA1 hex is 40 characters, a GUID is 36, and `CHAR` pads with spaces. epgsql must send `bpchar`, not `varchar`, or idempotency and reads miss rows.
- Append binds a `new_stream_message[]` composite. This is the first integration spike. If it cannot be bound, stop and fix that before writing more store code.
- Read functions return refcursors. Fetch them inside one transaction, as `PostgresStreamStore.Read.cs` does.
- `RAISE EXCEPTION 'WrongExpectedVersion'` maps to `{error, wrong_expected_version}`. SQLSTATE `40P01` is a deadlock and is retried.
- Empty append with `expected_version >= 0` does not call SQL. It returns the current head. See `StreamStoreBase.AppendToStream`.
- Stream ids must not start with `$`, except metadata on `$deleted`.
- Read-all reloads once if positions have gaps from in-flight transactions. See `ReadonlyStreamStoreBase.ReadAllForwards`.
- Expired messages are filtered in the client. Postgres uses the two-argument base constructor, so the metadata cache is off. Do not port that cache.
- Metadata and deletion JSON keys are PascalCase: `MaxAge`, `MaxCount`, `MetaJson`, `StreamId`, `MessageId`. The SQL does `json_data::json->>'MaxAge'`. Build those payloads explicitly. Do not use an encoder that lowercases keys.
- Subscriptions poll `read_head_position` (default 1000 ms) and then page. Not `LISTEN/NOTIFY`. See `PollingStreamStoreNotifier` and `StreamSubscription` / `AllStreamSubscription`.
- The fixture clock is injectable. Stream-limit tests move time.
- Test fixture sets `ScavengeAsynchronously = false` and `DisableDeletionTracking = false`. Production default for async scavenge is `true`. Tests must use the fixture values.
- `Prepare/0` deletes `messages` and `streams`, restarts `streams_seq` at 1 and `messages_seq` at 0.

### Script load order

`Scripts.CreateSchema` joins, in order, after replacing `__schema__`:

`Tables`, `AppendToStream`, `DeleteStream`, `DeleteStreamMessages`, `EnforceIdempotentAppend`, `ListStreams`, `ListStreamsStartingWith`, `ListStreamsEndingWith`, `Read`, `ReadAll`, `ReadJsonData`, `ReadHeadPosition`, `ReadStreamHeadPosition`, `ReadStreamHeadVersion`, `ReadSchemaVersion`, `ReadStreamVersionOfMessageId`, `Scavenge`, `SetStreamMetadata`.

## Test harness

Match `PostgresContainer` and `PostgresStreamStoreFixture`:

- image `postgres:10.4-alpine`
- name `sql-stream-store-tests-postgres`
- port `5432`, command `-N 500`
- reuse the container if it is already running
- `POSTGRES_HOST_AUTH_METHOD=trust` so a fresh container boots. The C# Linux fixture sets a null password and only works against an already-initialized container.
- one database per fixture, `test_<uuid>`
- on reuse, truncate and restart sequences as in `Prepare/0`

CT groups, matching C# categories:

`append_stream`, `read_stream`, `read_all`, `read_head`, `delete_stream`, `delete_message`, `deletion_tracking`, `stream_metadata`, `stream_limits`, `list_streams`, `subscriptions`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass.

### 0. Umbrella and Docker

- Drop `{sub_dirs, ...}` and the lager parse transform.
- Make `sql_stream_store_common` a real app.
- Fix the Postgres `.app.src` module name. Depend on `common` and `epgsql`.
- `rebar3 compile` succeeds.
- `docker version` succeeds. If it does not, stop and report the permission error.

### 1. Types, behaviour, container hook

- Records for messages, pages, append results, metadata, list pages.
- `sql_stream_store` behaviour.
- Script loader.
- Docker hook and one smoke test: start container, create database, `SELECT 1`.

### 2. Schema, append, read stream

Spike composite bind and `CHAR(42)` padding first. Then `create_schema_if_not_exists`, append, and read-stream forwards/backwards with prefetch. Idempotency stays in `AppendToStream.sql`.

This unblocks the append and read-stream groups.

### 3. Read all and head

Including gap-reload and head-is-`-1`.

### 4. Delete stream, delete message, deletion tracking

`$deleted` messages use the same JSON shape as `Deleted.CreateStreamDeletedMessage` / `CreateMessageDeletedMessage`. `disable_deletion_tracking` is a runtime flag.

### 5. Metadata, max age, max count, scavenge

Clock injection on the fixture. Scavenge-on-append follows the fixture (`ScavengeAsynchronously = false`).

### 6. List streams

Including `/` and `%` stream ids.

### 7. Subscriptions

Polling notifier and stream/all subscriptions. The four skipped C# tests stay skipped, with the same reasons, until they pass reliably here.

### 8. Postgres-only operations

After the acceptance suite is green: `drop_all`, `check_schema`, repeatable `create_schema`, schema script export. These are commented out in `PostgresStreamStoreAcceptanceTests.cs`. They are extra coverage, not a substitute for the acceptance suite.

## Out of scope

MySQL, MSSQL, SQLite, in-memory, HAL, and the HTTP client are separate plans, and they are done. Do not change this store from those plans.

## Definition of done

`rebar3 ct` runs every live acceptance case against the Postgres factory. Failures name the C# test they came from. Skipped cases are skipped for the recorded reason. Schema version reads back as 1. A second database on the same container does not see the first database's streams.

## C# files to read before coding a phase

- `src/SqlStreamStore/IStreamStore.cs`
- `src/SqlStreamStore/IReadonlyStreamStore.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `src/SqlStreamStore.Postgres/PostgresStreamStore*.cs`
- `src/SqlStreamStore.Postgres/PostgresqlStreamId.cs`
- `src/SqlStreamStore.Postgres/PgSqlScripts/Scripts.cs`
- `src/SqlStreamStore.Postgres/PgSqlScripts/Parameters.cs`
- `tests/SqlStreamStore.AcceptanceTests/`
- `tests/SqlStreamStore.Postgres.Tests/PostgresStreamStoreFixture.cs`
- `src/SqlStreamStore.TestUtils/Postgres/PostgresContainer.cs`

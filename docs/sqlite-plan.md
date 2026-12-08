# SQLite port plan

Erlang port of the SQLite provider in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres, MySQL, and MSSQL are done.

SQLite acceptance is green. In-memory is `docs/in-memory-plan.md`. HAL is `docs/hal-plan.md`. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`. Do not change the Postgres, MySQL, or MSSQL stores, their SQL, or the default `rebar3 ct` factory.

The store to port is `SqliteStreamStore`. There is no schema version. There are no scripts for append, read, or delete. Only `Scripts/Tables.sql`. The C# client owns those operations.

## Goal

One-to-one behavioral parity with the tests the C# SQLite project actually compiles, run against a temp-file database.

The contract is `tests/SqlStreamStore.AcceptanceTests`, minus the two files `SqlStreamStore.Sqlite.Tests.csproj` excludes:

- `AcceptanceTests.ListStreams.cs`
- `AcceptanceTests.DeletionTracking.cs`

Reuse `apps/sql_stream_store_acceptance`. Do not fork assertions. Keep the same test names, inputs, and assertions for every file that project compiles.

Those two files are unfinished C# code, not a contract. The list SQL cannot pass the shared assertions, and the delete path never reads `DisableDeletionTracking`. Implement both to the shared acceptance contract. That does not change a test the C# project runs. See delete and list streams below. Do not copy the broken list SQL. Do not leave the flag unread.

Commented-out C# tests stay skipped, with the same reason. The four skipped subscription tests stay skipped, with the same reasons. Neither is the definition of done.

## Current state

Already done:

- `sql_stream_store` behaviour, records, sentinels, subscriptions, polling notifier.
- Acceptance suites. A Common Test hook injects `store_factory`.
- Metadata JSON shape and deterministic metadata message ids, in the other stores.
- Gap reload and max-age filtering, in those stores. Copy the gap-reload wait. Do not copy their filter. Do not lift either into the behaviour.

Not done:

- No SQLite app, no script, no driver.
- Root `rebar.config` always injects the Postgres factory. A SQLite suite picked up by default `rebar3 ct` would talk to Postgres. Isolate the factory before writing store code.

## What "one-to-one" means

Same rules as the other ports.

- Each live C# test is already one Common Test function. The SQLite app only supplies a factory.
- JSON is compared structurally. Do not require identical whitespace.
- Read-stream theories ignore `Position`. Do not invent stricter checks.
- Errors are `{error, wrong_expected_version}` and `{error, disposed}`.

Message ids are `CHAR(36)` text, the dashed form. Not `UNIQUEIDENTIFIER`. Not `BINARY(16)`. Acceptance ids are `00000000-0000-0000-0000-` plus a 12-digit number. Those ids have no hex letters. Metadata message ids do. A spike must round-trip a dashed id that has letters, or metadata idempotency will lie.

## Architecture

The C# client owns append, expected version, idempotency, delete, read, list, and max count. Erlang reimplements that client. It does not call procedures, because there are none. Do not invent procedures. Do not copy Postgres, MySQL, or MSSQL scripts into this app.

```
apps/sql_stream_store_common/       unchanged behaviour, records, poller
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        unchanged
apps/sql_stream_store_mssql/        unchanged
apps/sql_stream_store_sqlite/       esqlite store, priv/Tables.sql
apps/sql_stream_store_acceptance/   reused, not forked
```

Driver is hex package `esqlite`. Use `0.10.1` if it resolves. If it does not, stop and report the versions hex returns. Do not fall back to the `sqlite3` package. Do not shell out to the `sqlite3` CLI. Do not use Docker.

`esqlite` embeds SQLite. `Microsoft.Data.Sqlite` 3.1.8, which this fixture uses, embeds 3.32.1. A newer embedded SQLite is acceptable if the copied SQL runs. Record `SELECT sqlite_version()`. The literal `true` in the read SQL needs SQLite `>= 3.23`. If the embedded version is older, stop. Do not rewrite `true` to `1`.

Hold one connection for the call. The idempotency reads and the append share it. A delete and its counts share it. Do not return the connection between them. Do not open a second connection inside the transaction.

If `esqlite` cannot run several statements in one transaction on one connection, stop. Do not write append logic on a driver that commits each statement.

### Public API

The behaviour is unchanged. Tests keep calling `sql_stream_store:*` on `{store, Module, State}`.

SQLite-only, not part of the behaviour: `create_schema_if_not_exists/1`.

There is no `drop_all`, `check_schema`, `get_schema_creation_script`, `grant_read`, or `grant_append`. Do not add them. The C# acceptance class adds no tests for them.

There is no `ScavengeAsynchronously` setting. Do not add one. Max-count purge after append and after set-metadata is synchronous. A purge failure is not swallowed. Unlike MySQL.

There is no deadlock retry. Do not add one. `SQLITE_BUSY` is not `{error, wrong_expected_version}`. Set a busy timeout of 30 seconds, matching `Microsoft.Data.Sqlite`'s default command timeout. Do not retry in Erlang.

### Sentinels

Same numbers as `sql_stream_store.hrl`. The SQL compares them as ints.

| Name | Value |
|---|---|
| `expected_version` no_stream / any / empty_stream | -3 / -2 / -1 |
| `stream_version` start / end | 0 / -1 |
| `position` start / end | 0 / -1 |
| empty head | -1 |
| schema version | none |

Do not invent a schema version. Do not write one into `sqlite_sequence` or a comment.

## Do not copy these habits

- No procedures, no `sp_executesql`, no `CALL`, no refcursors, no composite array, no table-valued parameter.
- No `__schema__`, no `dbo` replace, no second schema on one database. Isolation is a file.
- No `CHAR(42)` pad, no `bpchar`. The id columns are `text`.
- No mixed-endian GUID. `event_id` is `CHAR(36)`. Store the dashed string.
- No position conversion. Do not subtract 1. Do not treat `AUTOINCREMENT` as the public position. The client assigns it. See positions below.
- No MySQL `create_empty_stream`. The empty-append shortcut for `expected_version >= 0` does exist here. That is the base class. Do not skip it.
- No MySQL or MSSQL deadlock mapping. No retry count.
- No scavenge procedure. `TryScavenge` reads `streams.max_count`, and nothing writes that column. It is a no-op. Still call it. Do not make it the purge. The purge is `CheckStreamMaxCount`.
- No `NULL` deleted-message parameters. The C# delete methods never read `DisableDeletionTracking`. The compiled tests never set it, so they still see `$deleted`. Honor the flag anyway, the way the other stores do. Default stays off the disabled flag. See deletion tracking below.
- No metadata-column update. `set_stream_metadata` does not write `streams.max_age` or `streams.max_count`. Do not add that update. The live max-age filter is the metadata cache, not the column.
- The metadata cache is on. This store uses the four-argument base constructor. Expire is 1 minute. Max size is 10000. Postgres, MySQL, and MSSQL V3 use the two-argument constructor, which disables the cache. Do not copy that. Do not disable the cache.
- Subscriptions stay on the common poller. Not a file watcher.
- Do not copy the list SQL. It cannot pass the shared assertions. Implement list from the acceptance contract, not from that method. See list streams below.

## Client behavior that is not in the SQL

### Stream ids

Same rule as `StreamIdInfo`. If `Guid.TryParse` succeeds, store the original string. Do not normalize a GUID. Otherwise uppercase SHA1 hex of the UTF-8 bytes, no dashes.

Also store `id_original`, the unhashed id. The metadata id's original is `"$$" ++ IdOriginal`. Reads return `id_original`. The client never reverses the hash.

The column is `text`, not `CHAR(42)`. Send the raw 36- or 40-character id. Do not pad. Do not call the Postgres stream-id module: it pads.

Public ids must not start with `$`. Internal ids (`$deleted`, `$$...`, `$position`) bypass that check. `$deleted` and `$$...` go through the internal append. `$position` is created by `Properties`, not by the public append. Copy the rule.

Append is called with the metadata id's original (`"$$" ++ original`). `StreamIdInfo` hashes that string again, because it is not a GUID. The stored `id` is SHA1 of `"$$" ++ original`, not `"$$" ++ hash(original)`. Reads use `id_original`. Do not "fix" the double hash.

### Message ids

`messages.event_id` is `CHAR(36)`. `Microsoft.Data.Sqlite` binds `Guid` with `Guid.ToString()`, the lowercase dashed form:

`00112233-4455-6677-8899-aabbccddeeff`

Store that string. Do not store the MySQL `Binary16` layout. Do not store uppercase unless the spike shows the driver rewrites the text and the acceptance comparison still passes. The Erlang tests compare the dashed strings they sent. If a round-trip changes case, stop. Do not parse to a GUID and reformat to hide it.

JSON still uses the dashed string. Deletion payloads use the dashed string, not raw bytes.

### Positions

`messages.position` is `INTEGER PRIMARY KEY AUTOINCREMENT`. The append does not leave it to the sequence. It sets the value from a sentinel stream.

`$position` is a real `streams` row. `id_original` is `"$position"`. `id` is the SHA1 of that string. `Properties` creates it if missing, with `position = -1` and `version = -1`.

Each new message does `position += 1` on that header before the insert. The first message in an empty database is position `0`. A single message means the head is `0`.

- `ReadHeadPosition` returns `$position`'s `position`. No row becomes `-1`. An empty append that created the row is already `-1`.
- `ReadStreamHeadPosition` returns `streams.position` for `id_original`. No row becomes `-1`.
- `ReadStreamHeadVersion` returns `streams.version`. No row becomes `-1`.
- Append returns the assigned position, not `last_insert_rowid()`. Do not convert append results.
- An empty stream created with expected version any, no-stream, or empty-stream and no messages is version `-1`, position `-1`. A test asserts that position is less than `MinPosition` (`0`).

`$position` has no messages. Read-all joins `messages`, so the sentinel does not appear on a page. It does appear as a `streams` row. That is one reason the excluded list tests would fail. Do not filter it out of a list implementation.

`Prepare` on a reused file deletes `messages` and `streams` and sets `sqlite_sequence.seq` to `0` for both names. Do that. Public positions still come from `$position`, which the delete removes and the next append recreates at `-1`. The sequence reset is what the fixture does. Do not skip it. Do not copy the Postgres sequence restart or the MySQL `AUTO_INCREMENT` reset as a substitute.

Explicit position `0` is a valid rowid. Do not let the driver omit it and take `AUTOINCREMENT`, which would start at `1`. The read-all theories assert from `0` and next `3` for three messages.

### How a statement is called

The SQL lives in the C# methods, not in files. Copy those statements. Do not edit them to make Erlang easier. Parameter names are `@streamId`, `@eventId`, `@position`, `@streamVersion`, `@createdUtc`, `@type`, `@jsonData`, `@jsonMetadata`, `@id`, `@idOriginal`, `@expected`, `@messageId`, `@version`, `@forwards`, `@readForward`, `@includeJsonData`, `@prefetch`, `@count`, `@maxCount`, `@pattern`, `@limit`, `@idInternal`.

`@readForward`, `@forwards`, `@includeJsonData`, and `@prefetch` are booleans. The driver binds them as `1` or `0`. The SQL also contains the literal `true`. Leave that literal. See the spike.

`json_metadata` is nullable. Bind SQL `NULL` when the client passed null. Not `""`.

### Append

The base class owns one shortcut. An empty list and `expected_version >= 0` does not call SQL. It returns that version and the current head position. Do not scavenge that path. Do not create the stream.

Every other expected version enters the SQLite methods, including an empty list. An empty any, no-stream, or empty-stream append creates the stream and `$position` and returns version `-1`, position `-1`.

Pick the method from the expected version:

| Expected version | Method |
|---|---|
| -2 any | `AppendToStreamAnyVersion` |
| -1 empty_stream | `AppendToStreamEmpty` |
| -3 no_stream | `AppendToNonexistentStream` |
| `>= 0` | `AppendToStreamExpectedVersion` |
| empty list and `>= 0` | no SQL |

After the method returns, if `MaxCount` has a value, run `CheckStreamMaxCount`. Then always run `TryScavenge`. Both run on the idempotent-success path. Neither runs on the empty `>= 0` shortcut.

`MaxCount` is not one value. Match the path that produced it. Do not normalize.

- Any-version idempotent success returns null. No purge from this result.
- No-stream idempotent success returns null.
- Single-message expected-version special cases return null.
- Expected-version mismatch read-back returns `props.MaxCount`. That field is read with `ReadScalar<int>`. A NULL column becomes `0`, not null. `0` has a value. `CheckStreamMaxCount(0)` deletes every message in the stream, because `count > 0`. Do not coerce `0` back to null. The tests that hit this path assert the append result, which was built before the purge. They do not read the stream afterwards. A later read seeing an empty stream is what this code does.
- A real insert returns `MaxCount` from the metadata JSON, looked up as below. Null means do not purge.

Port the branches as written. Do not collapse them into the MSSQL read-back. The comments in `AppendToStreamExpectedVersion` name the tests those branches exist for. Do not delete them as dead.

Any-version:

- `Properties(true)` creates the stream if it is missing.
- One message: if that id is already in the stream, return success. Do not append.
- More than one: read forward from the first id's position, `messages.Length` rows, prefetch off. If any id differs, throw `{error, wrong_expected_version}` with expected version `0`, not `-2`. If the stored page is non-empty and shorter than the batch, throw the same. If the stored page is at least as long and the prefix matches, return success. Extra stored messages are fine. A missing first id falls through and appends.
- Otherwise append inside a transaction on the all-stream operations object, then commit.

Empty-stream:

- `Length` is `COUNT(*)` of messages, not `version + 1`.
- `length > 0` throws `{error, wrong_expected_version}` with expected version `0`, not `-1`. Match that expected version. An empty stream has length `0` and is allowed.
- Then append in a transaction.

No-stream:

- If the stream exists, read forward from version `0`, count `int.MaxValue - 1`, prefetch off. Compare the prefix. A shorter stored page throws with expected version `-3`. A matching prefix that is at least as long returns success. A stream row with no messages is not a conflict. Fall through.
- If it does not exist, create it in its own transaction (`Properties(true)` then commit), then call the empty-stream path. Two transactions. Do not merge them.

Expected version `>= 0`:

- No stream row throws `{error, wrong_expected_version}` with the caller's expected version.
- One message, in this order. Do not reorder.
  - If the id is already stored at `stream_version = expected + 1`, return success. This is `ExistsAtExpectedPosition`. The comment names `When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result`.
  - If the id is stored at `stream_version <= expected + 1`, throw. This is `Exists`. The comment names `When_append_stream_with_expected_version_and_duplicate_message_Id_then_should_throw`.
  - Read forward from the position of `expected` as a stream version. If the id is in that page and the page is longer than the batch, throw with expected version `-3`, not the caller's version. If the id is in the page and the page is not longer, return success.
- If `expected` is not the stored version, read forward from the first new id's position, `messages.Length` rows. The stored page must be the same length, not merely at least as long. Ids must match in order. Otherwise throw with the caller's expected version. Success returns `props.MaxCount`, which is `0` when the column is NULL. See above.
- If `expected` equals the stored version, append in a transaction.

The insert skips an id that is already stored (`COUNT(*) > 0` on `event_id` and `id_original`), then still updates the headers to the in-memory version and position. Those were incremented only for ids that were inserted. A batch of already-stored ids does not move the version.

The per-message `UPDATE` matches `streams.id`, not `id_original`. For a hashed id that update matches nothing. The statement after the loop matches `id_original` and is the one that sticks. Copy both. Do not remove the first.

`Created` is the fixture clock, not SQLite's clock. Bind it on every insert. Do not omit it and rely on a column default. There is no column default.

After the inserts, the append reads metadata JSON:

```
SELECT messages.json_data
FROM messages
WHERE messages.position = (
    SELECT streams.position
    FROM streams
    WHERE streams.id_original = @streamId)
```

`@streamId` is `"$$" ++` the stream id with every `$` removed. For `"foo"` that is `"$$foo"`. Do not "fix" the replace. No row becomes `"{}"`, and `MaxCount` is null.

Unique indexes exist on `(stream_id_internal, stream_version)` and `(stream_id_internal, event_id)`. The client checks before insert. It does not map a unique violation to `{error, wrong_expected_version}`. Do not add that mapping. If one fires, it propagates.

### Reads

Do not pass `count + 1`. Do not drop a lookahead row. `is_end` is `remaining - messages_returned <= 0`. `remaining` is a `COUNT(*)` of messages at or after the start position, in the requested direction.

`int.MaxValue` count becomes `count - 1` before the stream read. Read-all does not do that subtraction. Read-all backwards from end does not bind `long.MaxValue`. It resolves end to the head first. Do not copy the MSSQL bind.

A missing stream is not-found: from is the requested start, next version `-1`, last version `-1`, last position `-1`, `is_end` true. The backwards not-found page sets direction forward. The suite only asserts status on that page. Do not "fix" the direction. If a later assertion checks it, match the C# page.

Stream read converts the start version to an all-stream position, then filters `messages.position`, not `stream_version`. Forwards from end is not a stream-read case. Backwards from end uses `int.MaxValue - 1` as the version, misses the equality lookup, and falls back to `MAX(position)` where `stream_version <=` that value. That is the last message. Copy both lookups. The `position == null` check in `ReadStreamBackwardsInternal` compares a task to null. It never fires. Do not copy it as a working branch.

Next stream version is computed from the messages returned, before max-age filtering. Forwards: last of those versions plus 1, or the header version plus 1 if there were none. Backwards from end with no messages: `-1`. Backwards with messages: last of those versions minus 1. The cache filter removes expired messages from the page and does not recompute next version. Do not recompute it.

Read-all forwards, in order:

- Head is null (no `$position` row): from `0`, next `0`, `is_end` true.
- Head is less than `from`: from `from`, next `from`, `is_end` true.
- `remaining` comes back as the scalar default `-1`: from `from`, next `-1`, `is_end` true. `COUNT(*)` does not return null. Do not invent this as the empty path.
- Otherwise read `maxCount` rows. `is_end` from the remaining count. Next is the last message's position plus 1, or `-1` if none came back.

The theories assert these. Three messages, positions `0, 1, 2`:

| from | count | messages | from | next |
|---|---|---|---|---|
| 0 | 3 | 3 | 0 | 3 |
| 0 | 4 | 3 | 0 | 3 |
| 0 | 2 | 2 | 0 | 2 |
| 1 | 2 | 2 | 1 | 3 |
| 2 | 1 | 1 | 2 | 3 |
| 3 | 1 | 0 | 3 | 3 |

Read-all backwards, in order:

- Head is null: from `0`, next `0`, `is_end` true. Direction backward.
- `from` is `-1`: start at the head if the head is greater than `-1`, otherwise start at `from`.
- `from` is greater than the head and greater than `0`: from `from`, next `from`, `is_end` true.
- Clamp the start to `>= 0`.
- Next is the last returned message's position minus 1, floored at `0`, or `0` if none came back. That last message is the last one returned, not a lookahead row. Do not copy the MSSQL rule.

From position on that page is the clamped start, not the first message's position. Empty backwards, whatever was requested, is from `0`, next `0` when the head is null. The theories:

| seed | from | count | messages | from | next |
|---|---|---|---|---|---|
| 3 | -1 | 1 | 1 | 2 | 1 |
| 3 | 2 | 1 | 1 | 2 | 1 |
| 3 | 1 | 1 | 1 | 1 | 0 |
| 3 | 0 | 1 | 1 | 0 | 0 |
| 3 | -1 | 3 | 3 | 2 | 0 |
| 3 | -1 | 4 | 3 | 2 | 0 |
| 0 | -1 | 1 | 0 | 0 | 0 |

Prefetch off loads `json_data` later through `GetJsonData`, which matches `streams.id`, not `id_original`. For a hashed id that misses, and the result is null. The prefetch-off tests that would require a body are commented out. The live one expects null after the stream is deleted. A miss also returns null. Do not "fix" the lookup to `id_original`.

`max_age` on the read is the cache, not the column. The column filter in `PrepareStreamResponse` always sees null, because set-metadata never writes the column. It keeps every message. The base class then filters with the cache. The Erlang store has no base class wrapper, so the store must apply the cache filter. Do not also invent a column write so the first filter starts removing rows. One filter, the cache. `$` streams are kept. Null max age is kept. `=< 0` is kept by the column filter only. The cache filter does not have that `=< 0` check. A max age of `0` or negative that came from JSON would expire every message in the cache filter (`created + 0 seconds` is not after now). The suite uses `30`. Do not add the `=< 0` keep to the cache filter.

Expired messages are removed from the page and deleted through `delete_message`, so `$deleted` is still written. The C# base class queues that delete. Do not `gen_server:call` the store from inside itself.

Read-all forwards still does the base-class gap reload: if `is_end` and the page has more than one message, and positions are not contiguous from `from`, wait 3000 ms and read once more. Positions here are assigned in the same transaction as the insert, so a gap is unlikely. The check still runs. Copy it into this store. Do not lift it into the behaviour. Do not skip it because a gap is unlikely.

### Delete

The client owns the transaction around the deletes. The `$deleted` appends are separate calls, after that transaction commits. Do not wrap the append in the delete transaction. A failed append does not roll the delete back. Unlike MSSQL.

Expected version, and the stream row is missing: `{error, wrong_expected_version}`. Do not delete.

Expected version, and the stream row exists: compare the latest message version, not `streams.version`. No messages means the comparison fails. Do not "fix" that. On match, delete the messages and the stream row, then delete the `$$` metadata stream with expected version any. If the stream row was deleted, append one stream-deleted message for the public id. Ignore the metadata-deleted flag. Do not append a second `$deleted` message on this path. Do not "fix" that.

Expected version any: delete the stream and the metadata stream in one transaction. Append a stream-deleted message for the public id if the stream was deleted. Append another for `"$$" ++ id_original` if the metadata stream was deleted. Two `$deleted` messages when metadata existed. The metadata-delete acceptance case uses this path. Match it.

A delete counts as deleted when the pre-delete message count plus the pre-delete stream-row count is greater than `0`. An empty stream row still counts.

`DeleteStreamMessage` deletes by `event_id` only after both the stream row and the message row exist. The delete is not limited to that stream's `stream_id_internal`. Copy that statement. Append a message-deleted event only when a row was deleted. Always. The flag is not consulted.

Deletion JSON is the same PascalCase shape as `Deleted.CreateStreamDeletedMessage` / `CreateMessageDeletedMessage`. Message ids in that JSON are random dashed strings. Reuse an existing encoder only if that does not require changing Postgres, MySQL, or MSSQL. Otherwise copy the payload shape.

The flag is runtime state. Fixture default is tracking on (`DisableDeletionTracking = false`). `Prepare` sets it back to false. The C# store ignores the value. This port must not. When the flag is false, append, including both `$deleted` messages on the any-version path. When it is true, the delete still happens and no `$deleted` message is appended. That includes purge and max-age deletes, because those go through `delete_message`. The two excluded tests set the flag and read `$deleted` backwards, one message, and expect an empty page. They use expected version any and a stream with no metadata. Do not add the metadata-deleted message the expected-version path omits. No compiled test requires it, and adding it would diverge from the C# delete the compiled suite runs.

### Metadata and max count

`set_stream_metadata` writes the same JSON the other stores write, same key order, by appending one message to the metadata stream:

```
{"StreamId":"...","MaxAge":...,"MaxCount":...,"MetaJson":...}
```

Null max age and max count are JSON `null`, not `-1`, not omitted. `SimpleJson` writes nulls. The acceptance comparison is structural. Reuse the existing encoder. Do not bind `-1`. That is the MSSQL path.

The message id is the same deterministic UUID v5. Namespace `8D1E0B02-0D78-408E-8211-F899BE6F8AA2`. Reuse the existing generator. The input is the metadata stream's original id (`"$$" ++ original`), the expected version, and that JSON. Do not hash the already-hashed id.

The append uses expected version any inside `AppendToStreamInternal` only for the caller's expected version. Pass the caller's expected version through. Do not force any.

The public get-metadata path reads the `$$` stream backwards, one message, prefetch on, and parses the JSON. No row is metadata version `-1`. The C# code then dereferences the first message. An existing metadata stream with no messages would crash. Do not invent a fallback. The suite does not hit it.

After the metadata append, run `CheckStreamMaxCount` with the `maxCount` argument, not the column. Null means do not purge. `count > null` is false. Failure is not swallowed.

`CheckStreamMaxCount` counts messages. If the count is over the limit, read that many oldest messages and delete them one by one through `delete_message`. That writes `$deleted`. The read is the internal read, so the cache filter does not run first. The column filter keeps everything. Do not age-filter the purge page.

`TryScavenge` then reads `streams.max_count` by `id_original`. The column is null. `limit > 0` is false. It returns. It also returns immediately when the id equals the hash of `"$deleted"` or the id starts with `$`. Callers pass the original id, so the hash comparison does not match. The `$` prefix does. Do not make this method read the metadata JSON. Do not skip the call.

### List streams

The C# method is not the implementation. It compares `id_original >=` an integer token, appends `CONCAT` with a missing parenthesis, binds the pattern object rather than the text, and opens the reader with `SingleRow`. SQLite has no `CONCAT`. Copying it cannot pass the shared assertions. Do not port that method.

Implement the contract the other stores already pass. Continuation token is the decimal `id_internal`. `undefined`, `null`, and unparseable mean `-1`. The query is `id_internal > token`, `ORDER BY id_internal ASC`, `LIMIT maxCount`. Return `id_original`. The next token is the last row's `id_internal`. An empty page's token is `-1`.

Pass the pattern through. Do not escape `%` or `/`. Starting-with is `id_original LIKE pattern || '%'`. Ending-with is `id_original LIKE '%' || pattern`. There is no reversed column. Do not add one, and do not edit `Tables.sql` to create one. Do not register `CONCAT`.

Exclude `id_original` that starts with `$`. The first append creates `$position`, and that row sits in the `id_internal` sequence between user streams. An unfiltered page of 10 cannot equal `stream-0` through `stream-9`. `$deleted` and `$$` are the same class of internal row. No acceptance id starts with `$`. This filter is SQLite-only. Do not add it to the other stores.

The after-deletion case only asserts that the deleted id is absent and that no id is `undefined`. It does not assert that `$deleted` is absent. The `$` filter still applies. Do not return a null id for a deleted row. The row is gone.

### Subscriptions

Polling notifier already in common. Not a file watcher. Default poll is 1000 ms.

Fixture `max_subscription_count` is 100. The MySQL and MSSQL fixtures are 500. Set 100. `min_position` is 0.

### Clock and session

The fixture clock is injectable. Stream-limit tests move it.

`created_utc` is `DATETIME` with no time zone. `Microsoft.Data.Sqlite` writes text `yyyy-MM-dd HH:mm:ss.FFFFFFF`, no `T`, no `Z`. Kind is unspecified. The fixture clock is UTC. Bind that text, or the driver's datetime, and read it back as UTC at that resolution. If it shifts, stop. Do not change the machine timezone. Do not call `datetime('now')`.

There is no `sql_mode` and no session time zone. Do not set one.

### Schema

Copy `Scripts/Tables.sql` unchanged into `priv/`. It is the only script. Send it as the create-schema batch. It has no `GO`. Splitting on `;` is safe: two `CREATE TABLE` and one `CREATE INDEX`, no procedure body. Do not add `DELIMITER`. Do not edit the file. `CREATE TABLE IF NOT EXISTS` is what makes a second call succeed.

`PRAGMA foreign_keys = true` and `PRAGMA journal_mode = WAL` run on every open, after the file is opened, not as part of the script. Copy that. Foreign keys are on, so delete messages before the stream row. The C# statements already do.

`split` and `contains` are registered on the connection and unused. Do not require the driver to register functions. Do not call them. Do not block the spike on them.

## Test harness

Match `SqliteStreamStoreFixture`. There is no container.

- one temp file per fixture
- connection string `Data Source=<file>;Cache=Shared;`
- reuse that file across tests in the fixture
- first `Prepare` creates the schema and does not delete
- later `Prepare` deletes `messages` and `streams`, then `UPDATE sqlite_sequence SET seq = 0` for both names
- `Prepare` sets `DisableDeletionTracking` back to false

The C# connection-string factory ignores `isReadOnly` unless the string already contains `read only=true`. The fixture string does not. Every connection is read-write. Do not append `Read Only=True`.

`Cache=Shared` is the C# string. WAL is what lets a second connection see a commit. The suite does not overlap readers on one connection. If two connections to the same file cannot see each other's commits under WAL, stop. Do not require shared-cache mode unless that spike fails. Record which mode the spike used.

Do not pool fixtures. Do not start Docker. If the temp directory is not writable, stop and say so. Do not fall back to an in-memory database. The fixture is a file. `INTEGER PRIMARY KEY` and `sqlite_sequence` behave differently in some in-memory setups. Do not find out.

Copy the MSSQL suite wrappers into the SQLite app, for the groups the C# project compiles. They only delegate to acceptance. `end_per_testcase` in those wrappers calls that store's fixture. The copies must call the SQLite fixture. Do not edit the Postgres, MySQL, or MSSQL suites.

Copy the list-streams wrapper and the deletion-tracking wrapper too. They are part of done. They are not skipped.

The SQLite app `rebar.config` sets the hook:

```
{store_factory, {sql_stream_store_sqlite_fixture, start, []}}
```

Root `rebar3 ct` stays on Postgres. Run SQLite as that app's CT, not by replacing the root factory. The first smoke test must show the factory is the SQLite fixture. If the root hook wins, stop and fix hook selection before any store code.

Fixture values: deletion tracking flag false, mutable, ignored by delete; `min_position` 0; `max_subscription_count` 100; injectable clock.

CT groups are the ones already in the acceptance suites, including `list_streams` and `deletion_tracking`: `append_stream`, `read_stream`, `read_all`, `read_head`, `delete_stream`, `delete_message`, `deletion_tracking`, `stream_metadata`, `stream_limits`, `list_streams`, `subscriptions`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres, MySQL, and MSSQL `rebar3 ct` stay green after every phase.

### 0. App and file

- New app `sql_stream_store_sqlite`. Depend on `sql_stream_store_common` and `esqlite`.
- Copy `Tables.sql` into `priv/`, unchanged.
- Do not register the app on the root CT hook.
- `rebar3 compile` succeeds, the other three stores included.
- Fixture module and one smoke test: create the temp file, open it, `SELECT 1`. The factory in that test is the SQLite fixture.

### 1. Call spike

Stop if any of these fail. Do not write append logic on a broken bind.

- `Tables.sql` installs. A second call does not fail.
- A parameterized statement can see `@streamId`. The statement text is unchanged.
- Several statements in one transaction share one connection. A rollback removes the rows.
- An explicit `position` of `0` round-trips as `0`. The next explicit `1` round-trips as `1`. `AUTOINCREMENT` was not allowed to assign `1` to the first row.
- `$position` created at `-1`, then incremented, reads back as the head.
- `00112233-4455-6677-8899-aabbccddeeff` reads back as that dashed string.
- A 36-character id matches `text` with no padding.
- Text longer than 8000 characters round-trips.
- `created_utc` round-trips in UTC, at `yyyy-MM-dd HH:mm:ss.FFFFFFF` resolution.
- The literal `true` in `CASE WHEN @includeJsonData = true` is true when the parameter is `1`. Record `sqlite_version()`.
- Two connections to the same file see a committed row. Record whether that needed shared cache.

### 2. Schema, append, read stream

Stream id module. Append, including the empty-list shortcut, every idempotency branch, and `CheckStreamMaxCount`. Read stream forwards and backwards, prefetch and `GetJsonData` as written. Wrong-expected-version mapping, including the expected version the C# throw uses, which is not always the caller's.

This unblocks the append and read-stream groups.

### 3. Read all and head

No position conversion. The theory tables above are the contract. Gap reload. Empty head is `-1`. Empty backwards page is from `0`, next `0`. Backwards next position is the last returned message, minus 1, floored at `0`.

### 4. Delete stream, delete message

One transaction for the deletes. `$deleted` appends after commit, unless the flag is set. Two `$deleted` messages on the any-version path when metadata existed and tracking is on. One on the expected-version path, even if metadata existed. The deletion-tracking group runs here. Flag true, delete still happens, `$deleted` stays empty.

### 5. Metadata, max age, max count

Same JSON key order. Nulls are JSON `null`. Cache on, 1 minute, 10000 entries. Purge after append only when the result's `MaxCount` has a value, including the `0` from a NULL column. Purge after set-metadata from the argument. `TryScavenge` stays a no-op. Failures propagate. Clock injection. The max-age filter uses the cache, not the column.

### 6. List streams

Not the C# method. `id_internal` order, token is that id, patterns passed through, `$` ids excluded. Including `/` and `%`. This unblocks the list-streams group.

### 7. Subscriptions

Common poller. The four skipped C# tests stay skipped, with the same reasons.

### 8. File isolation

After the acceptance suite is green:

- a second `create_schema_if_not_exists` on the same file does not fail
- a second temp file does not see the first file's streams

There is no version to check and no grant to deny. Do not add those tests.

## Out of scope

In-memory, HAL, and the HTTP client are separate plans, and they are done. Do not change this store from those plans. Postgres, MySQL, or MSSQL changes. Editing `Tables.sql`. Writing `streams.max_age` or `streams.max_count`. Docker. An in-memory database. A fixed append that keeps messages when `MaxCount` comes back as `0`. A second `$deleted` message on the expected-version delete path. Un-skipping the commented-out prefetch tests.

## Definition of done

The SQLite factory runs every test the C# SQLite project compiles, plus the list-streams group and the deletion-tracking group. Failures name the C# test they came from. Skipped cases are skipped for the recorded reason: the commented-out prefetch tests, and the four subscription tests. The two csproj exclusions are not a skip reason. A second temp file does not see the first file's streams. Default `rebar3 ct` still runs the Postgres suite, and it still passes. The MySQL suite still passes. The MSSQL suite still passes.

## C# files to read before coding a phase

- `src/SqlStreamStore.Sqlite/SqliteStreamStore*.cs`
- `src/SqlStreamStore.Sqlite/SqliteCommandExtensions*.cs`
- `src/SqlStreamStore.Sqlite/StreamIdInfo.cs`
- `src/SqlStreamStore.Sqlite/SqliteStreamId.cs`
- `src/SqlStreamStore.Sqlite/SqliteStreamStoreSettings.cs`
- `src/SqlStreamStore.Sqlite/SqliteAppendResult.cs`
- `src/SqlStreamStore.Sqlite/Extensions.cs`
- `src/SqlStreamStore.Sqlite/Scripts/Tables.sql`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMaxAgeCache.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMessageIdGenerator.cs`
- `src/SqlStreamStore/Streams/Deleted.cs`
- `src/SqlStreamStore/Streams/MetadataMessage.cs`
- `tests/SqlStreamStore.Sqlite.Tests/SqliteStreamStoreFixture.cs`
- `tests/SqlStreamStore.Sqlite.Tests/SqliteStreamStoreAcceptanceTests.cs`
- `tests/SqlStreamStore.Sqlite.Tests/SqlStreamStore.Sqlite.Tests.csproj`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.ListStreams.cs`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.DeletionTracking.cs`
- `src/SqlStreamStore.Postgres/PgSqlScripts/ListStreams.sql`
- `src/SqlStreamStore.Postgres/PgSqlScripts/ListStreamsStartingWith.sql`
- `src/SqlStreamStore.Postgres/PgSqlScripts/ListStreamsEndingWith.sql`
- `src/SqlStreamStore.Postgres/PostgresStreamStore.Delete.cs`

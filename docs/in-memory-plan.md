# In-memory port plan

Erlang port of `InMemoryStreamStore` in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres, MySQL, MSSQL, and SQLite are done.

In-memory acceptance is green. HAL is `docs/hal-plan.md`. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`. Do not change the Postgres, MySQL, MSSQL, or SQLite stores, their SQL, or the default `rebar3 ct` factory.

The store to port is `InMemoryStreamStore`. There is no schema, no script, no driver, and no Docker. The C# class owns append, expected version, idempotency, delete, read, list, and max count in memory.

## Goal

One-to-one behavioral parity with the tests the C# in-memory project actually compiles, run against a new store instance per test.

The contract is `tests/SqlStreamStore.AcceptanceTests`, minus the one file `SqlStreamStore.Tests.csproj` excludes:

- `AcceptanceTests.DeletionTracking.cs`

Reuse `apps/sql_stream_store_acceptance`. Do not fork assertions. Keep the same test names, inputs, and assertions for every file that project compiles. List streams is included. The dispose tests in `AcceptanceTests.cs` are included. They already live in the lifecycle group.

That exclusion is intentional. The fixture getter and setter throw `NotSupportedException`. The store has no flag. Deletes always append `$deleted`. Do not implement the flag. Do not run the deletion-tracking group. Unlike SQLite, this is not unfinished C# code.

Commented-out C# tests stay skipped, with the same reason. The four skipped subscription tests stay skipped, with the same reasons. Neither is the definition of done.

Five C# bugs are not copied. The compiled tests do not hit them. This app tests them. Read by `StreamVersion`, not by list index. Delete-stream expected version compares with `CurrentVersion`, and an empty stream does not throw. A delete hole in read-all is returned immediately. Do not wait 3000 ms for it to fill. Read-all backwards starts at the newest position less than or equal to `from`, and the end is the root, not position `0`. Expected-version idempotency matches by `StreamVersion`. The any and no-stream checks still use the list.

## Current state

Already done:

- `sql_stream_store` behaviour, records, sentinels, subscriptions, polling notifier.
- Acceptance suites. A Common Test hook injects `store_factory`.
- Metadata JSON shape and deterministic metadata message ids, in the other stores. Copy the functions into this app. Do not call those modules.
- Gap reload and max-age filtering, in those stores. Copy the cache filter, not their column filter. Do not copy the gap-reload wait. This store has no in-flight reservation. Do not lift either into the behaviour.

Not done:

- No in-memory app.
- Root `rebar.config` always injects the Postgres factory. An in-memory suite picked up by default `rebar3 ct` would talk to Postgres. Isolate the factory before writing store code.

## What "one-to-one" means

Same rules as the other ports.

- Each live C# test is already one Common Test function. The in-memory app only supplies a factory.
- JSON is compared structurally. Do not require identical whitespace. Metadata key order is still part of the message id. See metadata below.
- Read-stream theories ignore `Position`. Do not invent stricter checks.
- Errors are `{error, wrong_expected_version}` and `{error, disposed}`. The throw uses the caller's expected version. Do not rewrite it.

Message ids are the dashed string the caller sent. Not a hash. Not a mixed-endian GUID. Acceptance ids are `00000000-0000-0000-0000-` plus a 12-digit number. Those ids have no hex letters. Metadata message ids do. Store the string. Do not parse it and reformat it.

## Architecture

There is no SQL. Erlang reimplements the C# class. Do not invent tables. Do not copy a script from another app. Do not open `esqlite`, `epgsql`, or a container.

```
apps/sql_stream_store_common/       unchanged behaviour, records, subscription worker
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        unchanged
apps/sql_stream_store_mssql/        unchanged
apps/sql_stream_store_sqlite/       unchanged
apps/sql_stream_store_in_memory/    process-owned lists, push notifier
apps/sql_stream_store_acceptance/   reused, not forked
```

No hex dependency beyond what `sql_stream_store_common` already pulls. `crypto` is needed for the metadata message id. Do not add a driver.

One process owns the state. The C# lock is a reentrant `ReaderWriterLockSlim`. A `gen_server` call from inside `handle_call` deadlocks. Nested append, read, and delete are function calls on the state, not calls back into the process. Subscriptions stay on the common worker, which already calls the store from another process. Do not call the store from inside its own `handle_call`.

The append result is the stream's version and position after the append and before the max-count purge. Compute it then. The purge may append to `$deleted`. That does not change the user stream's version. Still return the pre-purge numbers.

### Public API

The behaviour is unchanged. Tests keep calling `sql_stream_store:*` on `{store, Module, State}`.

There is no `create_schema_if_not_exists`, `drop_all`, `check_schema`, `get_schema_creation_script`, `grant_read`, or `grant_append`. Do not add them. The C# acceptance class adds no tests for them.

There is no `ScavengeAsynchronously` setting. Do not add one. Max-count purge after append and after set-metadata is awaited. A purge failure is not swallowed. Max-age purge is not that path. See max age below.

There is no deadlock retry. Do not add one. There is no `SQLITE_BUSY` and no SQL error to map onto `{error, wrong_expected_version}`.

There is no log-name setting. The C# constructor accepts one and the fixture does not pass it. Do not add one.

### Sentinels

Same numbers as `sql_stream_store.hrl`.

| Name | Value |
|---|---|
| `expected_version` no_stream / any / empty_stream | -3 / -2 / -1 |
| `stream_version` start / end | 0 / -1 |
| `position` start / end | 0 / -1 |
| empty head | -1 |
| schema version | none |

Do not invent a schema version.

## Do not copy these habits

- No procedures, no `sp_executesql`, no `CALL`, no refcursors, no composite array, no table-valued parameter.
- No `__schema__`, no `dbo`, no file, no second schema. Isolation is a new instance.
- No stream-id hash. No `CHAR(42)` pad, no `bpchar`, no SHA1 of the id. The id is the original string. `$$` ++ id is the metadata stream id, stored as that string. Not SHA1 of `$$` ++ id. The SQL stores hash. This store does not. Do not call their stream-id modules.
- No position conversion. Do not subtract 1. The client assigns the position. See positions below.
- No MySQL `create_empty_stream` skip. The empty-append shortcut for `expected_version >= 0` does exist here. That is the base class. Do not skip it.
- No deadlock mapping. No retry count.
- No scavenge procedure. There is no `TryScavenge`. Do not add one. The purge is `CheckStreamMaxCount`.
- No `DisableDeletionTracking`. The fixture throws. The store always writes `$deleted`. Do not honor a flag this store does not have. See deletion tracking below.
- No metadata columns. There is no `streams` row to update. `set_stream_metadata` appends one message to `$$` ++ id. The live max-age filter is the metadata cache.
- The metadata cache is on. This store uses the four-argument base constructor. Expire is 1 minute. Max size is 10000. Postgres, MySQL, and MSSQL V3 use the two-argument constructor, which disables the cache. Do not copy that. Do not disable the cache. SQLite's cache is the one to copy, not its SQL.
- Subscriptions are not the common poller. This store pushes. See subscriptions below. Do not start `sql_stream_store_notifier`.
- List streams is the C# method. Insertion order, integer token, literal prefix and suffix, null holes left in place, `$` ids included. Do not copy the SQL list. Do not exclude `$`. Do not sort. See list streams below.
- Read stream searches by `StreamVersion`. The C# loop uses the list index. That is a bug. Do not copy it. See read stream below.
- Delete-stream expected version compares with `CurrentVersion`. The C# check uses the last remaining message, and an empty list throws. Do not copy either. See delete stream below.
- Do not wait 3000 ms on a delete hole. That wait is for an in-flight SQL sequence number. This store has none. See gap reload below.
- Do not decrement `CurrentVersion` or `CurrentPosition` on delete. The append-after-delete test depends on the version staying put.
- Expected-version idempotency matches by `StreamVersion`, not by list index. The any and no-stream checks still use the list. Do not rewrite those. See append below.

## Store behavior

### Stream ids

The original string. If it is a GUID, do not normalize it. If it is not, do not hash it. Case is preserved. `/` and `%` are ordinary characters.

Public append, delete stream, and delete message reject an id that starts with `$`. Set-metadata and get-metadata reject a leading `$` unless the id is exactly `$deleted`. Internal append of `$$` ++ id and of `$deleted` bypasses that check, because those calls do not go through the public guard. Copy the rule. Do not hash either internal id.

An empty append with expected version no-stream or any creates the stream if it is missing. It is added to the stream dictionary and to the id list. Version stays `-1`. Position stays `-1`. A later read is `success`, not `stream_not_found`. A test asserts that position is less than `MinPosition` (`0`).

### Message ids

Store the dashed string the caller sent. C# `Guid` equality is not a license to rewrite case. The Erlang tests compare the strings they sent. If a round-trip changes case, stop. Do not parse to a GUID and reformat to hide it.

Deleted-message ids are random. Not deterministic. Tests check the type and the JSON body, not that id. Metadata message ids are deterministic. See metadata below.

### The root message and positions

The constructor puts one node at the head of the all-stream linked list. It is not in the stream dictionary. It is not in the id list. Reads do not return it. List streams does not return it.

| Field | Value |
|---|---|
| stream id | `"<in-memory-root-message>"` |
| message id | a new random id, once, at construction |
| stream version | -1 |
| position | -1 |
| created | the clock at construction |
| type, json data, json metadata | null |

The position counter starts at `0`. Each new real message takes the current value, then increments. The first real message is position `0`. The root does not consume a position. A single message means the all-stream head is `0`. Three messages mean the head is `2`.

- `ReadHeadPosition` is the last linked-list node's position. Only the root remains means `-1`. An empty append that created a stream does not add a node, so the head stays `-1`.
- `ReadStreamHeadPosition` is that stream's `CurrentPosition`. No stream means `-1`. An empty stream is `-1`.
- `ReadStreamHeadVersion` is that stream's `CurrentVersion`. No stream means `-1`. An empty stream is `-1`.
- Append returns those two fields. Not a sequence. Not `last_insert_rowid()`.

Deleted messages are removed from the linked list. Positions are not reused. The all-stream head moves backward to the last remaining node, or to `-1` when only the root remains. The stream's `CurrentPosition` does not move. After every message in a stream is deleted, the stream head position is still the last appended position. The all-stream head is not that number. Do not unify them.

### Append and idempotency

Expected version no-stream (`-3`) or any (`-2`), and the stream is missing: create it, append, add the id to the id list. Same expected version, and the stream exists: append into it. Do not add the id again.

Any other expected version, and the stream is missing: `{error, wrong_expected_version}`. Do not create it. Empty-stream (`-1`) is this branch. It is not no-stream and it is not any.

Then the stream's own check:

- Expected version greater than `CurrentVersion`: wrong expected version. Do not append.
- Expected version any, and the batch is non-empty, and the first message id is already in the stream: the following ids must match the following stored messages, in order. The batch must not run past the end of the list. A match returns the current version and position and writes nothing. A mismatch is wrong expected version. If the first id is not stored, append the whole batch. Do not pre-check the later ids. A later duplicate id is not wrong expected version. The C# dictionary add throws. Do not map that throw onto wrong expected version. The compiled tests do not hit it.
- Expected version no-stream, and the stream already has messages: the new batch must not be longer than the stored list, and each id must match the stored id at the same index. A shorter matching prefix returns without writing. A longer batch, or any mismatched id, is wrong expected version. An empty stored list appends.
- Otherwise the expected version is the current version, or it is below the current version. Below, and `CurrentVersion >= 0`: each new message must match the stored message whose `StreamVersion` is `expectedVersion + i + 1`. A missing version, or a mismatched id, is wrong expected version. A full match returns without writing. Do not use that number as a list index. The C# loop does, so a retry after a hole throws even when the id is stored at that version. With no holes, version and index are the same number, and the suite passes either way. Equal to the current version: if any new message id is already in the stream, wrong expected version. Otherwise append.

A matching idempotent append does not signal subscribers. It does not move the version. It does not move the position.

Versions `0`, `1`, `2`, delete version `1`, append at expected version `1` the id stored at version `2`: success, nothing written, version still `2`. The C# index `2` is past the list, so it throws. The shared suite does not call it. This app tests it. See phase 3.

Appending assigns version and position before the insert. `CurrentVersion` starts at `-1` and increments first, so the first message is version `0`. `CurrentPosition` becomes the assigned position. Then the message is added to the stream list, to the id map, and after the last all-stream node. The root stays first.

An empty batch that reaches `AppendEvents` still signals. See the shortcut below for the batch that never gets there.

### Empty append

The base class, before the store:

- Zero messages and `expectedVersion >= 0`: return `AppendResult(expectedVersion, ReadHeadPosition())`. Do not create the stream. Do not check the version. Do not purge. Do not signal.

Zero messages and no-stream or any do enter the store. A missing stream is created at version `-1`, position `-1`, and added to the id list. `AppendEvents` on an empty array writes nothing and still signals.

Zero messages and empty-stream (`-1`) are not the shortcut. A missing stream is wrong expected version. An existing empty stream has `CurrentVersion` `-1`, so the expected-version path appends nothing and signals.

### Read stream

`start` is a stream version. Take messages whose `StreamVersion` is greater than or equal to it, in list order, up to the count. Do not use `start` as an index. After a delete the list is compacted and the stored versions are not rewritten. The C# loop then misses a message whose version is past the hole. The compiled tests read from `0` after a delete, so both behaviors pass those tests. This port does not miss the message.

Forwards, stream missing: `stream_not_found`, from is the start, next, last, and last position are `-1`, is-end is true. The C# next-page function throws `InvalidOperationException` with the text `Cannot read next page of non-exisitent stream`. If a test calls next on that page, fail. Do not return another not-found page.

Forwards, stream present: the message's `StreamVersion` is the version stored at append.

- Last stream version is `CurrentVersion`. Not the last remaining message's version. Not decremented by delete.
- If that last version is `-1`, next version is `0`.
- If the page is empty and the last version is not `-1`, next version is the last version plus 1.
- Otherwise next version is the last returned message's `StreamVersion` plus 1.
- Is-end is true when no message with `StreamVersion >= start` remains untaken. That includes an empty page because the start is past every version, and an empty stream. It is false when the count stopped the walk and a later message exists. The C# check is index equality. Do not copy it. With no holes the theories agree.

The delete-message tests read forwards from `0` and assert:

| After | Length | Last version | Next version |
|---|---|---|---|
| delete the first of two | 1 | 1 | 2 |
| delete the only message | 0 | 0 | 1 |
| delete both of two | 0 | 1 | 2 |
| delete the last of three, then append at expected version 2 | 3 | 3 | not asserted |

That last append succeeds because `CurrentVersion` is still `2`. Decrementing it would throw. Do not decrement it.

Versions `0`, `1`, `2`, delete version `1`, read forwards from `2`: the message with version `2`. Not an empty page. Last version is still `2`. Next is `3`. The C# index read from `2` returns nothing. This is the fix. The shared suite does not call it. This app tests it. See phase 3.

Backwards does not use the from-version as an index either. End (`-1`) starts at the highest `StreamVersion`. A number starts at the greatest `StreamVersion` less than or equal to it. None means an empty page. Then walk down the list. Last stream version is the last remaining message's `StreamVersion`, or `-1` if the list is empty. That is not `CurrentVersion`. Forwards and backwards disagree after a delete of the last message. Keep that disagreement. The theories assert last version `2` with nothing deleted, and both fields are `2` then. Do not unify them. Next version is the last returned message's version minus 1, or `-1` if the page is empty. Is-end is next version less than `0`.

Versions `0` and `2` remain. Backwards from `2` returns version `2`. A next page from `1` returns version `0`. The C# index read from `2` returns nothing.

Prefetch false stores a function, not the JSON. Calling it reads under the lock. A missing stream returns null. A missing message id returns the empty string. The commented-out prefetch tests stay skipped. Still implement both paths. Do not skip the function because those tests are commented out.

### Read all

The internal parameter is named exclusive. The walk includes the first node whose position is greater than or equal to the argument. The public name, inclusive, is the one the tests use. Do not skip the message at the requested position.

Forwards starts at the root. Only the root, so `Next` is null: empty page, from `0`, next `0`, is-end true, no messages. That check runs before the walk. A forwards read of an empty store from `5` still returns `0` and `0`. Do not return the requested position. Do not return the root.

Otherwise walk while `position < from`. Past the end: empty page, from and next are the requested position, is-end true. Then take up to `maxCount` nodes. From-position on the page is the first returned message's position, or `0` if the page is empty and this branch did not take the past-the-end return. Next position is the following node's position, or the last returned position plus 1 if there is no following node. Is-end is no following node.

Three messages at positions `0`, `1`, `2`. This is the forwards theory. Do not invent stricter checks. Do not subtract 1.

| from | max | count | from | next |
|---|---|---|---|---|
| 0 | 3 | 3 | 0 | 3 |
| 0 | 4 | 3 | 0 | 3 |
| 0 | 2 | 2 | 0 | 2 |
| 1 | 2 | 2 | 1 | 3 |
| 2 | 1 | 1 | 2 | 3 |
| 3 | 1 | 0 | 3 | 3 |

Backwards, only the root: the same empty page, from `0`, next `0`, before End is converted. The empty backwards theory row is from `-1`, count `0`, from `0`, next `0`.

Otherwise End (`-1`) becomes the last real message's position. A number starts at the greatest position less than or equal to `from`. The C# walk starts at the first position greater than or equal to `from`, so a hole makes the page start at the next newer message. Do not copy that. No message at or before `from` is an empty page, from `0`, next `0`, is-end true. `from` greater than every real position is past the head: empty page, from and next are the requested position, is-end true. Do not start at the head. The other stores return that empty page too.

Then walk backward from that start. Do not include the root. Stop at the root or at the count.

Is-end is true when the walk reached the root, or the page is empty. The C# check is the included message's position equal to `0`. After position `0` is deleted, that check is false and the next position is the root's `-1`, which is End, and the caller starts over. Do not copy that. Next position is `0` when is-end. Otherwise it is the next older real message's position, not the root. From-position is the first returned message's position, or `0` if none.

With no deletes, position `0` is the oldest message, so reaching the root and including position `0` are the same case. The theory table still holds.

Same three messages. This is the backwards theory.

| from | max | count | from | next |
|---|---|---|---|---|
| -1 | 1 | 1 | 2 | 1 |
| 2 | 1 | 1 | 2 | 1 |
| 1 | 1 | 1 | 1 | 0 |
| 0 | 1 | 1 | 0 | 0 |
| -1 | 3 | 3 | 2 | 0 |
| -1 | 4 | 3 | 2 | 0 |
| empty, -1 | 1 | 0 | 0 | 0 |

A delete removes the node. Forwards skips the hole and starts at the next position that exists. Backwards skips it and starts at the newest position that is still less than or equal to `from`. Do not leave a tombstone to keep positions contiguous. Do not renumber.

Positions `0`, `1`, `2`, delete position `1`, read backwards from `1`: the message at position `0`. Not position `2`. From-position is `0`, next is `0`, is-end true. Delete position `0`, read backwards from End with a count that includes the oldest remaining message: is-end true, next is `0`, not `-1`. The shared suite does not call either. This app tests them. See phase 3.

### Gap reload

Do not copy it.

`ReadAllForwards` in the base class waits 3000 ms when the page is the end, has more than one message, and the positions are not contiguous. That wait is for an in-flight SQL sequence number. The reload does not loop. A hole that is still there is returned after the wait.

This store assigns the position before append returns. There is no in-flight reservation. A hole is a delete. It will still be there after 3 seconds. Return the page. Do not wait. Do not fill the hole. Do not renumber. Subscriptions use this read. They must not wait either.

The compiled delete-and-read-all tests leave a single remaining message, so the C# length check would have skipped the wait anyway. A page that is the end and has two or more messages with a hole is the case this port must not sleep on. This app tests that. See phase 3.

The max-age filter still runs after the page is built. A message it removes is not a gap. Do not reload because the filter shortened the page.

### Delete stream

Missing stream and `expectedVersion >= 0`: wrong expected version. Missing stream and any, no-stream, or empty-stream: return. No `$deleted` for that id. Then still delete `$$` ++ id with expected version any. A missing metadata stream is the same no-op.

Present stream and expected version is not any: compare with `CurrentVersion`, not with the last remaining message's `StreamVersion`. They differ after the last message was deleted. A mismatch is `{error, wrong_expected_version}`. Do not throw.

An empty message list is not a crash. `CurrentVersion` is `-1`. Expected version `-1` matches, and the delete proceeds. Any other non-any expected version is wrong expected version. The C# `Last()` throws `InvalidOperationException` before it can compare. Do not copy that throw.

After the last message was deleted, `CurrentVersion` is still that message's version. A delete at that expected version succeeds. A delete at the last remaining message's version does not, unless the two numbers are equal. The compiled tests delete before any message delete, so last message version and `CurrentVersion` are the same number. Both rules pass those tests. This app tests the split. See phase 3.

A delete that proceeds removes the stream from the dictionary, removes every message from the all-stream, clears the stream's lists, and sets that slot in the id list to null. It does not remove the slot. Then it appends one `$stream-deleted` message to `$deleted` with expected version any. That append creates `$deleted` if needed and adds `"$deleted"` to the id list.

Then delete `$$` ++ id with expected version any. If that metadata stream exists, that is a second `$deleted` message, and its JSON stream id is `$$` ++ id. If it does not exist, there is no second message. The compiled delete tests do not set metadata, read `$deleted` backwards one message, and expect the user stream id. A second message when metadata does not exist fails that test. Omitting the second message when metadata does exist diverges from the C# delete. Copy both.

`$deleted` JSON is `{"StreamId":"<id>"}`. The message id is random. The type is `$stream-deleted`.

### Delete message

Missing stream: return. Do not append. Missing message id: return. Do not append. The head does not move. A test asserts that.

A hit removes the message from the stream list, from the id map, and from the all-stream. It does not change `CurrentVersion` or `CurrentPosition`. It does not rewrite later versions. Then it appends one `$message-deleted` message to `$deleted` with expected version any.

JSON is `{"StreamId":"<id>","MessageId":"<dashed id>"}`. The type is `$message-deleted`. The tracking message's own id is random.

### Deletion tracking

Not supported. There is no flag, no column, and no parameter. Every successful stream delete and every successful message delete appends to `$deleted`, including max-count purge and max-age purge, because those go through delete message.

The fixture getter and setter throw. Do not return false. Do not no-op the setter. The deletion-tracking group is not in this app's suites. If a test calls the setter, it must fail. Do not make it succeed.

### Metadata, max count, max age

Metadata stream id is `$$` ++ the original id. Not a hash. Set-metadata builds one message, type `$stream-metadata`, no JSON metadata, and appends it at the caller's expected version. Any or no-stream creates that stream and adds `$$` ++ id to the id list. A specific version requires the stream to exist.

JSON key order is `StreamId`, `MaxAge`, `MaxCount`, `MetaJson`. Nulls are JSON `null`, not omitted, not `-1`. The message id is hashed over that text. Copy the UUID v5 already in the SQLite store, including the byte swaps. Namespace is `8D1E0B02-0D78-408E-8211-F899BE6F8AA2`. Source is the JSON, then the expected version as a little-signed 32-bit integer, then `$$` ++ original. Do not hash a hashed id. There is no hashed id. Do not call the SQLite module. Copy the function.

Get-metadata reads that stream backwards, one message, prefetch true. Not found is version `-1` and nulls. Found uses the page's last stream version and the JSON. Do not create an empty metadata stream. A backwards read of an empty one has no message, and the C# code indexes `[0]`. Do not add a fallback.

After every append that entered the store, read metadata and `CheckStreamMaxCount`. A null max count does not purge. A max count of `0` is a value. If the message count is greater than it, purge the oldest `count - maxCount` messages, read forwards from `0` with prefetch false, and delete each by id. Failures propagate. The append result was already captured.

Set-metadata then purges the user stream from the argument, not from a re-read. Null means do not purge. `0` means purge all if the count is greater than `0`. The returned version is the metadata append's version.

The cache is on. Expire is 1 minute. Max size is 10000. The key is the stream id the read returns, the original string. The fixture clock is the cache clock. Read it on each check. A hit younger than 1 minute returns the cached max age. A miss calls get-metadata.

`$` streams are kept. Null max age is kept. Do not treat max age `<= 0` as keep. That is the other overload, and this store does not use it. Max age `0` expires every message whose created time plus `0` seconds is not after now. Equal expires. The comparison is `created + max_age seconds > now`. The clock unit is microseconds, the same as the other fixtures. `created_utc + MaxAge * 1000000 > now`.

Expired messages are removed from the page. Next version and next position were computed before the filter. Do not recompute them. The purge of an expired message is queued, not awaited by the read. One at a time. A purge failure does not fail the read. Max-count purge is the awaited path. Do not swap them. Do not delete inside the read `handle_call` by calling the process again. Enqueue, return the page, run the delete after the call returns.

### List streams

This is the C# method. The SQL list is not the contract here.

The id list is insertion order. A delete sets that slot to null and leaves the slot. `$deleted` and `$$` ++ id are added when their first append uses no-stream or any, which is how this store creates them. They are not filtered out.

The continuation token is an integer index into that list, including the null slots. `int.TryParse` failure, including `undefined` and `""`, means index `0`. Do not copy the SQL `-1`. Skip that many raw slots, drop nulls, drop ids that fail the pattern, take `maxCount`.

The next token is the index of the last returned id, plus 1, as a decimal string with no padding. An empty page's token is `"0"`. The tests call next once on the empty page and check the length. They do not call next again. `"0"` on that page is what the C# code returns. Do not invent a finished token.

Patterns are literal. Anything, starts-with, ends-with. Not SQL `LIKE`. Do not escape `%` or `/`. Do not treat them as wildcards. Comparison is case sensitive. The acceptance cases cover `stream`, `stream/1`, and `stream%1`.

After delete of `stream-1`, with `stream-2` still present, the list contains `stream-2` and `$deleted`, and does not contain null or `stream-1`. The test only forbids null and `stream-1`. Do not filter `$deleted` to make the list "cleaner".

### Subscriptions

Use `sql_stream_store_subscription`. Do not reimplement the pull loop. Do not change that module. It already advances a stream subscription by `StreamVersion + 1` and then reads from that number. This store searches by that version. Do not treat it as an index. With no deletes the two agree, and the compiled tests pass either way. After a hole, the version search is what lets the worker see the next message.

Do not start `sql_stream_store_notifier`. That process polls `read_head_position` and notifies only when the head increases. This store signals from `AppendEvents`, including an empty batch that does not move the head. An idempotent return does not signal. A delete that does not append does not signal. A delete that appends `$deleted` signals because that append does.

The worker sends `{subscribe, self()}` and waits for `store_appended` or `stop`. Provide a notifier in this app that accepts subscribe and delivers `store_appended`. Coalesce the way `_onStreamAppended` does: if a signal is already scheduled, drop the new one. Deliver, then clear the flag. The worker already flushes extra `store_appended` messages. Do not add a poll fallback to paper over the coalesce. The skipped tests are the ones that hang on that race.

Dispose of the store drops live subscriptions and stops the notifier, the same outcome as the other stores. Stream dispose notifies `disposed`. All-stream dispose only cancels, and the worker notifies when it next observes the flag. That split is already in the common module. Do not change it. A second dispose does not throw.

Empty head is `-1`. The common all-stream init already turns that into next `0` via head plus 1, and leaves head `0` at `0`. Do not special-case `-1` in this store's subscribe path.

Default page size is 10. That is the common module. `max_subscription_count` is 500. The skipped multi-subscription test is the one that reads it. Set 500 anyway. Do not copy SQLite's 100.

The four skipped tests stay skipped, with the same reasons:

- `Can_have_multiple_subscriptions_to_all` — `Hanging on CI. DH to investigate`
- `Can_have_multiple_subscriptions_to_stream` — `Hanging on CI. DH to investigate`
- `When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed` — `Race condition in CI. To investigate DH`
- `When_dispose_store_then_should_dispose_all_stream_subscriptions` — `Race condition. Disabling to get green CI. To be addressed. DH`

### Dispose

`{error, disposed}` after dispose, including read-all. A second dispose returns `ok`. Dispose clears the all-stream and the stream dictionary and drops subscriptions. Do not require the process to still be alive for the second dispose. The lifecycle test disposes, then the fixture stop must not fail.

### Clock

The fixture passes a fun the store calls on each append and each cache check. `set_utc_now` replaces that fun. A time captured at start is wrong. Stream-limit tests move the clock after the store exists. The unit is microseconds. There is no `DATETIME` text and no `datetime('now')`. Do not format one.

## Test harness

Match `InMemoryStreamStoreFixture`. There is no container and no file.

xunit builds a new class instance per test, and `InitializeAsync` builds a new store. Do that. One new instance per testcase. Do not pool. Do not reuse a store and delete rows. There are no rows. A reset that is not a new instance will get dispose wrong: the lifecycle test kills the store, and the next test must not see it.

The clock fun is read on each operation. `min_position` is `0`. `max_subscription_count` is `500`. The deletion-tracking getter and setter throw. Do not put a working setter on the fixture map. The deletion-tracking group is not registered, so the acceptance helper is not called. A setter that no-ops would hide a suite that was wired up by mistake.

Copy the SQLite suite wrappers into this app, for the groups the C# project compiles, plus lifecycle. They only delegate to acceptance. `end_per_testcase` must tolerate a store the test already disposed. Do not edit the other apps' suites.

Do not copy `sqlite_deletion_tracking_SUITE`. That group is the excluded file.

The in-memory app `rebar.config` sets the hook:

```
{store_factory, {sql_stream_store_in_memory_fixture, start, []}}
```

Root `rebar3 ct` stays on Postgres. Run this app's CT, not by replacing the root factory. The first smoke test must show the factory is this fixture. If the root hook wins, stop and fix hook selection before any store code.

CT groups: `append_stream`, `read_stream`, `read_all`, `read_head`, `delete_stream`, `delete_message`, `stream_metadata`, `stream_limits`, `list_streams`, `subscriptions`, `lifecycle`. Not `deletion_tracking`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres, MySQL, MSSQL, and SQLite `rebar3 ct` stay green after every phase.

### 0. App and instance

- New app `sql_stream_store_in_memory`. Depend on `sql_stream_store_common`. No driver.
- Do not register the app on the root CT hook.
- `rebar3 compile` succeeds, the other four stores included.
- Fixture module and one smoke test. The factory in that test is this fixture. `start` returns a store. A second `start` does not see the first store's streams. `dispose` then read-all is `{error, disposed}`. A second dispose is `ok`. `set_utc_now` is visible to the next append. There is no file and no schema call.

### 1. Append and read stream

Stream ids are the original strings. Append, including the empty-list shortcut, every idempotency branch, and the create-if-missing path for no-stream and any. Expected-version idempotency matches by `StreamVersion`. Any and no-stream still use the list. Read stream forwards and backwards by `StreamVersion`, not by index. Prefetch and `GetJsonData` as written. Wrong-expected-version uses the caller's expected version.

This unblocks the append and read-stream groups.

### 2. Read all and head

The root node. No position conversion. The theory tables above are the contract. No gap wait. A hole is returned as a hole. Empty head is `-1`. Empty forwards page is from `0`, next `0`, even if the requested from was not `0`. Backwards starts at the newest position less than or equal to `from`, except End and a `from` past the head. Next position is `0` at the end, otherwise the next older real message. Not `-1`.

The lifecycle group runs here. Dispose then read-all is `{error, disposed}`.

### 3. Delete stream, delete message

One `$deleted` when the user stream existed and metadata did not. Two when metadata existed: the user id, then `$$` ++ id. None when the user stream was missing and expected version was not `>= 0`. Missing message id does not move the head. `CurrentVersion` stays. Expected version on a present stream compares with `CurrentVersion`. An empty stream does not throw. The deletion-tracking group does not run.

The shared suite does not cover these fixes. This phase adds them, in this app, not in the acceptance app:

- Versions `0`, `1`, `2`, delete version `1`. Read forwards from `2` returns the version-`2` message. Read backwards from `2` returns it. A next backwards page from `1` returns version `0`.
- Append three, delete the last message, delete the stream at expected version `2`. That is `CurrentVersion`. It succeeds, and `$deleted` has one message for that id. A fresh empty stream deleted at expected version `0` is `{error, wrong_expected_version}`, no `$deleted`, and the process is still up. The same empty stream deleted at expected version `-1` succeeds.
- Append three messages, delete the middle one, read-all forwards from `0` with a count that reaches the end and returns at least two messages. The page has a hole. The call returns in well under 3000 ms. Do not only check the page. A test that allows the reload interval does not count.
- Positions `0`, `1`, `2`, delete the message at position `1`. Read-all backwards from `1` returns the message at position `0`, not position `2`. From-position is `0`, next is `0`, is-end true. A second stream: delete the message at position `0`, read-all backwards from End with a count that includes the oldest remaining message. Is-end true. Next is `0`, not `-1`.
- Append three, delete version `1`, append at expected version `1` the id stored at version `2`. Success. Nothing is written. The version is still `2`. The deleted message stays gone.

### 4. Metadata, max age, max count

Same JSON key order. Nulls are JSON `null`. The hash input is `$$` ++ original, not a hash of it. Cache on, 1 minute, 10000 entries. Purge after append from the metadata read, including max count `0`. Purge after set-metadata from the argument. Null means do not purge. Max-count failures propagate. Max-age purge is queued and does not fail the read. Clock injection. The filter uses the cache. Max age `0` expires. Do not treat it as keep.

### 5. List streams

Not the SQL method. Insertion order, token is the raw index, patterns are literal, null holes stay and are skipped, `$` ids are included. Including `/` and `%`. This unblocks the list-streams group.

### 6. Subscriptions

Common worker. This app's push notifier, coalesced, not the poller. The four skipped C# tests stay skipped, with the same reasons.

### 7. Instance isolation

After the acceptance suite is green:

- a second instance does not see the first instance's streams
- disposing the first does not dispose the second
- a store built after dispose of another starts at head `-1`, with its own root message

There is no version to check, no grant to deny, and no schema to install twice. Do not add those tests.

## Out of scope

HAL and the HTTP client are separate plans, and they are done. Do not change this store from those plans. Postgres, MySQL, MSSQL, or SQLite changes. A schema. A driver. Docker. A file. Hashing stream ids. The polling notifier. A deletion-tracking flag. Filling position holes. Decrementing `CurrentVersion` on delete. Reading by list index. Waiting 3000 ms on a delete hole. Comparing delete expected version with the last remaining message. Throwing on an empty-stream delete. Starting a backwards read-all at the next newer position. Treating position `0` as the only end of a backwards page. Matching expected-version idempotency by list index. Rewriting the any-version or no-stream idempotency checks off the list. Filtering `$` out of list streams. Treating max age `0` as keep. Un-skipping the commented-out prefetch tests. Un-skipping the four subscription tests. Running the deletion-tracking group.

## Definition of done

The in-memory factory runs every test the C# in-memory project compiles. Failures name the C# test they came from. Skipped cases are skipped for the recorded reason: the commented-out prefetch tests, and the four subscription tests. `AcceptanceTests.DeletionTracking.cs` is not a skip reason. It is not in the suite. A read from a version past a hole returns the later message. A delete at `CurrentVersion` succeeds after the last message was removed. An empty-stream delete does not throw. A read-all over a delete hole does not wait 3000 ms. A backwards read-all from a deleted position returns the newest older message, and the next position is not `-1`. An expected-version retry after a hole matches the stored version and writes nothing. A second instance does not see the first instance's streams. Default `rebar3 ct` still runs the Postgres suite, and it still passes. The MySQL, MSSQL, and SQLite suites still pass.

## C# files to read before coding a phase

- `src/SqlStreamStore/InMemory/InMemoryStreamStore.cs`
- `src/SqlStreamStore/InMemory/InMemoryStream.cs`
- `src/SqlStreamStore/InMemory/InMemoryAllStream.cs`
- `src/SqlStreamStore/InMemory/InMemoryStreamMessage.cs`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMaxAgeCache.cs`
- `src/SqlStreamStore/Infrastructure/MetadataMessageIdGenerator.cs`
- `src/SqlStreamStore/Infrastructure/DeterministicGuidGenerator.cs`
- `src/SqlStreamStore/Streams/Deleted.cs`
- `src/SqlStreamStore/Streams/MetadataMessage.cs`
- `src/SqlStreamStore/Subscriptions/StreamSubscription.cs`
- `src/SqlStreamStore/Subscriptions/AllStreamSubscription.cs`
- `tests/SqlStreamStore.Tests/InMemory/InMemoryStreamStoreFixture.cs`
- `tests/SqlStreamStore.Tests/InMemory/InMemoryAcceptanceTests.cs`
- `tests/SqlStreamStore.Tests/SqlStreamStore.Tests.csproj`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.ListStreams.cs`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.DeletionTracking.cs`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.DeleteEvent.cs`
- `tests/SqlStreamStore.AcceptanceTests/AcceptanceTests.ReadAll.cs`

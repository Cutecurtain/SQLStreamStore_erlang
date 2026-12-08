# Follow-up plan

The ports are green. This plan is the gaps a comparison against [SQLStreamStore](https://github.com/SQLStreamStore) still found. The C# tree is at `/home/arons/Projects/SQLStreamStore`.

Postgres, MySQL, MSSQL, SQLite, in-memory, HAL, and the HTTP client stay the stores they are. Do not edit their SQL. Do not fork acceptance assertions. Do not undo a fill-in or a C# bug a finished plan already refused to copy. New tests live in the app that owns the bug. In-memory can lock the shared subscription fixes without Docker.

## Already right

Do not reopen these.

- SQL scripts match the C# scripts. `diff` of the copied files is empty. `DropAll.sql` and the MySQL `-1` comment stay wrong in the same way.
- In-memory implements the five C# bugs the in-memory plan refused to copy. `in_memory_fixes_SUITE` locks them. The store itself has no new gap.
- HAL matches the copy list and the fills, except `jsonMetadata: null` below. Schemas in `priv/schema/` are byte-identical.
- The HTTP client matches the copy list and the fills that change request shape, except the three holes below. Set-metadata expected version `< -3` is rejected before a socket. That is the fill-in, not a regression.
- Stream-id hashing, Binary16 and `UNIQUEIDENTIFIER` message ids, position conversion, empty-append rules, deletion tracking, and the metadata UUID v5 inputs match the store plans on the paths those plans specified.

## Do not "fix" these

- MSSQL metadata ids are `'$$' + hash(original)`. The scripts look up that string. `storage_id(<<"$$", Rest>>)` prefixes and hashes the rest. A public read of `<<"$$foo">>` finds the row. C# `StreamIdInfo` hashes the whole string and misses. Do not copy that miss.
- A subscribe-from-end when the head is `0` is a C# bug. The comment says the special case is the empty store. Empty is `-1`. Head `0` is a real message. Fix it. Do not keep it for parity.
- A fully expired page that jumps to the stream head is a C# bug. The compiled tests use a page large enough to hold the live messages. Fix it. Do not keep the jump.
- HAL and HTTP items in "Copy these, do not fix them" stay. A cleanup there fails the other port.

## Phases

Work in order. A later phase may start only after the previous phase's new tests pass. Default `rebar3 ct` stays on the Postgres factory. Store tests that need another database stay in that app's suite.

### 0. Subscriptions

Shared. Every polling store and the in-memory push notifier.

`sql_stream_store_notifier` notifies the current subscriber list, then stores the head. A `{subscribe, Pid}` that arrives during that poll is processed after the head is already stored. The next poll does not notify. `wait_for_append/1` has no latch. The append is delivered only when the head moves again. C# subscribes before the pull and `AsyncAutoResetEvent` latches a signal that arrives during the pull.

`wait/1` restarts the 1000 ms quiet interval on every subscribe and `DOWN`. A parked tail does not see a new head until one full interval after the last such message. C# does not reset that delay.

`init_all_end/1` sets next to `0` when the head is `0`, otherwise `head + 1`. One message is head `0` on every store in this repo. `subscribe_to_all` from end replays it. The acceptance test appends 20, so it stays green.

HTTP already kicks the worker on subscribe, in `fanout_loop/2`. Leave that kick. It is not a substitute for the other stores.

Fix:

- On `{subscribe, Pid}`, register the pid and send it `store_appended`. The message waits in the mailbox if the worker is still in its first pull. `flush_appended/0` already collapses extras. One extra pull of an end page is the latch. It is not a second delivery.
- Do the same in `sql_stream_store_in_memory_notifier`. A `deliver` that ran before subscribe was processed is the same miss. A kick on subscribe covers it. Do not start the poller.
- In `wait/1`, remember the deadline. A subscribe or `DOWN` handles and receives again with the remaining time. It does not start a new interval. `loop/1` stays immediate.
- `init_all_end/1`: head `>= 0` means next is `head + 1`. Head `-1` means next is `0`. Delete the `0` clause.

Tests, in-memory, no Docker:

- Append one message. `subscribe_to_all` from end. The callback does not see it. An empty store still starts at `0` and delivers the next append.
- Start the common notifier against an in-memory store. Append, so the head moves while nobody is subscribed. Then subscribe. The worker receives `store_appended` without a second append.
- The in-memory notifier does the same: signal, let `deliver` run, then subscribe, and the new pid is kicked.
- A subscribe during the quiet wait does not push the next poll out by another full interval. Use a short interval. Assert the poll ran inside the original window.

### 1. Expired pages

Postgres, MySQL, and MSSQL. SQLite and in-memory compute next before the filter and do not recompute it. Do not change them.

Postgres and MySQL `all_positions(forward, From, [], _)` return `{From, From}`. `is_end` comes from the unfiltered count+1 row, so it is still false. A subscription or `read_next` that starts in a run of expired messages reads the same position forever. C# indexes the filtered list and throws. The throw is still wrong. Do not copy it.

MSSQL has no empty clause. `lists:last([])` crashes. The comment says that is the C# index. Replace the crash. Do not leave it.

`next_version(forward, [], LastVersion)` is `LastVersion + 1` in all three. `LastVersion` is the stream head, not the last version in this page. A small page of only expired messages skips every later live message. `read_next` and a stream subscription never deliver them. The acceptance max-age tests put both generations in one page.

Fix, same rule in all three:

- Filter after the count+1 split, as now. `is_end` stays the unfiltered answer.
- Forwards, filtered page empty, not the end: next position is the last fetched position + 1. Next stream version is the last fetched version + 1. Not `from`. Not the stream head.
- Backwards, filtered page empty: keep the current empty-page next. Do not invent a new backwards rule.
- A filtered page that kept at least one message is unchanged: forwards next is the last kept position or version + 1.

Do not edit SQL. Do not wait 3000 ms to paper over an empty filtered page. The gap reload is a different hole.

Tests, in each store's operations suite, not in the shared acceptance module:

- Append more than one page of messages, set max age so the first page is entirely expired and a later page is not. Read forwards with that page size. `read_next` returns the live message. It does not return the expired ones. It does not return the start position again.
- The same shape on read-all. A subscription from `0` delivers the live message and then goes quiet. It does not spin. Bound the test: if the same position is read twice with `is_end = false` and no messages, fail.

### 2. JSON strings

Five copies of `json_string/1` escape only `\` and `"`. SimpleJson also escapes `\b`, `\f`, `\n`, `\r`, `\t`, and nothing else. The escape table is those seven characters. A character below 32 that is not in that set is left as-is. Do not add `\u00XX`. A wider escape changes metadata message ids.

`MetaJson` with a newline is normal. Postgres sends the text as jsonb and rejects it. The other stores store invalid JSON and hash a different message id than C#.

One function in `sql_stream_store_common`. The five stores call it. Do not leave five copies. Key order stays `StreamId`, `MaxAge`, `MaxCount`, `MetaJson`, with JSON `null`. The hash input is that text, then the little-endian expected version, then the metadata stream id. Only the string escaping changes.

Test the helper with quote, backslash, newline, tab, and a character that must not be escaped. Set metadata with a newline in `MetaJson` on Postgres and assert the call succeeds. The message id is the id of the escaped text, not of the raw newline.

### 3. Postgres

Two plan items that were not implemented, and one head-read miss.

- Append is the only operation that retries `40P01`. C# retries while `retryCount < 2`, one retry. `equery/3` maps the code to `{error, deadlock}` and returns. On that error from `append_to_stream`, open a new connection and try once more. A second deadlock is `{error, deadlock}`. Delete, read, and set-metadata do not retry.
- `ScavengeAsynchronously` applies to append only. `SetStreamMetadataInternal` always awaits scavenge. `do_set_stream_metadata/6` calls `maybe_scavenge/2`, which spawns when the flag is true. The fixture sets the flag false, so the suite passes. After a successful set, call `scavenge/2` inline. Append still follows the flag.
- `read_stream_head/3` calls `info/1`, which rejects a leading `$`. Reads use `storage/1`. C# head reads only reject null. Resolve head position and head version with `storage/1`. Append and delete keep `info/1`.

No new Docker image. A unit-level assertion is enough for the retry branch if a real `40P01` cannot be forced: the append path calls the retry function, and a second deadlock is returned. The metadata scavenge test sets the flag true, sets `max_count` to `1` on a two-message stream, and reads before the process returns. The expired message is already gone.

### 4. MSSQL

The suite is green because Common Test loads `test/` beams and appends small batches. A production call does not.

- `timeout/0`, `with_connection/2`, `sql_stream_store_mssql_schema:query/2`, and `param/3` call `sql_stream_store_mssql_container`. That module is only in `test/`. Outside Common Test the first call raises `undef`. Put the 30 second timeout and `odbc:disconnect` in the application. Docker helpers stay in the test module. A compiled release must not reference the test module.
- `declare_messages/3` builds one `INSERT ... VALUES (?, ?, ?, ?, ?), ...` and binds every placeholder. Five parameters per message, plus the script parameters, pass SQL Server's 2100-parameter limit at about 420 messages. C# sends one table-valued parameter. `Given_large_message_stream_can_be_read_back_in_pages` appends 7500. Insert the table-variable rows in chunks under both 2100 parameters and 1000 rows, in the same batch as the unchanged script. Do not edit the script. Do not split the append across transactions.
- `microseconds_to_datetime/1` divides by `1000000` and binds a whole second. SQL `DATETIME` rounds to about 3.33 ms. Bind millisecond precision. Do not truncate the clock before the expiry compare. A message must not expire a second early because the stored timestamp lost the fraction.
- `read_stream_head/3` calls `info/1` and rejects `$deleted`. Use `storage/1`, as stream reads already do.

Test a 500-message append if a server is available. That is past the limit. Do not require 7500 in the default run. The timeout move is proven by a grep: `src/` does not mention `sql_stream_store_mssql_container`.

### 5. HAL

`json_metadata/2` maps JSON `null` to `<<>>` and returns 200. The fill-in says a non-object `jsonMetadata` is 400, detail `'jsonMetadata' at index {n} was improperly formatted.` Null is not an object. Arrays, strings, and numbers are already 400. A missing key stays `<<>>`.

Do not treat null `jsonData` as this case. That one is already 400, detail `was not set.`

One test in `stream_append_SUITE`. Body with `jsonMetadata: null`. Status 400. The store has no new message.

### 6. HTTP client

Three holes. None of them is a copy-list item that was "fixed".

- `wire_headers/2` sends `Host: 127.0.0.1` and no port. `exchange/4` connects to the URI host. The plan says the Host is the new request's host. Send that host. Include the port when it is not the default for the scheme. A name-based host must not be rewritten to loopback.
- A success with `Content-Length` absent is `{error, missing_content_length}`, except 308 and HEAD. The fill-in says a 204 or other success with an empty body is an empty resource when the length is `0` or absent. `Content-Length: 0` already works. An absent length on 204, and on a 2xx with an empty body, is an empty resource. Delete message and delete stream then return `ok`. A missing length with a non-empty body is still an error. Do not add a chunk decoder.
- `get_self_payload/2` turns a non-404 error into `{ok, undefined}` when the body has no `payload`. A 400 or 500 HAL error object takes that arm. The `status_error` arm is unreachable. 404 stays `{ok, undefined}`. Every other status `>= 400` is `{error, {http_status, Status}}` or `{http_status, Status, Type}` when the body has a string `type`. Prefetch true is not this path.

Tests in the HTTP quirks suite, against the HAL fixture where the server can be told to omit a header, and against a one-shot TCP peer for Host and a 500 body. Do not change HAL to hide the Host bug.

### 7. Argument guards and empty metadata

Small, shared, and not what the acceptance suite calls.

`ReadonlyStreamStoreBase` rejects a forwards start below `0` and a count below `1` before SQL. MySQL and SQLite pass forwards read-all `-1` through. The predicate is `position >= -1`, so the page is the whole store, and `read_next` repeats it. Postgres and MSSQL pass the same start into SQL. Stream forwards from `-1` is mapped to the end sentinel and usually returns an empty page, not an error.

Reject, in each store, before the call:

- Forwards stream or all-stream start `< 0` is `{error, badarg}`.
- Backwards start `< -1` is `{error, badarg}`. `-1` stays the end sentinel.
- `max_count < 1` is `{error, badarg}`.

Do not add these checks to the behaviour wrapper. The stores own the reads. HTTP already rejects some of these before a socket. Do not double-reject a value the client is required to send.

`NewStreamMessage` stores a null metadata argument as `""`. MySQL `nullable/1` binds `undefined`, `null`, and `<<>>` as SQL `NULL`. A caller who omits metadata reads `undefined` and cannot decode it. Check the user-append bind in Postgres, MSSQL, and SQLite in the same pass. Bind `<<>>` for an omitted user metadata value. Do not change a procedure that already writes NULL for deletion or set-metadata. Those columns are not the user payload.

## Not this plan

- Not-found `read_next`. Postgres returns another not-found page. MySQL never calls the store. SQLite replays the original start. In-memory throws. HTTP returns `not_supported` when no delegate was stored. The suite only asserts status. Leave it until a caller needs one rule.
- Stream ids that contain a space. C# `StreamId` rejects them. Several stores hash them. Tabs are allowed on both sides. Not a happy path.
- SQLite hashes a GUID that is not dashed 8-4-4-4-12. `Guid.TryParse` also accepts `N`, braces, and parentheses. Acceptance ids are dashed.
- The four skipped subscription tests. Same reasons as C#. Do not implement them.
- Dev server. Still out of scope.
- Gap-reload `timer:sleep` inside the store process. Results match. Other calls queue. Not a result bug.

## Definition of done

- Phase 0 tests pass on in-memory, and a Postgres subscription still delivers a later append.
- Phase 1 tests pass on Postgres, MySQL, and MSSQL. SQLite and in-memory suites are unchanged and still green.
- `src/` under the MSSQL app does not call the test container module.
- HAL append of `jsonMetadata: null` is 400. A missing key is still stored as empty.
- An HTTP client whose base address is not loopback sends that host. A 204 with no `Content-Length` is `ok` for delete. A prefetch-false 500 is not `{ok, undefined}`.
- Default `rebar3 ct` is still the Postgres factory. No acceptance assertion is weakened to hide a fix.

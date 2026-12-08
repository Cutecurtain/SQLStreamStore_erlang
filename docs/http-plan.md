# HTTP client port plan

Erlang port of `HttpClientSqlStreamStore` in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres, MySQL, MSSQL, SQLite, in-memory, and HAL are done.

HTTP client acceptance is green. The follow-up gaps are `docs/follow-up-plan.md`. The dev server stays out of scope. Do not change HAL, the stores, their SQL, the behaviour, the acceptance assertions, or the default `rebar3 ct` factory.

The client to port is `src/SqlStreamStore.Http`. It is not `SqlStreamStore.HAL`. That project is the server, and it is already ported. It is not `SqlStreamStore.HAL.DevServer`. That project hosts a browser. Both stay out of scope. `SqlStreamStore.Http.Common` is compiled into the client. Port the three types it uses: link formatting, stream-id encoding, and the header and relation names. Do not port the unused formatters.

## Goal

One-to-one behavioral parity with the tests `SqlStreamStore.Http.Tests` compiles, run against a new in-memory store, a new HAL listener, and a new client per test.

The contract is `tests/SqlStreamStore.AcceptanceTests`, minus the two files `SqlStreamStore.Http.Tests.csproj` excludes:

- `AcceptanceTests.StreamLimits.cs`
- `AcceptanceTests.DeletionTracking.cs`

Reuse `apps/sql_stream_store_acceptance`. Do not fork assertions. Keep the same test names, inputs, and assertions for every file that project compiles, except the percent-id rows named below. Those rows are compiled. They cannot pass against this HAL server. They are not skipped inside the acceptance module. This app does not wrap them. The quirk group locks the failure.

Stream limits are excluded because every row passes `metadataJson: "meta"`. The client parses that as a JSON object before the request. `"meta"` is not an object. The row never reaches the store. Do not loosen the parse to make the rows pass. Do not run the group.

Deletion tracking is excluded because the fixture getter and setter throw `NotSupportedException`. The client has no flag. The in-memory store behind HAL always writes `$deleted`. Do not implement the flag. Do not run the group. Same reason as the in-memory plan.

Commented-out prefetch tests stay skipped, with the same reason. The four skipped subscription tests stay skipped, with the same reasons. Neither is the definition of done.

## Current state

Snapshot from before the port. The client app is `apps/sql_stream_store_http`. The suite is green. The root factory is still Postgres.

Already done:

- `sql_stream_store` behaviour, records, sentinels, subscription worker, polling notifier.
- In-memory store. The fixture uses it. The C# fixture uses `InMemoryStreamStore`.
- HAL listener. `sql_stream_store_hal:start_link/2` binds. `port/1` is the bound port. `stop/1` does not dispose the store. Canonical URLs default on. Links are relative. Cowboy does not percent-decode the path. HAL decodes a stream id twice.
- Acceptance suites. A Common Test hook injects `store_factory`. This app must not use that hook.
- OTP `json`. The machine is OTP 29. Do not add jsx, jiffy, or thoas.
- A HAL test client in `apps/sql_stream_store_hal/ct/`. It does not follow redirects, and it does not use `httpc`. Do not call it. It is not a library. Copy the socket approach if the spike says `httpc` is wrong.

Not done, when this plan was written:

- No HTTP client app.
- Root `rebar.config` injects the Postgres factory and releases only `sql_stream_store_common` and `sql_stream_store_postgres`. A suite under `test/` picked up by default `rebar3 ct` would talk to Postgres. Isolate the suite before writing the client.

The "Current state" sections in the store plans are snapshots. Their opening status lines already point here. Do not edit the bodies of those plans, and do not edit `docs/hal-plan.md`, while implementing this one.

## What "one-to-one" means

- Each live C# test this project compiles is already one Common Test function. This app supplies a factory and wrappers. It does not copy assertions.
- JSON is compared structurally. Do not require identical whitespace. Do not require Newtonsoft's indented `JObject.ToString()`. HAL stores compact OTP JSON. The client may return compact OTP JSON. A structural compare passes. A byte compare against the caller's spaced payload would fail, and the acceptance module does not do that.
- Read-stream theories ignore `Position`. Do not invent stricter checks.
- Errors the acceptance module matches are `{error, wrong_expected_version}` and `{error, disposed}`. A 409 is the first. Anything else `>= 400` must not be the first. Do not put the HAL detail string in the error tuple. The suite matches the atom.
- Message ids on the wire are the dashed form the caller sent. HAL lowercases them on the way out. Acceptance ids are already lowercase. Do not lowercase in the client. Do not parse a guid and reformat it.

## Architecture

The client is a store. It implements the behaviour by HTTP. It does not embed a store. It does not open SQL.

```
apps/sql_stream_store_common/       unchanged
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        unchanged
apps/sql_stream_store_mssql/        unchanged
apps/sql_stream_store_sqlite/       unchanged
apps/sql_stream_store_in_memory/    unchanged, used by the fixture
apps/sql_stream_store_hal/          unchanged, used by the fixture
apps/sql_stream_store_acceptance/   unchanged, not forked
apps/sql_stream_store_http/         the client
```

No hex dependency. Do not add cowboy, gun, hackney, elli, or a JSON library. Cowboy already lives in the HAL app. The client does not depend on it. The test profile depends on `sql_stream_store_hal` and `sql_stream_store_in_memory` by path. The production app depends only on `sql_stream_store_common`.

`httpc` is in the OTP install. Do not use it until the phase-0 spike says a 308 comes back as 308 and `Location` is the relative bytes the server set. The HAL spike already rejected `httpc` for that. Expect the same answer. A small client is part of this app. `gen_tcp`, `Content-Length`, no chunked body. HAL replies with `Content-Length`. If a response is chunked, stop. That is a server bug. Do not add a chunk decoder to hide it.

The handler that talks HTTP is not a `gen_server` call. The process that owns the disposed flag answers a short checkout and returns. The caller opens the socket after that call returns. A `gen_server:call` that performs the HTTP, from inside a subscription callback that calls the store again, deadlocks. Do not do that. Concurrent append, read, and poll are the point. C# creates a new `HttpClient` per request. One socket per request is the substitute. Do not pool unless the pool cannot deadlock a callback. A pool is not required for the tests.

The application supervisor does not connect. C# does not open a socket by being referenced. `start_link(Options)` returns a handle. Tests call it. Root `relx` does not gain this app. `rebar3 shell` must not connect.

### Public API

Not a behaviour change. Tests keep calling `sql_stream_store:*` on `{store, sql_stream_store_http_store, Pid}`.

- `start_link(Options)` returns `{ok, Pid}`.
- `dispose(Pid)` sets the flag, drops every subscription this client started, stops the notifier, and returns `ok`. It does not close the listener. It does not dispose the remote store. A second dispose is `ok`. C# sets a flag and fires `OnDispose`. Stream subscriptions subscribe to that event and dispose themselves. The Erlang worker does not. A worker parked in `wait_for_append` never sees `{error, disposed}` until something sends `stop`. `When_dispose_store_then_should_dispose_stream_subscriptions` waits 5 seconds for that drop. Track the subscriptions, the same way the Postgres store does, and call `sql_stream_store_subscription:dispose/1` on each. That sends `stop`. Do not change the worker. Do not add an event to the behaviour.
- A call after dispose returns `{error, disposed}` and does not open a socket.

Options:

| Key | Required | C# |
|---|---|---|
| `base_address` | yes. Binary. Must end with `/` | `BaseAddress`. A missing slash is an argument error before any request |
| `get_utc_now` | no. Stored. Unused | `GetUtcNow`. The server stamps messages. The client does not |
| `log_name` | no. Unused | `LogName` |

There is no `create_http_client` hook. The C# fixture injects `RedirectingHandler` because `HttpClient` is the transport. Here the transport is this app. Redirect following is not optional. Do not add a hook so a test can turn it off. Canonical URLs are on. `HEAD stream` and `GET streams/{id}` without a query are 308. A client that does not follow them fails `read_head_position` and metadata.

There is no subscription-notifier option. The default is `sql_stream_store_notifier`, interval 1000, created on the first subscribe. C# defaults to `PollingStreamStoreNotifier` with the same interval. A null factory that throws on first subscribe is not the default. Do not copy that throw. The fixture does not pass a factory.

There is no schema API. Do not add `create_schema_if_not_exists`, `drop_all`, `check_schema`, or a script. The C# client has none.

### Sentinels

Same numbers as `sql_stream_store.hrl`. The client checks before the request. A failed check does not open a socket.

| Call | Check | On failure |
|---|---|---|
| append | expected version `>= -3`, messages not `undefined` | `{error, badarg}` |
| delete stream | expected version `>= -2` | `{error, badarg}` |
| set-metadata | expected version `>= -3` | `{error, badarg}` |
| read stream forwards | from `>= 0`, max `>= 1` | `{error, badarg}` |
| read stream backwards | from `>= -1`, max `>= 1` | `{error, badarg}` |
| read all forwards | from `>= 0`, max `>= 1` | `{error, badarg}` |
| read all backwards | from `>= -1`, max `>= 1` | `{error, badarg}` |
| list streams | max `> 0` | `{error, badarg}` |
| append, delete, read stream, stream head, set-metadata, subscribe | id not empty, not whitespace, and contains no space | `{error, badarg}` |
| get metadata | id not empty and not whitespace. A space inside the id is allowed | `{error, badarg}` |

Delete stream rejects `-3`. Append allows `-3`. That split is the C# `Ensure.That` calls. HAL would accept `-3` on delete. Do not send it. HAL rejects append `< -3` with 400. The client rejects it first. Both are  no store write. The acceptance module does not send these. The quirk group does.

Set-metadata expected version `< -3` is the fill-in below, not a send. C# sends it and HAL returns 400. The compiled suite does not send it.

### Subscriptions

Reuse `sql_stream_store_subscription` and `sql_stream_store_notifier`. Do not write a second worker. Do not start `sql_stream_store_in_memory_notifier`. The in-memory store behind HAL pushes to its own subscribers. This client is not one of them. A push that skipped the wire would pass the tests and would not be the port.

The notifier polls `read_head_position`. That is `HEAD stream`, then a followed 308. Interval is 1000 ms. First poll is immediate. The common notifier already does that. Pass this client's store handle, not the in-memory handle. `dispose/1` calls `sql_stream_store_notifier:stop/1`. A poller left running after dispose keeps opening sockets. Postgres stops its notifier. Do that. Do not also subscribe to the in-memory push notifier to make the tests faster. That skips the wire.

Page size stays 10. Prefetch is the flag the caller passed. `set_max_count_per_read` is the worker's. Do not cap it in the client.

`MaxSubscriptionCount` on the fixture is 500. The client does not enforce it. The test creates 500 subscriptions. They must all start. Do not lower the fixture to 100. That number is the Postgres connection limit. This client has no connection limit.

## Do not copy these habits

- Do not put SQL, a driver, or a schema migration in this app.
- Do not hash a stream id. Do not lowercase a stream id. Case is part of the id. Encoding is not lowercasing.
- Do not decode a stream id only once. `/` in an id would break. Do not decode it three times to save a `%` id. That is a different client.
- Do not follow 307. The test handler does not. Version `-1` is a 307 the client never requests. A follower that follows it is not the port.
- Do not send `If-None-Match`. A 304 is a client bug if it appears. The client has no conditional cache.
- Do not GET `/` and fill a URI template. Append, delete, read, and list build URLs. They do not walk from the index.
- Do not follow `next` on a list page. The body `continuationToken` is the cursor. HAL's `next` link is not what this client reads.
- Do not follow `previous` on a forwards page, or `next` on a backwards page. Direction picks the rel.
- Do not reverse a backwards page. HAL already embedded it position descending. The client reverses a forwards page and does not reverse a backwards page. Store order on a forwards page fails the read theories.
- Do not pretty-print JSON to imitate Newtonsoft indent. Compact. The acceptance compare is structural.
- Do not stamp `createdUtc`. The server does. Parse the ISO-8601 `Z` form back to microseconds. A crash on that string fails every read.
- Do not dispose the listener or the remote store from `dispose/1`.
- Do not register this app on the root CT hook. Do not put it in the root release.
- Do not turn canonical URLs off on the fixture listener. The client must survive 308.
- Do not add a HAL route or header for the real all-stream head. `SSS-HeadPosition` is the page max. The HAL plan locked that. After a delete of the newest message a SQL store's head and that page max differ. The fixture is in-memory, which removes the node, so the compiled tests still match. Copy the header. Do not call the in-memory store to "correct" it.
- Do not GET `streams/{id}/metadata` to skip the stream GET. The two-hop is the client. A 500 on the stream GET must not continue. The prefix does not require the 308. A URL built against the base address keeps the prefix either way. Keep the hop anyway.
- Do not GET metadata after a successful set to fill `current_version`. The POST body does not have it. A follow-up GET races another writer and can return a version this call did not write. `undefined` is the honest value. Acceptance matches `{ok, _}`.
- Do not lowercase a message id before sending it. HAL lowercases on the way out. Hiding that in the client changes what the store stored.
- Do not subscribe to the in-memory push notifier. The poller is the port.

## Copy these, do not fix them

These are the contract. A cleanup fails a ported test or talks to a different server than HAL.

- 409 from append, delete stream, or set-metadata is `{error, wrong_expected_version}`. The detail sentence is ignored. Any other status `>= 400` is `{error, {http_status, Status}}`. A 400 is not wrong expected version. A 500 is not wrong expected version. C# throws `HttpRequestException` for those. The atom must be distinct.
- 404 on a stream read is a page, not an error. Status `stream_not_found`. From-version is the requested version. Next, last version, and last position are `-1`. `is_end` is true. Messages are empty. Direction is the call's direction. Do not throw.
- 404 on get-metadata is a result, not an error. Missing metadata is version `-1`, nulls omitted. Do not throw on the stream 404 that precedes it either. Any other status `>= 400` on those GETs throws, except the metadata GET's own 404.
- Delete of a missing message is `ok`. HAL returns 204. Do not map 204 to not found.
- Append expected version `< -3` does not call the server. Delete stream expected version `< -2`, including `-3`, does not call the server. Set-metadata `< -3` does call the server.
- Embedded messages are position descending. Reverse on forwards. Do not reverse on backwards.
- Read-link query strings stay byte-identical to `LinkFormatter`: `d`, `p`, `m`, then `&e=1` only when prefetch is true. No encoding of those values. They are `f`, `b`, and integers. Prefetch false omits `e`. That URL is already canonical. It must not 308.
- List URL shape stays `LinkFormatter`: `streams?p={value}&t={s|e|empty}&m={max}`, and `&c={token}` only when the token is not `undefined`. Anything has an empty value and an empty `t`. Do not add `c=` when the token is absent. An empty token is not absent. The acceptance module does not send an empty token. Unreserved characters in `p` and `c` stay as written, so the acceptance URLs do not change. See the fill-in for characters that are not unreserved.
- Stream-id encoding, before the id is placed in a path: replace `/` with the three characters `%2f`, then percent-encode every byte that is not `A-Z a-z 0-9 - _ . ~`. `%` becomes `%25`, so a slash becomes `%252f`. Space becomes `%20`. `$` becomes `%24`. This is `EncodedStreamId`. HAL's `encode_stream_id/1` is the same function. Copy it. Do not call the HAL module from the client. A runtime dependency on the server app is the wrong direction.
- `HEAD stream` with no query is not a successful head read until the 308 is followed. The followed URL is `stream?d=b&p=-1&m=20`. `SSS-HeadPosition` is on that response. Unquoted. One value. Missing, empty, or junk is an error, not `-1`. The value is the page max, not `read_head_position`. Do not call the in-memory store to fill it. Building the canonical URL yourself skips a hop and still returns the page max. Do not do that. The no-query HEAD is the method.
- Get-metadata and set-metadata GET `streams/{id}` with no query first. That 308s. Follow it. Then follow `streamStore:metadata`. A stream GET that is not 404 and not success does not continue to metadata.
- Stream ids on append, delete, read, stream head, set-metadata, and subscribe are `StreamId`. Empty, whitespace-only, and an id that contains a space are `{error, badarg}` before a socket. The check is the space character only, not tabs. Get-metadata is the string overload: empty and whitespace-only are rejected, a space inside the id is not. C# splits them that way. Do not unify them.
- Append of expected version `-3` is 201 with a relative `Location`. The client ignores the status distinction and ignores `Location`. 200 and 201 are both success. Read `currentVersion` and `currentPosition` from the body.
- Set-metadata POST is 200. The body does not carry `metadataStreamVersion`. Do not GET again to invent `current_version`. Return `{ok, #set_stream_metadata_result{}}`. The version field is `undefined`. Acceptance matches `{ok, _}`. A later reader that wants the version calls get-metadata.
- Forwards `read_next` on a page with no `next` link returns an empty success page. It does not error. The read-stream test appends 3, reads max 4, and calls `read_next`. The length is 0. That empty page is the contract. The all-stream and backwards functions in C# do not check for the link and throw. That throw is not the contract. See the fill-in.
- List ids are the `title` of each embedded `streamStore:feed` resource's `streamStore:feed` link. Document order. Do not sort. Do not read the href and decode it. The title is the raw id. A one-link rel is an object. Two or more is an array. Accept both. Ignore `curies`. Do not expand a curie. Relations the client follows are the full `streamStore:` name.

## Fill these in

No ported test asserts the C# gap. Do not copy it.

- `base_address` that does not end with `/` is `{error, badarg}` before a socket. C# throws `ArgumentException`. The fixture always sends the slash. The quirk group omits it.
- Append expected version `-4` and delete-stream expected version `-3` are `{error, badarg}` and do not write. Assert the in-memory stream is unchanged. Do not rely on HAL's 400 for the append case. The client must not send it.
- Set-metadata of `<<"meta">>` is `{error, badarg}` before the POST. It is not a JSON object. Stream limits are excluded for this. The quirk group locks it. Do not send the text and let HAL 400. Do not accept a bare word to make those rows pass. HAL stores an object. The exclusion stands.
- Set-metadata expected version `< -3` is `{error, badarg}` and does not open a socket. C# sends it. HAL returns 400. Append already rejects `< -3` before the request. Use the same check. The acceptance module does not send it. A caller that matched `{error, {http_status, 400}}` for this header will not. Nothing in the compiled suite does.
- List `p` and `c` are percent-encoded with the same unreserved set as a stream id. `A-Z a-z 0-9 - _ . ~` stay as written. `/` becomes `%2F` or `%2f`. The case of the hex does not matter to HAL's decoder. `%` becomes `%25`. Space becomes `%20`. `streams?p=&t=&m=100` and `p=a` stay the strings the acceptance module builds. C# concatenates raw. A pattern of `a/b` or a token of `100%` then breaks the query. HAL percent-decodes the query. Encoding is the round-trip. Do not encode `d`, `p`, or `m` on a read URL. Those values are `f`, `b`, and integers.
- `read_next` on an end page is an empty success page in every direction, not only forwards stream. C# all-stream and backwards `ReadNext` follow the link and throw when `isEnd` omitted it. The acceptance pagers stop when `is_end` is true, before calling `read_next`. They do not lock the throw. Return the empty page. From, last, and next are copied from the page that was already the end, the same way the forwards stream branch fills them. A missing link when `is_end` is false is still `{error, failed_to_resolve_relationship}`. That is a server bug. Do not invent a page for it.
- A followed stream `next` that is 404 uses the page's `next_stream_version` as the not-found from-version. C# passes `LastStreamVersion` and the 404 page lies. The success path ignores that argument. The acceptance module does not follow into a 404. Use the next version.
- Prefetch true and a missing `payload` returns `{ok, undefined}` from `get_json_data`. It does not throw. C# calls `Payload.ToString()` and throws on null. HAL omits an empty payload. Do not fall through to a self GET when the caller asked for prefetch.
- A 204 or other success with an empty body is an empty resource when `Content-Length` is `0` or absent. C# parses the body when the length is null. HAL sets the length. A missing length must not become a JSON error. A non-empty body is still parsed.
- An id that contains a space is rejected, so it is not an encoding case. An id of `stream/id` is the encoding proof. Do not add a second encoding for space.
- A non-object `jsonData` is still sent as raw text, the way the converter writes raw JSON. HAL then 400s. That is a server reject, not a client pre-check. Do not add a client reject the converter does not have. The acceptance payloads are objects.
- `jsonMetadata` that is `undefined` or `<<>>` is omitted from the append object. C# omits null. An omitted field and an empty binary are the same stored value. Do not write `""` as raw JSON. That is invalid and HAL 400s.
- Prefetch false loads the payload by GET of the message `self` link, resolved against the page URI. The commented-out tests stay skipped. Subscriptions pass the flag. Implement both paths. The quirk group reads one page with prefetch false and checks the payload. Do not leave `get_json_data` as a fun that errors.
- `createdUtc` parses to microseconds. `Z` suffix. Optional fraction, up to six digits. No `+00:00`. A missing fraction is zero microseconds. The acceptance read theories do not compare the timestamp. A parse crash still fails them. Do not store the ISO string in the integer field.
- `metadataJson` on a get is the compact encoding of the object, or `undefined` when the key is absent. Do not return indented text. Do not return a map. The field is a binary.
- Message `payload` and `metadata`, when present, are objects. Re-encode compact into `json_data` and `json_metadata`. An omitted key is `undefined`. A non-object is `{error, {http_status, 400}}` if the server said 400, or a decode error if the body was 200 with a string. HAL returns 400 for a non-object. Do not return 200 with a string.
- Percent-id rows. Named below. Do not wrap them. Do not triple-encode the id to make them pass. The quirk group asserts the 500.

## Percent ids

Cowboy does not percent-decode the path. HAL decodes the segment twice. That is how `%252f` becomes `/`. It is also how a `%` not followed by two hex digits becomes 500.

The client encodes like `EncodedStreamId`.

| Id | Wire segment | After two decodes |
|---|---|---|
| `stream/id` | `stream%252fid` | `stream/id` |
| `stream/1` | `stream%252f1` | `stream/1` |
| `stream%id` | `stream%25id` | 500, `UriFormatException`. `%id` is not two hex digits |
| `stream%1` | `stream%251` | 500, `UriFormatException`. `%1` is not two hex digits |
| `stream%1-0` | `stream%251-0` | 500, same reason. List prefixes append this id |

Slash rows are in the suite and must pass. Percent rows are compiled in C# and cannot pass against this server without changing HAL or the encoding. Both are forbidden. Kestrel unescapes once, except `%2f`, and the C# HAL unescapes again, so the same ids 500 there too. This is not an Erlang-only gap. Do not "fix" it.

The HTTP suite does not wrap these functions. Do not edit the acceptance module to skip them. Do not mark them `{skip, _}` in a wrapper that still calls them.

- `When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_percent_id`
- `When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_percent_id`
- `When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_percent_id`
- `When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_percent_id`
- `When_delete_stream_with_url_encodable_characters_then_should_not_throw__percent`
- `When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__percent`
- `Can_list_streams__percent`
- `Can_list_streams_starting_with__percent`
- `Can_list_streams_ending_with__percent`
- `When_read_stream_forwards_with_url_encodable_stream__percent`
- `When_read_stream_backwards_with_url_encodable_stream__percent`
- `When_read_all_forwards_with_url_encodable_stream__percent`
- `When_read_all_backwards_with_url_encodable_stream__percent`
- `Can_set_and_get_stream_metadata_after_stream_is_created__percent`

The matching `__slash` and `__stream_slash_id` rows stay. They are the encoding proof.

## Wire

### Redirects

Follow 301, 302, 303, and 308. Do not follow 307. Maximum 50 hops. One more is an error. Do not loop.

Relative `Location` resolves against the previous request URI. The prefix is part of that URI. A `Location` of `stream?d=b&p=-1&m=20` from `http://127.0.0.1:{port}/{guid}/stream` resolves to `http://127.0.0.1:{port}/{guid}/stream?d=b&p=-1&m=20`. A `Location` of `../streams/id?d=b&p=-1&m=20` from `.../{guid}/streams/id` resolves under the same prefix. Do not resolve against `/`. Do not absolutize a `Location` the server sent and then send the absolute form back as if the server had written it. The follower needs the absolute URI. The caller of a no-follow spike still sees the relative bytes.

301, 302, and 303 become GET and drop the body. 308 keeps the method and the body. Copy request headers. `Accept` and `SSS-ExpectedVersion` survive. Do not copy hop-by-hop headers onto the next request if that breaks the socket. `Host` is the new request's host. `Content-Length` is recomputed.

The HAL test client's `follow/5` is the same status set. Do not call it. The algorithm lives in this app, and it follows by default. The no-follow path exists for the phase-0 spike only.

### Headers

| Name | Value |
|---|---|
| `Accept` | `application/hal+json`, on every request |
| `Content-Type` | `application/json` on POST. No charset |
| `SSS-ExpectedVersion` | decimal, no spaces, on append, delete stream, and set-metadata |

Do not send `Authorization`. The fixture has no auth. Do not send `If-None-Match`.

### URLs

Base address ends with `/`. Paths below are relative to it. No leading slash.

| Call | Method | Path |
|---|---|---|
| read head | `HEAD` | `stream` |
| read all | `GET` | `stream?d=f\|b&p={from}&m={max}` plus `&e=1` iff prefetch |
| read stream | `GET` | `streams/{encoded}?d=f\|b&p={from}&m={max}` plus `&e=1` iff prefetch |
| append | `POST` | `streams/{encoded}` |
| delete stream | `DELETE` | `streams/{encoded}` |
| delete message | `DELETE` | `streams/{encoded}/{messageId}` |
| list, no token | `GET` | `streams?p={value}&t={s\|e\|}&m={max}` |
| list, token | `GET` | the no-token URL plus `&c={token}` |
| metadata, first hop | `GET` | `streams/{encoded}` |
| metadata, second hop | `GET` | the `streamStore:metadata` href, resolved |
| set-metadata | `POST` | the metadata resource's `self` href, resolved |

`messageId` is appended raw. Dashes are unreserved. Do not percent-encode a dashed guid.

### Bodies

Append body is a JSON array. One object per message. Key order is not significant. Include:

- `jsonMetadata`, only when the binary is not `undefined` and not `<<>>`. The value is raw JSON, not a string.
- `messageId`, a JSON string, the bytes the caller sent.
- `type`, a JSON string.
- `jsonData`, raw JSON, not a string.

`[]` is a valid body. Send it. Do not reject an empty batch. HAL passes it to the store.

Set-metadata body is one JSON object. `maxAge` and `maxCount` are always present. `undefined` is JSON `null`. `metadataJson` is present only when the binary is not `undefined` and not `<<>>`. It is a parsed object, not a string. A parse failure is `{error, badarg}` and no POST.

Responses:

- Append: `currentVersion` integer, `currentPosition` integer. Missing key is an error, not zero.
- Stream page: `fromStreamVersion`, `nextStreamVersion`, `lastStreamVersion`, `lastStreamPosition`, `isEnd`. Not `status`. Not `streamId`. The client already has the id.
- All-stream page: `fromPosition`, `nextPosition`, `isEnd`.
- List: `continuationToken`, omitted when there is no next page. Absence is `undefined`. A present empty string is `<<>>`.
- Metadata: `streamId`, `metadataStreamVersion`, and `maxAge`, `maxCount`, `metadataJson` when present. Absence of those three is `undefined`, not a crash.
- Message: `messageId`, `createdUtc`, `position`, `streamId`, `streamVersion`, `type`, `payload` when embedded, `metadata` when present. Omitted payload with prefetch true means the fun returns `undefined`. Omitted payload with prefetch false means follow `self`.

`_links` and `_embedded` are objects. A rel whose value is an object is one link or one resource. A rel whose value is an array is many. `streamStore:message` on a page is an array, including a page of one. Read it as a list either way.

Link match is on `rel`, ordinal, case-sensitive. `streamStore:message` is not `message`. The first link of that rel wins when the client follows one. Embedded collections keep every resource of that rel, in document order, then the forwards reverse.

### Read next

The fun closes over the page, the client, the prefetch flag, and the stream id. It takes no arguments. C# passes `NextStreamVersion` into the delegate and the forwards implementation ignores it on success. Do not add an argument. The behaviour's `read_next/1` is arity 0.

Forwards stream, `next` link present: GET that href, parse as a forwards page. The from-version argument C# passes is `LastStreamVersion`, and it is used only if the followed response is 404. On 200, the body wins.

Forwards stream, no `next` link: empty success page. `from_stream_version` and `last_stream_version` are the previous page's last version. `next_stream_version` is the previous page's next version. `last_stream_position` is copied. `is_end` is true. Messages are empty. The test reads the length only. Fill the fields anyway.

Backwards stream: GET `previous` when the link is present. All-stream forwards: GET `next`. All-stream backwards: GET `previous`. If the link is absent and `is_end` is true, return the empty end page. If the link is absent and `is_end` is false, `{error, failed_to_resolve_relationship}`. The acceptance loop stops when `is_end` is true, before calling `read_next`. The empty page is the fill-in. The error is the server bug.

A 404 on a followed stream `next` is a not-found page, not an error. The from-version is that page's `next_stream_version`, not its last version. An all-stream follow has no 404 branch. A 404 there is `{error, {http_status, 404}}`.

### Head

`read_head_position` is `HEAD stream`, follow 308, parse `SSS-HeadPosition`. One header value. `Single()` throws if the header is missing or repeated. Missing or repeated is an error. Unparseable is an error. Do not scan the body. HEAD has no body.

`read_stream_head_position` and `read_stream_head_version` are one backwards read, from `-1`, max 1, prefetch false. Return `last_stream_position` or `last_stream_version`. A missing stream is `-1`, from the 404 page, not an error.

### Errors

Checked in this order:

1. Disposed. `{error, disposed}`. No socket.
2. The argument checks above. `{error, badarg}`. No socket.
3. Transport failure. `{error, Reason}`.
4. Status 409. `{error, wrong_expected_version}`.
5. Status `>= 400`, other than a 404 the operation treats as a page or a metadata result. `{error, {http_status, Status, Type}}` when the body is a JSON object with a `type` string. `{error, {http_status, Status}}` when it is not. `Type` is the HAL `type` binary. Do not put `detail` in the tuple. Acceptance does not match this shape. The percent-id quirk matches the type.
6. A body that is not the JSON the operation requires. `{error, bad_response}`.

Do not include the HAL `detail` in the 409 tuple. Do not match 409 on `type`. Every 409 is wrong expected version, including one that is not. C# does that. Log the detail. Do not change the atom to carry it.

## Test harness

Match `HttpClientStreamStoreFixture`. One new in-memory store, one new HAL listener, one prefix stripper, and one client per testcase. Do not share a store across tests. A reset that is not a new store will leak messages.

`init_per_testcase` starts the in-memory store, then the HAL listener on port 0 with canonical URLs on, then the stripper, then the client. `end_per_testcase` disposes the client, stops the stripper, stops the listener, then disposes the store. That is the C# order: client, server, store. Dispose of an already-disposed store must not fail the teardown.

### Prefix

The C# fixture mounts HAL at a random base path of one or two GUID segments, via ASP.NET `Map`. HAL itself has no path base. `docs/hal-plan.md` forbids adding one. Do not add one.

The stripper is test code in this app. It listens on its own port. The client's base address is `http://127.0.0.1:{stripper}/{guid}/` or `http://127.0.0.1:{stripper}/{guid}/{guid}/`. Always a trailing slash. The stripper removes that prefix and forwards the remainder to the HAL port. It forwards the path bytes. It does not percent-decode them. A decoded `%252f` becomes `%2f` and the slash id fails. It does not rewrite the body. It does not rewrite `Location`. Relative resolution on the client keeps the prefix.

A request that arrives without the prefix is 404 from the stripper, not a HAL 404. If a client bug sends `/streams/...` against the host root, the test must fail. Do not also mount HAL at `/` on the stripper port.

The random segment count is `1` or `2`, the same range as `Random.Next(1, 3)`. Do not always use one segment. Do not always use `/`.

`min_position` is 0. `max_subscription_count` is 500. `set_disable_deletion_tracking` raises `not_supported` on get and on set. Do not no-op. A setter that returns would hide a suite wired up by mistake. `set_utc_now` replaces the in-memory clock. The client does not read it. Stream limits, which move the clock, are not in this suite. Wire it anyway. The fixture shape is the acceptance fixture shape.

The first smoke test appends through the client and reads the message back through the in-memory store, and appends to a second in-memory store that the client must not see. If a request hits Postgres, stop.

Suites live in `ct/`, not `test/`. Default `rebar3 ct` does not run them. Do not set `store_factory`. Do not use `sql_stream_store_ct_hook`. Run this app's CT from `apps/sql_stream_store_http`. The command is `rebar3 ct --dir ct` in that app, or the equivalent that does not load the root hook. If the root hook loads, stop.

Ported groups, one suite per acceptance module the csproj compiles, wrappers omitted for the percent names above:

`append_stream`, `delete_stream`, `delete_message`, `read_stream`, `read_all`, `read_head`, `list_streams`, `stream_metadata`, `subscriptions`, `lifecycle`.

Plus `http_quirks`. That group is not a C# class.

Do not port `stream_limits` or `deletion_tracking`.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres, MySQL, MSSQL, SQLite, in-memory, and HAL stay green after every phase. Do not run those suites from this app's hook. Do not edit their files.

### 0. App, socket, fixture

- New app `sql_stream_store_http`. Production dep on `sql_stream_store_common` only. Test profile deps on HAL and in-memory, by path. No hex dep.
- Do not register the app on the root CT hook. Do not add it to `relx`.
- `rebar3 compile` succeeds, the stores and HAL included.
- Spike: a 308 from a no-follow request comes back as 308, and `Location` is the relative string the server set. If `httpc` follows it or absolutizes it, do not use `httpc`. Finish the socket client before phase 1.
- Spike: the follower follows 308 and keeps `HEAD`. `HEAD stream` through the stripper returns `SSS-HeadPosition`. An empty store is `-1`.
- Spike: append and read `stream/id` through the stripper. The stored id is `stream/id`. The request path contains `%252f`. If it does not, the encoding is wrong. Fix it before phase 1.
- Spike: append `stream%id`. `{error, {http_status, 500, <<"UriFormatException">>}}`. The in-memory store has no such stream. The request path contains `stream%25id`. If this succeeds, the encoding or the server changed. Stop. Do not celebrate. The quirk group expects the 500.
- Two clients do not share a store. Disposing the client does not dispose the in-memory store. Disposing the store does not dispose the client. A call on the disposed client is `{error, disposed}` and does not connect.
- Base address without a trailing slash is `{error, badarg}` and does not connect.

### 1. Append and delete

POST and DELETE `streams/{id}`. Expected-version header. 409 is `wrong_expected_version`. 200 and 201 are success. Empty batch is sent. Delete stream of a missing stream is whatever the store returns through HAL. Delete message of a missing id is `ok`.

Argument rejects: append `-4`, delete `-3`, no socket. Slash ids round-trip. Percent ids are not wrapped.

This unblocks `append_stream`, `delete_stream`, and `delete_message`, minus the percent wrappers.

### 2. Reads and head

Stream and all-stream GET. Forwards pages reversed. Backwards pages not reversed. 404 stream page. `read_next` empty page on a forwards end. All-stream pager follows `next` until `is_end`. Head position via `HEAD` plus 308. Stream head via one backwards read.

Prefetch true uses `payload`. Prefetch false is implemented here even though the ported tests skip it. The quirk group uses it.

This unblocks `read_stream`, `read_all`, and `read_head`.

### 3. Metadata

Two GETs, then POST for set. 404 on either GET is not an error. 409 on POST is `wrong_expected_version`. Nulls omitted on get. `metadataJson` compared structurally. `<<"meta">>` is `badarg` and no POST. `$deleted` is a normal id. The store allows it. Do not reject a leading `$` in the client.

This unblocks `stream_metadata`, minus the percent wrapper.

### 4. List

Ids from link titles. Continuation from the body. Next page uses the token, not the `next` href. Pattern anything, starts-with, ends-with. Max must be `> 0` or `badarg`. Do not cap a positive max at 100.

The percent prefix rows are not wrapped. A slash prefix is wrapped and must pass.

This unblocks `list_streams`, minus the percent wrappers.

### 5. Subscriptions

Polling notifier, interval 1000, this client's `read_head_position`. Common worker. 500 subscriptions start. Dispose of the client disposes each subscription and stops the notifier. The stream subscription drops with `disposed` without waiting for the next poll. Do not push from the in-memory notifier.

The four skipped tests stay skipped, with the same reasons.

This unblocks `subscriptions` and `lifecycle`.

### 6. Quirks

No C# class covers the client gaps. This phase adds them, in this app, not in the acceptance app.

- Append `stream%id` is `{error, {http_status, 500, <<"UriFormatException">>}}`. The in-memory store has no such stream. The request path contains `stream%25id`. Do not retry with a different encoding.
- Append `stream/id` still round-trips, through a two-segment prefix. A link with `../` from a stream page still names that id.
- `SSS-ExpectedVersion` `-4` on append does not connect. The stripper sees no request. A counter on the stripper is enough. Do not add a HAL log to detect it.
- Delete stream with `-3` does not connect. The stream remains.
- Set-metadata with `-4` does not connect. C# would have sent it and HAL would have returned 400. The stream's metadata version stays `-1`.
- Set-metadata `<<"meta">>` does not connect.
- List `p=a/b` is sent as `p=a%2F` or `p=a%2f`, and the embedded titles are the raw ids that start with `a/b`. `p=a&b` must not be parsed as two keys. `streams?p=&t=&m=10` is unchanged.
- `read_next` on an all-stream end page and on a backwards end page returns an empty page. It does not error. A page that is not the end and has no `next` or `previous` still errors.
- Append of `<<" ">>` and of `<<"a b">>` is `{error, badarg}` and does not connect. Get-metadata of `<<"a b">>` is allowed through to the server. It may 404. It must not be `badarg`.
- `HEAD stream` on an empty store, after the follow, is `-1`. After one append, it is `0`. The header is the page max, which for a backwards read from `-1` is the head.
- Prefetch false on a one-message page: `json_data` is not a binary yet, `get_json_data` returns the object text, and a second call returns the same text. The self request is a GET of the message URL, not a second copy of the page URL.
- Forwards page of three is stream version ascending after the reverse. The wire order is descending. Assert the record order, not the wire. The acceptance theories already require this. This row is the one that says the reverse happened.
- Base address `http://127.0.0.1:{port}` without the slash is `{error, badarg}`.
- Dispose, then append, is `{error, disposed}`. The stripper sees no request.
- A 307 is not followed. The client does not request one. The quirk sends a raw GET of `streams/id/-1` through the transport, not through a store call, and the response that comes back is 307. This locks the follower. Do not add a store method for it.

## Out of scope

The suite is green. Still out of scope: the dev server. The HAL browser UI. A path base on HAL. A HAL head route. Subscriptions over HTTP that are not the poller. WebSocket. Long-poll. A read-by-message-id. A client cache. `If-None-Match`. Auth. A release that connects. Changes to any store, their SQL, HAL, the behaviour, or the root factory. Encoding a stream id only once. Encoding it three times. Running stream limits by accepting a bare `meta` word. Running deletion tracking. Following 307. Pretty-printing JSON. Calling the in-memory notifier. Filling `current_version` with a follow-up GET.

## Definition of done

The HTTP fixture runs every test `SqlStreamStore.Http.Tests` compiles, except the percent-id functions listed above and the two files the csproj excludes. Failures name the C# test they came from. Slash ids round-trip through a non-root prefix. `read_head_position` follows 308 and returns the page max. Forwards pages are reversed. 409 is `wrong_expected_version` and 400 is not. Disposing the client drops a parked stream subscription with `disposed`. The quirk group passes, including the percent-id 500, the list-query encoding, the end-page `read_next`, and the argument rejects that must not open a socket. A second client does not see the first client's streams. Default `rebar3 ct` still runs the Postgres suite, and it still passes. The MySQL, MSSQL, SQLite, in-memory, and HAL suites still pass. No store file changed. No HAL file changed. No acceptance assertion changed.

## C# files to read before coding a phase

- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStoreSettings.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.AppendStream.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.Delete.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.ReadStream.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.ReadAll.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.ListStreams.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.StreamMetadata.cs`
- `src/SqlStreamStore.Http/HttpClientSqlStreamStore.Subscriptions.cs`
- `src/SqlStreamStore.Http/NewStreamMessageConverter.cs`
- `src/SqlStreamStore.Http/HttpStreamMessage.cs`
- `src/SqlStreamStore.Http/HalAppendResult.cs`
- `src/SqlStreamStore.Http/HalReadPage.cs`
- `src/SqlStreamStore.Http/HalReadAllPage.cs`
- `src/SqlStreamStore.Http/HalListStreams.cs`
- `src/SqlStreamStore.Http/HalStreamMetadataResult.cs`
- `src/SqlStreamStore.Http.Common/LinkFormatter.cs`
- `src/SqlStreamStore.Http.Common/EncodedStreamId.cs`
- `src/SqlStreamStore.Http.Common/Constants.cs`
- `src/SqlStreamStore.Http/Internal/HoneyBearHalClient/HalClientExtensions.cs`
- `src/SqlStreamStore.Http/Internal/HoneyBearHalClient/HalClientGetExtensions.cs`
- `src/SqlStreamStore.Http/Internal/HoneyBearHalClient/Serialization/HalResourceJsonReader.cs`
- `tests/SqlStreamStore.Http.Tests/HttpClientStreamStoreFixture.cs`
- `tests/SqlStreamStore.Http.Tests/RedirectingHandler.cs`
- `src/SqlStreamStore/Subscriptions/PollingStreamStoreNotifier.cs`
- `docs/hal-plan.md` for the server the fixture talks to

# HAL port plan

Erlang port of `SqlStreamStore.HAL` in [SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). The C# tree is at `/home/arons/Projects/SQLStreamStore`. Postgres, MySQL, MSSQL, SQLite, and in-memory are done.

HAL is green. The HTTP client is `docs/http-plan.md`, and it is green. Follow-up gaps are `docs/follow-up-plan.md`. Do not change the stores, their SQL, the behaviour, the acceptance assertions, or the default `rebar3 ct` factory.

The server to port is the middleware in `src/SqlStreamStore.HAL`. It is not `SqlStreamStore.Http`. That project is the client. It is not `SqlStreamStore.HAL.DevServer`. That project hosts a browser. Both stay out of scope.

## Goal

One-to-one behavioral parity with the tests `SqlStreamStore.HAL.Tests` compiles, run against a new in-memory store and a new listener per test.

The contract is those tests, plus the wire behavior the HTTP client depends on, plus the fills in "Fill these in". Link checks there match `rel`, `href`, and `title` only. They ignore extra links, link order, `type`, `templated`, embedded messages, and most error bodies. A port that only satisfies that subset is not the server. The quirk group in phase 7 is part of done. It does not change a test the C# project runs. It does change C# behavior where that behavior is a gap no test and no client depends on.

No C# test is skipped. Do not skip one here. The commented uppercase query rows in `CanonicalUrlTests` stay unrun, with the same reason: the raw query string is case-sensitive. That comment is not a test.

## Current state

Already done:

- `sql_stream_store` behaviour, records, sentinels. HAL calls `sql_stream_store:*` on `{store, Module, State}`. It does not call a store module.
- In-memory store. The HAL fixture uses it. The C# fixture uses `InMemoryStreamStore`.
- Metadata JSON shape and message ids, inside the stores. HAL does not hash. HAL does not build a `$deleted` body.
- OTP `json` decode. The machine is OTP 29. `json:encode/1` exists. Do not add jsx, jiffy, or thoas.

Not done:

- No HTTP app, no listener, no HAL tests.
- No Cowboy. `inets` is in the OTP install and is not the server.
- Root `rebar.config` injects the Postgres factory and releases only `sql_stream_store_common` and `sql_stream_store_postgres`. A HAL suite picked up by default `rebar3 ct` would talk to Postgres, or would start a listener the Postgres run does not want. Isolate the suite before writing handlers.

The "Current state" sections in the store plans are snapshots. In-memory exists. Do not treat those sections as today's tree. Do not edit those plans.

## What "one-to-one" means

- Each C# test is one Common Test function. Keep the test name. A theory row is one function, or one function with one case per row. The row's request and assertions do not change.
- JSON state is compared structurally. Key order is not part of the C# assertion. Do not require identical whitespace. Do not require Newtonsoft's indented `JObject.ToString()`.
- Link assertions are a subset. Extra rels do not fail a ported test. The quirk group is where extra rels, `type`, and `templated` are required.
- `href` is ordinal. `../` depth, query order, and `{streamId}` / `{rel}` templates are part of the string. An absolute URL fails. A trailing slash changes the depth and fails.
- `title` is ordinal and null-sensitive. `rel` is case-sensitive.
- Errors the C# tests inspect are the status and, on 409, `Content-Type` exactly `application/hal+json` with no charset. The quirk group inspects the body.
- Header names are case-insensitive on the wire. Header values the tests split are case-sensitive and have no spaces around commas.

Message ids on the wire are the dashed lowercase form `Guid.ToString()` emits. Acceptance ids and random ids already look like that. HAL parses every form `Guid.TryParse` accepts and stores the lowercase dashed form. The store is not asked to lowercase.

## Architecture

HAL is middleware. Erlang has no in-process `TestServer`, so the port binds a socket. That is the only structural difference. Links stay relative. The port number must not appear in a link, a `Location`, or a body.

```
apps/sql_stream_store_common/       unchanged
apps/sql_stream_store_postgres/     unchanged
apps/sql_stream_store_mysql/        unchanged
apps/sql_stream_store_mssql/        unchanged
apps/sql_stream_store_sqlite/       unchanged
apps/sql_stream_store_in_memory/    unchanged, used by the HAL fixture
apps/sql_stream_store_acceptance/   unchanged, not the HAL suite
apps/sql_stream_store_hal/          cowboy listener, HAL pipeline, priv schemas
```

Server is hex package `cowboy`. Use `2.12.0` if it resolves and compiles on this OTP. If it does not, use the newest `2.x` hex returns that does. If none compile, stop and report the versions. Do not fall back to `elli`. Do not use `inets` `httpd`. Do not shell out.

Do not use `cowboy_rest`. It writes `Allow`, handles `OPTIONS`, and handles `HEAD`. Those three are wrong for this server. The 405 header is `Allowed`. The stream browser does not answer `OPTIONS`. `HEAD` is a rewrite inside this pipeline, not a cowboy feature. One plain handler runs the pipeline. Routing is first-match in that handler, in the order below. Do not let cowboy pick a route that skips a earlier template.

No JSON library beyond OTP `json`. Encode maps and lists. Integers stay integers. `true` / `false` stay booleans. Omit a key whose value is `undefined` or `null`. Do not emit JSON `null` for an omitted HAL property. Newtonsoft uses `NullValueHandling.Ignore`. A `null` that C# would omit fails a client that treats presence as meaningful, and it fails the metadata tests (`maxAge=null` means the key is absent).

The handler process calls the store. The store is another process. Do not put the listener inside the store process. A `gen_server:call` from the handler to the in-memory store is the lock. A call from inside the store back into the handler deadlocks. Do not do that.

The application supervisor does not bind a port. C# does not start a server by being referenced. `start_link(Store, Options)` binds. Tests call it. Root `relx` does not gain this app. `rebar3 shell` must not listen.

### Public API

Not a behaviour callback. Not a change to `sql_stream_store`.

- `start_link(Store, Options)` returns `{ok, Pid}`. `Store` is `{store, Module, State}`.
- `stop(Pid)` closes the listener. It does not dispose the store. The fixture disposes the store after the listener stops. C# disposes the store, the client, and the server separately.
- `port(Pid)` is the bound port. Tests need it. C# has no socket. This function is the substitute.

Options, all optional:

| Key | Default | C# |
|---|---|---|
| `use_canonical_urls` | `true` | `UseCanonicalUrls` |
| `provider` | the map below | type name with the `StreamStore` suffix removed |
| `server_name` | `<<"Server">>` | last segment of `ServerAssembly`, or `Server` when null |
| `server_version` | `<<"unknown">>` | informational version, else `unknown` |
| `stream_store_version` | `<<"unknown">>` | same lookup on the store assembly |
| `port` | `0` | none. C# does not bind |

Provider map, used only when `provider` is omitted. Do not chop 11 characters off an Erlang module name.

| Module | Provider |
|---|---|
| `sql_stream_store_in_memory_store` | `InMemory` |
| `sql_stream_store_postgres_store` | `Postgres` |
| `sql_stream_store_mysql_store` | `MySql` |
| `sql_stream_store_mssql_store` | `MsSql` |
| `sql_stream_store_sqlite_store` | `Sqlite` |
| anything else | the module name, as a string. Do not throw |

The index is built once at start and reused. A later append must not change `provider` or `versions`.

There is no path base. Tests mount at `/`. Links do not include a host. Do not add a prefix option.

There is no subscription route, no long-poll, and no WebSocket. Do not add one.

### Sentinels

Same numbers as `sql_stream_store.hrl`. HAL does not redefine them.

| Name | Value |
|---|---|
| expected version no-stream / any / empty-stream | -3 / -2 / -1 |
| stream version start / end | 0 / -1 |
| position start / end | 0 / -1 |
| page size `m` default, stream and all-stream | 20 |
| page size `m` default, list streams | 100 |
| minimum expected version | -3 |

`MinimumExpectedVersion` is the minimum public int constant on the C# `ExpectedVersion` type. Today that is no-stream. Do not hard-code a second meaning. The append 400 detail says `=> -3`.

## Do not copy these habits

- Do not put SQL, a driver, or a schema migration in this app. The store already ran.
- Do not hash a stream id. Do not lowercase a stream id. Case is part of the id.
- Do not drop `Allowed`. The ported tests read that name. Also send `Allow` with the same value. A standards client reads `Allow`. The tests do not forbid the second header.
- Do not add CORS headers to GET, POST, or DELETE. CORS is the OPTIONS response only. The dev server does not add them either. The browser UI is same-origin. Opening the store to every origin is a product choice, not a missing feature.
- Do not follow redirects in the server. 307 and 308 are the response. The test client follows, and only when that suite asks.
- Do not emit absolute links to paper over a relative-resolution bug.
- Do not pretty-print HAL JSON. Compact. No charset on `application/hal+json`.
- Do not re-encode a documentation file. The bytes in `priv/` are the body.
- Do not regenerate the schema markdown. Do not run `tools/hal-docs`. Copy the files.
- Do not start `sql_stream_store_notifier`. HAL does not subscribe.
- Do not dispose the store when the listener stops.
- Do not register this app on the root CT hook. Do not put it in the root release.

## What stays, and what is filled in

The store plans fixed C# bugs the compiled tests do not hit. HAL is the same kind of port, with one extra constraint: `SqlStreamStore.Http` is the next piece, and it already depends on some of the odd wire choices. A fix that breaks that client is not a fix. A gap that client never touches, and no HAL test asserts, is incompleteness. Fill those in.

The client builds read and list URLs with `LinkFormatter`. It does not follow browser `next`. It reads `continuationToken` from the list body. It reverses embedded messages on a forwards page and does not reverse them on a backwards page. It treats 409 as wrong expected version and any other status `>= 400` as a failed request. It never sends expected version `< -3`, all-stream forwards from `-1`, or list `m =< 0`. It always sends `jsonData` and a non-empty `type`.

## Copy these, do not fix them

These are the contract. A cleanup fails a ported test or the HTTP client.

- 405 still sets `Allowed`. Also set `Allow`. Do not replace `Allowed`.
- `OPTIONS` on `/streams/{id}/{guid}` advertises `GET` and `HEAD`. `GET` and `HEAD` of that path stay 404 empty. The store has no read-by-message-id. Do not scan the stream to invent one. The client only deletes by id.
- Delete of a missing message, by version or by id, is 204. That is the store contract. Not 404.
- Append with `SSS-ExpectedVersion` `< -3` is 400 and does not call the store. Delete does not pre-check that header. The in-memory store accepts `-4` on delete. Do not add a HAL reject the store does not have.
- Stream ids are unescaped twice. That is how `%252f` becomes `/`. A `%` not followed by two hex digits is 500, type `UriFormatException`. An id that already contains the characters `%20` becomes `100 off`. That corruption is the same unescape. Do not decode only once. `/` in ids would break.
- Embedded messages are position descending, including on a forwards read. The client reverses a forwards page and does not reverse a backwards page. Store order on the wire would swap one of those.
- `e=0` is not canonical. The canonical URL omits `e` unless embed is true. The 188 rows lock this.
- `previous` and `next` on a page are omitted when `isEnd`. The client treats a missing `next` as the end. A single-message `next` still points at `version + 1`.
- A stream 404 and a metadata 404 carry an ETag. Navigation tests assert `"-1"`. `If-None-Match` of that tag is 304. Do not strip the ETag to make the 404 uncacheable.
- Index links are frozen at start from the empty path. Prefix is `./`.
- Read-link query strings stay byte-identical to `LinkFormatter`: `d`, `p`, `m`, then `&e=1` only when embed is true. No encoding of those values. They are `f`, `b`, and integers.

## Fill these in

No ported test asserts the C# behavior. The HTTP client does not depend on it. Do not copy the gap.

- `POST /streams` and the other non-GET methods are 405 with `Allowed` and `Allow`. `OPTIONS /streams` is the CORS response. Methods are `GET,OPTIONS,HEAD`. C# falls through to 404 because the browser middleware forgot `UseAllowedMethods`. The client only GETs this route.
- Docs `Content-Type` matches the selected file. Markdown is `text/markdown; charset=utf-8`. Schema JSON is `application/schema+json`. The documentation theory compares bytes and requests markdown, so either type passes it. Set the type anyway.
- Docs selection comma-splits `Accept`, same as the Accept middleware, then orders by quality. `Accept: text/markdown, application/schema+json` is 200, not 404. `*/*` still selects markdown.
- All-stream forwards clamps `p < 0` to `0`, then the canonical check runs. `GET /stream?d=f&p=-1&m=20` is 308 to `stream?d=f&p=0&m=20`, then 200. C# builds a canonical URL with `p=-1` and the store throws 500. The client never sends that URL. Stream forwards already clamps. Use the same rule.
- All-stream message 404 links use the requested position. Title is `@{position}` when the stream id is empty. `/stream/0` still has href `stream/0` and title `@0`, so the ported test passes. `/stream/5` must not link to `stream/0`.
- Browser `next`, when the page has a continuation token, uses that token. The body `continuationToken` is already the page token. The client reads the body. C# writes the request token into both `next` hrefs. A browser that follows `next` never advances. One `next` link, not two copies of the request token. Self still includes `&c=` when the request had no token.
- Append of a missing or non-object `jsonData` is 400, detail `'jsonData' at index {n} was not set.` Append of `type` `""` is 400, detail `'type' at index {n} was empty.` A non-object `jsonMetadata` is 400, detail `'jsonMetadata' at index {n} was improperly formatted.` C# falls through to a null dereference or an argument exception and returns 500. The schema already says `jsonData` and `type` are required. The client always sends both.
- Metadata `SSS-ExpectedVersion` `< -3` is 400, same type, title, and detail as append, and does not call the store. C# returns 500 because `SetStreamMetadata` throws `ArgumentException`. The client treats every status `>= 400` except 409 the same. 400 is the append rule. Do not leave this as 500.
- List `m` that parses to `=< 0` is 400, type `ArgumentException`, title `Bad format.`, detail `'m' must be greater than 0.` No store call. Do not cap a positive `m` at 100. The schema says 100. The store and the client accept a larger page. A cap would be less than the original.
- `If-None-Match` splits commas, honors `*`, and matches a weak tag against the strong ETag. An exact quoted tag still matches. The conditional tests send one exact tag. The C# compare does not split or honor `*`.
- `t=S` and `t=E` are starts-with and ends-with. Links still write `s` and `e`. `d=F` is already forwards. The client sends lowercase. C# treats `t=S` as match anything.
- List-link query values are percent-encoded. Unreserved characters are unchanged, so `streams?p=&t=&m=100&c=` and `p=a` stay the strings the client builds. A pattern of `a/b` or `100%` survives a round-trip. Read links are not this path. Do not encode them.

## Wire contract

### Pipeline

Every request, in this order:

1. Catch. A throw or an `{error, _}` from a store call becomes the error body below. Do not let it kill the connection process without a response.
2. Parse the query string case-sensitively. Keep the raw query, including the leading `?` when the raw query is non-empty, for the canonical compare. Parsing must not rewrite the raw query. C# restores it because assigning `Query` would turn `?a=1&b` into `?a=1&b=`.
3. If the method is exactly `HEAD`, remember that, treat the method as `GET`, and discard the body bytes. Restore nothing the client can see except the empty body. Status and headers are the GET response. Lowercase `head` is not this branch.
4. First matching route. No match, or a matched route that falls through, is 404 with an empty body. No HAL document. No `Content-Type` requirement.

Method match on a branch is ignore-case. The `HEAD` rewrite is exact. `get` matches GET. `head` does not get rewritten, then fails the GET branch, then is allowed if HEAD is allowed, then falls through to 404 empty. Tests send uppercase. Copy the split anyway.

### Routes

First match. Templates are the path after the host, no query.

| Order | Path | Handler |
|---|---|---|
| 1 | `/docs/{doc}` | docs. `{doc}` required. `/docs` does not match |
| 2 | `/stream` | all-stream. Exact |
| 3 | `/stream/{position}` | all-stream message. `{position}` is an int64, optional sign. Overflow or junk does not match this route. It 404s empty. `-1` matches |
| 4 | `/streams` | stream browser |
| 5 | `/streams/{streamId}` | one segment. `metadata` as the id is this route |
| 6 | `/streams/{streamId}/metadata` | metadata. Registered before `{p}`, so the literal wins |
| 7 | `/streams/{streamId}/{p}` | message. No constraint yet. Then guid, then int |
| 8 | `/` | index. Exact. Not a prefix |

Inside route 7, after the method allow-list: `Guid.TryParse` first, then `int.TryParse`. A hyphenated guid, an `N` guid, a `{...}` guid, a `(...)` guid, and the `X` form take the message-id branch. `-1`, `0`, and `00` take the version branch. Anything else falls through to 404 empty.

Guid forms the parser must accept, case-insensitive hex:

- `dddddddd-dddd-dddd-dddd-dddddddddddd`
- 32 hex digits
- `{D}` and `(D)`
- `{0xdddddddd,0xdddd,0xdddd,{0xdd,0xdd,0xdd,0xdd,0xdd,0xdd,0xdd,0xdd}}`

Links and stored ids use the first form, lowercase. `00000000-0000-0000-0000-000000000000` is a successful parse. It is the message-id branch, not a version.

`int` and `long` parses use invariant digits, optional leading sign, leading and trailing space. No thousands separator. No `1.0`. No hex. A value outside int32 or int64 is a failed parse, not a clamp. Failed `m` on a read becomes 20. Failed `p` on a read becomes the direction default. Failed `SSS-ExpectedVersion` becomes any (`-2`), not 400.

Int32 is `-2147483648` .. `2147483647`. Int64 is `-9223372036854775808` .. `9223372036854775807`.

### Media types and headers

| Name | Value |
|---|---|
| HAL | `application/hal+json` |
| markdown | `text/markdown` |
| schema | `application/schema+json` |
| any | `*/*` |
| expected version | `SSS-ExpectedVersion` |
| head position | `SSS-HeadPosition` |
| 405 methods | `Allowed` |
| CORS methods | `Access-Control-Allow-Methods` |
| CORS headers | `Access-Control-Allow-Headers` |
| CORS origin | `Access-Control-Allow-Origin` |

Relations, prefix `streamStore`:

`curies`, `self`, `first`, `previous`, `next`, `last`, `streamStore:index`, `streamStore:feed`, `streamStore:message`, `streamStore:metadata`, `streamStore:append`, `streamStore:delete-stream`, `streamStore:delete-message`, `streamStore:find`, `streamStore:feed-browser`.

Paths: `streams`, `stream`, `metadata`, `docs`.

### Links

`href` values are root-relative paths without a leading slash, then a prefix is prepended. The prefix is computed from the request path, except the index, which is frozen from `""`.

`segmentCount` is the number of pieces of `path` split on `/`, including the empty piece before the leading slash.

| Path | Pieces | Prefix |
|---|---|---|
| `""` (index only) | 1 | `./` |
| `/stream`, `/streams` | 2 | `""` |
| `/stream/0`, `/streams/a-stream` | 3 | `../` |
| `/streams/a-stream/0`, `/streams/a-stream/metadata` | 4 | `../../` |

A trailing slash adds a piece and changes the prefix. Do not strip it to be helpful.

Every link list ends with one `curies` object:

- `href`: prefix plus `docs/{rel}`
- `templated`: `true`
- `title`: `Documentation`
- `name`: `streamStore`
- `hreflang`: `en`
- `type`: `text/markdown`

Every other link has `type` `application/hal+json`. `templated` is `true` only when the href contains a `{...}` template, and the key is omitted otherwise. Do not emit `"templated": false`. `title` is omitted when there is none. Do not emit `"title": null`.

One link for a rel is an object. Two or more is an array. Tests do not check which. The browser bug produces two `next` links, so that rel is an array. Emit the array. Do not collapse identical hrefs.

`self` copies the href and title of the link added immediately before it.

Common links, when the handler adds them:

| Rel | Href before prefix | Title |
|---|---|---|
| `streamStore:index` | empty string, so the href is the prefix, or `./` on the index | `Index` |
| `streamStore:find` | `streams/{streamId}` | `Find a Stream` |
| `streamStore:feed-browser` | `streams{?p,t,m}` | `Browse Streams` |

Read-link query order is fixed: `d`, `p`, `m`, then `&e=1` only when embed is true. `e=0` is never written. Direction letters are `f` and `b`, never `F`.

Stream-id encoding, before the id is placed in a path:

1. Replace `/` with the three characters `%2f`.
2. Percent-encode every byte that is not `A-Z a-z 0-9 - _ . ~`. `%` becomes `%25`, so a slash in an id becomes `%252f` in the URL. Space becomes `%20`. `$` becomes `%24`.

Read-link query values are concatenated raw. They are `f`, `b`, and integers, so encoding would not change the 188 rows. List-link query values are percent-encoded. Unreserved characters stay as written, so the default self href does not change. A pattern containing `&`, `/`, or `%` must round-trip. C# concatenates those raw and the link breaks.

List-streams href, 3-argument form, which the browser always uses:

`streams?p={value}&t={s|e|empty}&m={max}&c={token}`

`Pattern.Anything()` has a null value. C# interpolation of null is empty. Default self href is `streams?p=&t=&m=100&c=`.

Index hrefs, frozen, prefix `./`: index and self are `./`, find is `./streams/{streamId}`, browse is `./streams{?p,t,m}`, feed is `./stream`, curies is `./docs/{rel}`.

### HAL JSON shape

State properties, then `_links`, then `_embedded`. Tests do not lock that order. Keep it so a diff against C# is readable. Camel case. The C# names are already camel case on anonymous objects, and `AppendResult.CurrentVersion` becomes `currentVersion` through the contract resolver.

A single embedded rel is an array when C# uses `AddEmbeddedCollection`, including a collection of one. `AddEmbeddedResource` is one object. Stream messages and browser feeds are collections. Append, delete, and metadata schemas are single resources.

Embedded schema state is the parsed JSON object. Do not wrap it in another string. Do not add `_links` to it.

### Query string

Split on `&`, then on the first `=`. `+` in the key and the value becomes space, then percent-decode. A key with no `=` is present and empty. Duplicate keys: the last occurrence wins for the value HAL reads. Tests do not send duplicates. Do not join them into one string.

Key lookup for `d`, `p`, `m`, `e`, `t`, and `c` tries the lower and upper form of that one character. `D` matches `d`. `dd` does not.

| Param | Where | Missing | Invalid | Rule |
|---|---|---|---|---|
| `d` | reads | backwards | anything but `f` / `F` is backwards | `f` or `F` is forwards. Canonical form writes `f` |
| `p` | all-stream | forwards `0`, backwards `-1` | same as missing | int64. Forwards `< 0` clamps to `0`. Backwards `< -1` clamps to `-1`. Same as a stream |
| `p` | stream | forwards `0`, backwards `-1` | same as missing | int32. Forwards `< 0` clamps to `0`. Backwards `< -1` clamps to `-1` |
| `m` | reads | 20 | unparseable or `=< 0` becomes 20 | any positive int32. No upper bound |
| `e` | reads | false | anything but the exact string `1` is false | `"1"` embeds. `"true"`, `"0"`, `"E"` do not |
| `p` | list | ignored unless `t` is `s` or `e` | used as the pattern, including empty | raw decoded string |
| `t` | list | anything | anything but `s` or `e`, either case, is anything | `S` and `E` count. Links still write lowercase |
| `m` | list | 100 | unparseable becomes 100 | parsed int32, including `=< 0` |
| `c` | list | `undefined` when the key is absent | empty string when `c=` | raw decoded string |

Canonical compare uses the raw query string, not the parsed form. Parameter order, extra keys, `e=0`, `d=F`, and a missing query all fail. No query is not canonical. `GET /stream` is 308 to `stream?d=b&p=-1&m=20`.

### Canonical URLs

Default on. Only all-stream GET and stream GET consult it. When the raw query is not the canonical query, respond 308 and do not call the store.

| Request | `Location` |
|---|---|
| all-stream | `stream?d=f\|b&p={normalized}&m={normalized}` plus `&e=1` iff embed. No `../`. No leading slash |
| stream | `../` plus `streams/{encoded}?` plus the same query |

308, not 301. Empty body. Do not set `Content-Type: application/hal+json`. Absent is fine. The C# object inserts a null content type. Tests do not read it.

When `use_canonical_urls` is false, do not redirect. Run the handler with the normalized parameters. `self` and feed links are still the canonical URL, which may not be the request URL.

Message, metadata, browser, index, and docs never 308 for this. Version `-1` is 307, not this feature.

### HEAD

Exact method `HEAD` only. Run the GET branch. Discard the body. Return the GET status and headers. Tests do not require `Content-Length` to equal the discarded size. An empty body is the requirement. Do not special-case HEAD inside each handler.

### Accept

Checked only where the route says so. Missing `Accept` is 406 on those routes. The test client sends `application/hal+json` unless the test sets its own, which replaces the default. C# `HttpClient` replaces rather than appends when the test assigns `Accept`.

Comma-split the header. Strip parameters. Compare the media type, ordinal, after lowercasing. `*/*` matches. `application/*` does not. `q=0` is not a rejection. `Application/HAL+JSON` matches.

406 body, `Content-Type: application/hal+json`, no charset:

```json
{"type":"Not Acceptable","title":"Not Acceptable","detail":"The target resource only understands application/hal+json."}
```

Docs detail lists `text/markdown, application/schema+json` in that order, with a comma and a space. That space is in the detail sentence. It is not the CORS joiner.

DELETE does not check Accept. The browser does not check Accept.

### OPTIONS and 405

Allowed methods, this order, comma-separated, no spaces:

| Route | Methods |
|---|---|
| index, all-stream, all-stream message, docs | `GET,OPTIONS,HEAD` |
| stream | `POST,GET,DELETE,OPTIONS,HEAD` |
| metadata | `GET,POST,OPTIONS,HEAD` |
| message, both branches | `GET,DELETE,OPTIONS,HEAD` |
| browser | `GET,OPTIONS,HEAD` |

OPTIONS, where enforced: 200, empty body, no `Allowed` header.

- `Access-Control-Allow-Methods`: the list above
- `Access-Control-Allow-Headers`: `Content-Type,X-Requested-With,Authorization`
- `Access-Control-Allow-Origin`: `*`

Disallowed method: 405, empty body, header `Allowed` and header `Allow`, same list, no spaces. Match is ignore-case. The browser is included. `POST /streams` is 405, not an empty 404.

### Errors

| Condition | Status | Body |
|---|---|---|
| `{error, wrong_expected_version}` from append, delete stream, or set-metadata | 409 | `type` `WrongExpectedVersionException`, `title` `Wrong expected version.`, `detail` below |
| append header `< -3` | 400 | same type and title, detail `Expected header 'SSS-ExpectedVersion' to have an expected version => -3.` No store call |
| body is not a JSON object or array, on append | 400 | type `InvalidAppendRequestException`, title `Bad format.`, detail `Invalid json detected.` |
| append field failure | 400 | same type and title, detail below |
| JSON parse failure, including empty and truncated append bodies, and a metadata body that is not an object | 400 | type `JsonReaderException`, title `Bad format.`, no `detail` key |
| metadata header `< -3` | 400 | same type, title, and detail as the append header check. No store call |
| list `m` parses to `=< 0` | 400 | type `ArgumentException`, title `Bad format.`, detail `'m' must be greater than 0.` No store call |
| bad `%` in a stream id | 500 | type `UriFormatException`, title `Internal Server Error` |
| `{error, disposed}` | 500 | type `ObjectDisposedException`, title `Internal Server Error` |
| any other store error or throw | 500 | type the reason, title `Internal Server Error` |

409 detail, both append and delete, because the in-memory store uses the append text for both and the HAL tests do not read it:

`Append failed due to WrongExpectedVersion.Stream: {id}, Expected version: {n}`

No trailing period. Do not use the delete sentence. Do not change the stores to return a message. HAL builds this string from the id and the header. The suite does not compare it. The quirk group does.

Append field details, index is 0-based:

- `'messageId' at index {n} was improperly formatted.`
- `'messageId' at index {n} was empty.`
- `'type' at index {n} was not set.`
- `'type' at index {n} was empty.`
- `'jsonData' at index {n} was not set.`
- `'jsonMetadata' at index {n} was improperly formatted.`

`{}` is an object with no `messageId`. That is the first detail, not a JSON parse error. An empty body is a parse error. A JSON string, number, `null`, or `true` is `Invalid json detected.`

There is no 412. `If-Match` is not read.

### ETag and 304

Strong quoted decimal: `"29"`, `"0"`, `"-1"`. No weak tag.

`If-None-Match` matches if any comma-separated tag equals the response ETag, ordinal, or the tag is `*`, or a weak tag's quoted body equals the strong ETag. C# does not split, does not honor `*`, and does not compare weak tags. The conditional tests send one exact tag. That path still matches. On match: 304, no body. Copy only `cache-control`, `content-location`, `date`, `etag`, `expires`, `vary` when the handler set them. Do not copy `Content-Type` or `Location`.

Who sets an ETag:

- All-stream GET. Backwards from `-1`: first message position in store order, or `-1` if empty. Forwards and end: last message position in store order, or `-1`. Backwards and end: first message position in store order, or `-1`. Otherwise none. Store order, not the position-descending embedded order.
- When the all-stream ETag is set: `Cache-Control: max-age=0, no-cache, must-revalidate`. When it is not: `Cache-Control: max-age=31536000`. Spacing is not locked. The three directives must all be present on the no-cache value. One year is the single directive.
- Stream GET. If the page is end, including a not-found page: `"{lastStreamVersion}"`. Else if backwards and from-version is `-1`: the same. Else none. No `Cache-Control` on a stream page. A not-found page is end, last version `-1`, so the 404 ETag is `"-1"`.
- Metadata GET. Always, including 404. `"{metadataStreamVersion}"`. Missing metadata is `-1`. No `Cache-Control`.
- Message by version, 200 only. `"{message stream version}"` and `Cache-Control: max-age=31536000`.
- Index, browser, all-stream message, append, delete, metadata POST, docs: no ETag.

`SSS-HeadPosition` is set on all-stream GET when the parsed from-position is `-1`, any direction. The value is the highest position in the position-descending page, or `-1` if the page is empty. Unquoted. One value. Do not call `read_head_position` for this header. After a delete of the newest message the page max and the stream head differ. The header is the page max.

### Index

`GET /` and `HEAD /`. Other methods 405. Accept required.

No store call. Body:

- `provider`: `InMemory` for the fixture
- `versions.streamStore`: `unknown` unless the option is set
- `versions.Server`: `unknown` unless the option is set

Links in order: index, self, find, browse, feed (`./stream`, no title), curies. 200. No ETag. No `Cache-Control`.

### All-stream

`GET /stream`. Other methods 405. Accept required.

`read_all_forwards` or `read_all_backwards` with the normalized from, max, and embed flag. Forwards `p < 0` was already clamped to `0`. Do not call the store with `-1`.

Body: `fromPosition`, `nextPosition`, `isEnd`. Not `direction`. 200 even when empty. Not 404.

Links: index, find, browse, then:

- `first`: forwards from `0`, same max and embed
- `previous` only if self is not first and the page is not end: backwards from `min(position) - 1`
- `streamStore:feed` is the canonical self, no title, then `self` copies it
- `next` only if self is not last and the page is not end: forwards from `max(position) + 1`
- `last`: backwards from `-1`, same max and embed

Embedded `streamStore:message`: the page messages, position descending. Each item is a message object. Its links are built from the page path, not the message path: message href `streams/{id}/{version}` title `{id}@{version}`, self copies that, feed href `streams/{id}` title `{id}`, plus curies.

Message object, keys omitted when null or empty:

`messageId`, `createdUtc`, `position`, `streamId`, `streamVersion`, `type`, `payload`, `metadata`

- `messageId`: lowercase dashed
- `createdUtc`: UTC ISO-8601, `Z` suffix, fractional seconds trimmed, no decimal point when the fraction is 0. The store clock is microseconds. Six digits, the seventh is zero and trimmed. Do not emit a bare integer. Do not emit `+00:00`
- `position` and `streamVersion`: JSON numbers
- `payload`: parsed object of `get_json_data` when embed is true. Omitted when embed is false. Do not call `get_json_data` when embed is false
- `metadata`: parsed object of `json_metadata`, even when payload is skipped. Omitted when null or empty
- Non-object JSON in either field is 400, type `JsonReaderException`, no detail. Do not return 200 with a string

### All-stream message

`GET /stream/{position}`. Other methods 405. Accept required. No query. No 308.

`read_all_forwards(position, 1, true)`, then the message whose position equals the route value.

404 when there is no such message. Body has no state properties. Links still include index, find, browse, then message and self at `stream/{requested position}` with title `@{requested position}`. C# uses the default struct, so every miss links to `stream/0` with title `@0`. `/stream/0` is the same either way. The ported test hits only that path. `/stream/5` must use `5`. Feed is `stream?d=b&p=-1&m=20`. Prefix `../`. No ETag. No `Cache-Control`.

200 otherwise: the message object, payload loaded, same link shape with the real id, version, and position. No ETag. No embedded delete form.

### Stream browser

`GET /streams`, `HEAD`, and `OPTIONS`. Other methods 405. No Accept check. A browser navigation sends `text/html`. Do not 406 it. C# omitted the method check and returned 404. That was a missing middleware call, not a second list API.

`list_streams` with the pattern, max, and token.

- `t=s` starts-with. `p` missing is starts-with of empty, not anything
- `t=e` ends-with
- any other `t`, including missing, is anything, and `p` is ignored

`m =< 0` is 400 before the call. The Erlang store may accept it. Do not change the store. Do not return that page. A positive `m` above 100 is allowed.

Body: `continuationToken`, omitted when `undefined`. That value is the page token. The client reads it and ignores `next`. Links: index, find, then one `next` when the page token is not `undefined`, href built with that page token, then `streamStore:feed-browser` equal to the self href, then `self`. Do not emit a second `next` that repeats the request token. C# does, and a browser following it never advances. Self still uses the request token, including `&c=` when the request had none. There is no templated browse link on this resource. Do not add `streams{?p,t,m}` here. That template is the index and the other resources. This resource's browse rel is the concrete list URL.

Embedded `streamStore:feed`: one object per id, no state, feed and self to `streams/{encoded}` title the raw id, plus curies. 200 when the list is empty. No ETag. No `Cache-Control`. No 308.

### Stream

`POST`, `GET`, `DELETE`, `OPTIONS`, `HEAD`. Else 405.

`streamId` is the route segment, percent-decoded once by the parser, then `UnescapeDataString` again. `%252f` round-trips to `/`. A bad `%` is 500 before the store.

The store still rejects an empty id, an id of whitespace, and an id that starts with `$` on append, delete, and metadata. Those are 500, type `ArgumentException`. Do not pre-check `$` in HAL. Let the store return the error, and map it. If a store returns `ok` for a `$` id, stop. That is a store bug. Do not hide it in HAL.

#### GET

Accept required. 308 when canonical URLs are on and the query is not canonical. No store call.

Otherwise `read_stream_forwards` or `read_stream_backwards`.

Body: `lastStreamVersion`, `lastStreamPosition`, `fromStreamVersion`, `nextStreamVersion`, `isEnd`. Not `status`. Not `streamId`.

Links: index, find, browse, then:

- `first`: forwards from version `0`
- `previous` if self is not first and the page is not end: backwards from `min(streamVersion) - 1`
- feed is the canonical self, title the stream id, then `self` copies it
- `next` if self is not last and the page is not end: forwards from `max(streamVersion) + 1`
- `last`: backwards from `-1`
- `streamStore:metadata`: `streams/{id}/metadata`

Embedded `streamStore:append` is `append.schema.json`. Embedded `streamStore:delete-stream` is `delete-stream.schema.json`. Embedded messages are the page, position descending, same object shape as the all-stream. Message href is `streams/{id}/{version}`.

404 if status is `stream_not_found`, else 200. The 404 still has the full body, both schemas, and an empty message array. ETag rules above. A matching `If-None-Match` turns the 404 into 304.

#### POST

Accept required before the body is read. Wrong Accept is 406 and the body stays unread.

`SSS-ExpectedVersion` parses as int32, else any (`-2`). Missing is any. Non-integer is any. `< -3` is the 400 above.

Body: a JSON array is the batch. A JSON object is a one-element batch. Anything else is `Invalid json detected.` Property names are case-sensitive.

| Field | Rule |
|---|---|
| `messageId` | a guid, not empty |
| `type` | key present. `null` is 400, detail not set. `""` is 400, detail empty. C# lets `""` through and the store returns 500 |
| `jsonData` | a JSON object. Missing, or not an object, is 400. C# returns 500 |
| `jsonMetadata` | a JSON object, or missing. Missing becomes `<<>>`. Not an object is 400. C# returns 500 |

`[]` is a valid body. Pass it to `append_to_stream`. Do not reject it. The store's empty-append shortcut is the store's. HAL does not reimplement it.

Request `Content-Type` is not checked. `text/plain` still parses. Tests rely on that.

Store the `jsonData` and `jsonMetadata` text as compact OTP JSON. The C# handler re-encodes with Newtonsoft indented `ToString()`. The suite compares the parsed objects. Do not pretty-print to imitate the indent. Do not require the stored bytes to match Newtonsoft. The metadata message id is the store's hash of the text the store builds, not of this indent. HAL does not hash.

Response body: `currentVersion`, `currentPosition`. Links: index, find, browse, feed `streams/{encoded}` with no query and no title, self copies it.

- expected version exactly `-3`: 201, `Location` `../streams/{encoded}`. Relative. Not absolute
- any other accepted version, including a missing header: 200, no `Location`

`{error, wrong_expected_version}` is 409.

#### DELETE

No Accept check. Same header default, any. No `< -3` pre-check. `delete_stream`. `ok` is 204, empty body, `Content-Length: 0`. The test requires the header present and zero. Wrong expected version is 409.

### Message by version

`GET` and `DELETE`. `POST` is 405 before the guid/int split. Accept required on GET only.

`read_stream_backwards(id, version, 1, true)`. Take the first message if the requested version is `-1`, otherwise the first whose `stream_version` equals the request.

404 if there is no message. State is `streamId` and `streamVersion` of the request, not of a message. No ETag. No embedded delete schema. Links are still built. No `next`, because the missing message has no stream id.

307 if the requested version is `-1` and a message was found. `Location` is the version digits only, no slash. From `/streams/id/-1` the reference `4` resolves to `/streams/id/4`. Empty body. Do not return the message. Do not 308.

200 otherwise. Full message, payload loaded. Embedded `streamStore:delete-message` is `delete-message.schema.json`. ETag and one-year cache as above.

Links, prefix `../../`, on both 200 and 404:

- index, find, browse
- `first`: `streams/{id}/0`
- `previous` only if the requested version is `> 0`
- `next` only if a message was found, at `version + 1`, even when that version does not exist
- `last`: `streams/{id}/-1`
- feed: `streams/{id}?d=b&p=-1&m=20`, title the id
- message and self: `streams/{id}/{requestedVersion}`, title `{id}@{requestedVersion}`

DELETE reads the same way, then `delete_message` with the found id. A miss deletes the nil guid. The store no-ops. The response is still 204, `Content-Length: 0`. Not 404.

### Message by id

DELETE only. `delete_message` with the parsed guid. No read. No Accept check. No expected-version header. Missing message is 204. GET and HEAD fall through to 404 empty after OPTIONS has advertised them.

### Metadata

`GET` and `POST`. DELETE is 405. Accept required on both.

#### GET

`get_stream_metadata`. No query. No 308.

Body: `streamId`, `metadataStreamVersion`, `maxAge`, `maxCount`, `metadataJson`. Null max age, max count, and metadata JSON are omitted, not JSON `null`. `metadataJson` is a parsed object when the store string is non-empty. Invalid JSON is 400, type `JsonReaderException`, no detail.

Links: index, find, browse, metadata and self at `streams/{id}/metadata` with no title, feed at `streams/{id}` with no query, title the id.

Embedded `streamStore:metadata` is `metadata.schema.json`, on 200 and on 404.

200 if `metadataStreamVersion >= 0`, else 404. ETag always, including the 404. A missing stream is version `-1` and ETag `"-1"`.

#### POST

Body must be a JSON object. An array is 400, type `JsonReaderException`, no detail.

Properties, case-sensitive, unknown keys ignored:

- `maxAge`: integer or null
- `maxCount`: integer or null
- `metadataJson`: object or null. A non-object is not a metadata object

Header rules match append, including `< -3` as 400 with the append detail, and no store call. C# returns 500 because the store base class throws. The Erlang stores do not throw that. Do not change them. Do not copy the 500.

`set_stream_metadata` with the compact JSON text of `metadataJson`, or `undefined` when it was null. 200 always. Never 201. No `Location`. Body echoes `streamId`, `maxAge`, `maxCount`, `metadataJson`. Links: index, find, no browse, then metadata, self, and feed. No embedded schema on the POST response. Wrong expected version is 409.

### Docs

`GET /docs/{rel}`. Other methods 405. Accept must be `text/markdown` or `application/schema+json` or `*/*`, else 406.

Selection comma-splits `Accept`, same as the Accept middleware, then parses each type. Order by quality descending. A missing quality is `1.0`. First embedded file that exists wins. C# does not split, so a combined header 404s after Accept has already allowed it. Split.

| Accept | Extension |
|---|---|
| `application/schema+json` | `json` |
| `text/markdown` | `md` |
| `*/*` | `md` |
| `*` | `md` |

Files, copied byte for byte into `priv/schema/`. LF, no BOM. Several markdown files start with a newline. Do not reformat.

| Rel | Files |
|---|---|
| `append` | `append.schema.json`, `append.schema.md` |
| `delete-stream` | `delete-stream.schema.json`, `delete-stream.schema.md` |
| `find` | `find.schema.json`, `find.schema.md` |
| `delete-message` | `delete-message.schema.json`, `delete-message.schema.md` |
| `metadata` | `metadata.schema.json`, `metadata.schema.md` |
| `feed-browser` | `feed-browser.schema.json`, `feed-browser.schema.md` |

200, body is the file bytes. `Content-Type` is `text/markdown; charset=utf-8` for markdown and `*/*`, and `application/schema+json` for the JSON file. C# always sends the markdown type. The theory does not read the header. Set the matching type. No HAL envelope. No ETag.

Unknown rel: 404 empty. Not a HAL body. A combined `Accept` that names a known type is 200.

`find` and `feed-browser` are served even though the C# documentation theory does not request them.

Embedded in other responses, the JSON file parsed as an object:

- stream GET: append and delete-stream schemas
- message-by-version 200: delete-message schema
- metadata GET, both statuses: metadata schema

`find` and `feed-browser` are not embedded. They are only `/docs/{rel}`.

The schema cache key is the rel name. Names do not collide. Do not key by resource.

`AllJsonSchemasTests` is not HTTP. Read the six JSON files. First three bytes are not `EF BB BF`. `$schema` equals `http://json-schema.org/draft-07/schema#`. `metadata.schema.json` does not have `$schema` first. Parse, do not prefix-match.

## Test harness

Match `SqlStreamStoreHalMiddlewareFixture`. One new in-memory store and one new listener per testcase. xunit builds a new class instance per test and constructs the fixture in the constructor. Do that. Do not share a store across tests. A reset that is not a new store will leak metadata and messages between cases.

`init_per_testcase` starts the store, then the listener on port `0`, and builds a client whose default `Accept` is `application/hal+json`. `end_per_testcase` stops the listener, then disposes the store. Dispose of an already-disposed store must not fail the teardown. The in-memory second dispose is `ok`.

`use_canonical_urls` stays `true`. Suites that must observe 308 do not follow redirects. Suites that follow are only the conditional group and the navigation group.

The redirect client is test code, not server code. It follows 301, 302, 303, and 308. It does not follow 307. Maximum 50 hops. Relative `Location` resolves against the previous request URI. 301, 302, and 303 become GET and drop the body. 308 keeps the method and the body. Request headers are copied, so `If-None-Match` survives a 308. History is not asserted.

Default is not to follow. `CanonicalUrlTests` must see the 308.

Spike in phase 0, before any handler work past the index: a 308 from the test client comes back as 308, and `Location` is the relative string the server set. If `httpc` absolutizes `Location` or turns 308 into a success, do not use it. A small client is part of this app's tests. Do not add `gun` unless that client cannot read a `Content-Length` body. Reply with `Content-Length`. Do not chunk a HAL body.

`WriteNMessages` appends through the store, not through HTTP. Expected version any. Type `<<"type">>`. JSON data `<<"{}">>`. JSON metadata `<<"{}">>`. Message ids are random lowercase dashed guids.

The HAL app `rebar.config` does not set `store_factory`. These suites do not use `sql_stream_store_ct_hook`. Root `rebar3 ct` stays on Postgres. Run this app's CT. The first smoke test must show the listener is this app and the store is in-memory. If a request hits Postgres, stop.

Ported groups, one suite per C# class:

`headers`, `stream_metadata`, `conditional_request`, `stream_message`, `stream_navigation`, `options`, `all_stream_message`, `stream_delete`, `all_json_schemas`, `stream_append`, `canonical_url`, `client_error`, `documentation`.

Plus `hal_browser` and `hal_quirks`. Those two are not C# classes. They are this app.

`bad_expected_version` in C# sends `-4` and five random int32 values in `[-2147483648, -5]`. Do not copy the random sample. Send `-4`, `-5`, and `-2147483648`. The contract is: a parsed int32 `=< -4` is 400. An unparseable header is any, not 400. Send `2147483648` in the quirk group and expect 200, not 400.

Canonical rows are generated, not handwritten. Permute `d=f|d=b`, `m=20`, `e=1|e=0`, `p=0`. 24 orders. Drop the one request that already equals the canonical string when `e=1`. `e=0` never equals, because canonical omits `e`. 23 + 23 + 24 + 24 for `/stream`, the same again with `Location` prefixed by `../streams/a-stream`. 188. Do not add the commented uppercase keys.

## Phases

Work in order. Do not start a later phase until the previous phase's tests pass. Postgres, MySQL, MSSQL, SQLite, and in-memory `rebar3 ct` stay green after every phase. Do not run those suites from this app's hook.

### 0. App and listener

- New app `sql_stream_store_hal`. Depend on `sql_stream_store_common`. Test-depend on `sql_stream_store_in_memory`. Cowboy as above. No other hex dep.
- Do not register the app on the root CT hook. Do not add it to `relx`.
- `rebar3 compile` succeeds, the five stores included.
- `start_link` on port `0` returns a port. Two listeners do not share a store. Stopping the listener does not dispose the store. Disposing the store does not stop the listener.
- The 308 spike above. If the client rewrites it, replace the client before phase 1.

### 1. Pipeline and index

Unmatched path is 404 empty. Method not allowed is 405 with `Allowed`. OPTIONS is the CORS table. Accept failures are 406 with the body above. HEAD of `/` is the GET status and headers and an empty body.

Index body and links, including the `./` prefix and curies. This unblocks `client_error` and `options`, except the rows whose URIs are not `/`. Those rows need the other routes to exist as allow-lists even before the handlers do real work. Register every route's allow-list in this phase. A route that is not implemented yet still 405s the methods it will never allow, and 404s a fall-through. `OPTIONS /stream/123` must already return the all-stream-message list.

### 2. Append and delete stream

POST and DELETE `/streams/{id}`. Expected version header. 201 and `Location` only for no-stream. 200 for any and for a missing header. 409 on the store error. 400 on the seven malformed bodies and on `< -3`. 204 and `Content-Length: 0` on delete. Wrong expected version leaves the stream in place.

This unblocks `stream_append` and `stream_delete`.

### 3. Reads, canonical, conditional

All-stream and stream GET. 308 when the query is not canonical, no store call. Navigation links for the theory tables. ETag on the end page and on backwards-from-end. `SSS-HeadPosition` on from `-1`. Stream 404 is a HAL body with ETag `"-1"`. `If-None-Match` after the test client follows 308 is 304.

Embedded messages and the append/delete schemas are produced here even though the ported tests do not assert them. The quirk group will.

This unblocks `canonical_url`, `stream_navigation`, `headers`, and `conditional_request`.

### 4. Messages

Version GET, version DELETE, id DELETE, all-stream message GET. 307 for version `-1`, location digits only, and the test client must not follow it. 204 on both deletes. A missing `/stream/0` still links to `stream/0` with title `@0`. A missing other position uses that position.

This unblocks `stream_message` and `all_stream_message`.

### 5. Metadata

GET 404 with ETag `"-1"` and nulls omitted. GET 200 after POST. POST 200, not 201. 409 does not append a second metadata message. Same links the tests name. Browse is present on GET and absent on POST. The ported tests do not require browse. Emit it anyway.

This unblocks `stream_metadata`.

### 6. Docs and schemas

Copy the twelve files. Byte-compare the four markdown rels the theory names, for `text/markdown`, `text/markdown; charset=utf-8`, and `*/*`. Unknown rel is 404 empty. The six JSON files have no BOM and the draft-07 `$schema`.

This unblocks `documentation` and `all_json_schemas`.

### 7. Browser and quirks

No C# class covers `GET /streams` or the wire details the subset assertions ignore. This phase adds them, in this app, not in the acceptance app.

Browser:

- `GET /streams` on an empty store is 200. Self href is `streams?p=&t=&m=100&c=`. No templated browse link.
- Append two streams through the store, `GET /streams?p=a&t=s&m=10`. Embedded feed hrefs are the encoded ids. Titles are the raw ids.
- `POST /streams` is 405. `Allowed` and `Allow` are `GET,OPTIONS,HEAD`. `OPTIONS /streams` is the CORS response, not 404.
- One `next` link, and its `c` is the page continuation token. The body token is the same value. Self still uses the request token. A page that returns a new token must not link `next` at the token the client just sent.

Quirks:

- Append 409 body has type `WrongExpectedVersionException`, title `Wrong expected version.`, and the detail sentence. `Content-Type` has no charset.
- `SSS-ExpectedVersion: 2147483648` on append is 200, not 400. The header does not parse as int32.
- Metadata POST with `SSS-ExpectedVersion: -4` is 400, same detail as append, and does not write. Append with `-4` is 400. Delete with `-4` is whatever the store returns. Do not reject it in HAL.
- `GET /stream?d=f&p=-1&m=20` is 308 to `stream?d=f&p=0&m=20`. The followed request is 200, not 500.
- `GET /stream/5` on an empty store is 404. Message href is `../stream/5`. Title is `@5`.
- `GET /streams/a-stream/00000000-0000-0000-0000-000000000000` is 404 empty. `DELETE` of that id is 204. Do not add a read-by-id to make the GET work.
- `GET /docs/append` with `Accept: text/markdown, application/schema+json` is 200, markdown bytes. The same request with only `application/schema+json` is 200, JSON bytes, `Content-Type` `application/schema+json`.
- Append of `{}` stays the ported 400. Append of an object with `messageId` and `type` but no `jsonData` is also 400, not 500. `type` `""` is 400.
- Stream id `a/b` links as `streams/a%252fb`. A GET of that URL reads id `a/b`. A stream id of `100%20off` does not round-trip. The second unescape turns it into `100 off`. Assert that corruption. Do not "fix" it. A `%` not followed by two hex digits is 500, type `UriFormatException`.
- Embedded messages on a forwards page of three are position descending.
- `createdUtc` on a message written at a fixed fixture clock is the ISO-8601 form with `Z`.
- Curies on `/stream` has `type` `text/markdown`, `name` `streamStore`, `hreflang` `en`, `templated` true, href `docs/{rel}`.
- Find on `/stream` is templated, href `streams/{streamId}`, title `Find a Stream`.
- `GET /streams/a-stream` with canonical URLs off does not 308. Self is still the canonical query.

`D=f` as a raw query 308s to `d=f`. That row is not in the C# theory. It is in this group.

## Out of scope

The HTTP client is `docs/http-plan.md`, and it is green. Do not change this server from that plan. Still out of scope: the dev server. The HAL browser UI. A path base. Subscriptions over HTTP. WebSocket. CORS on non-OPTIONS responses. A read-by-message-id. A release that listens. Changes to any store, their SQL, the behaviour, or the root factory. Replacing `Allowed` with `Allow`. Capping list `m` at 100. Decoding a stream id only once. Emitting embedded messages in store order. Following 307 in the test client.

## Definition of done

The HAL fixture runs every test `SqlStreamStore.HAL.Tests` compiles. Failures name the C# test they came from. The 188 canonical rows match the generated set, not a hand-trimmed one. `bad_expected_version` covers the int32 floor without random rows. The browser group and the quirk group pass, including the fills in this plan and the bugs it says to keep. A second listener does not see the first listener's streams. Default `rebar3 ct` still runs the Postgres suite, and it still passes. The MySQL, MSSQL, SQLite, and in-memory suites still pass. No store file changed.

## C# files to read before coding a phase

- `src/SqlStreamStore.HAL/SqlStreamStoreHalMiddleware.cs`
- `src/SqlStreamStore.HAL/SqlStreamStoreMiddlewareOptions.cs`
- `src/SqlStreamStore.HAL/ExceptionHandlingMiddleware.cs`
- `src/SqlStreamStore.HAL/AcceptMiddleware.cs`
- `src/SqlStreamStore.HAL/AllowedMethodsMiddleware.cs`
- `src/SqlStreamStore.HAL/ResourceMethods.cs`
- `src/SqlStreamStore.HAL/HttpContextExtensions.cs`
- `src/SqlStreamStore.HAL/QueryStringHelper.cs`
- `src/SqlStreamStore.HAL/QueryCollectionExtensions.cs`
- `src/SqlStreamStore.HAL/Links.cs`
- `src/SqlStreamStore.HAL/LinksExtensions.cs`
- `src/SqlStreamStore.HAL/ETag.cs`
- `src/SqlStreamStore.HAL/PageExtensions.cs`
- `src/SqlStreamStore.HAL/HalJsonResponse.cs`
- `src/SqlStreamStore.HAL/StreamMessageHALResponse.cs`
- `src/SqlStreamStore.Http.Common/Constants.cs`
- `src/SqlStreamStore.Http.Common/LinkFormatter.cs`
- `src/SqlStreamStore.Http.Common/EncodedStreamId.cs`
- `src/SqlStreamStore.HAL/Index/IndexResource.cs`
- `src/SqlStreamStore.HAL/AllStream/AllStreamResource.cs`
- `src/SqlStreamStore.HAL/AllStream/ReadAllStreamOperation.cs`
- `src/SqlStreamStore.HAL/AllStream/AllStreamLinkExtensions.cs`
- `src/SqlStreamStore.HAL/AllStreamMessage/AllStreamMessageResource.cs`
- `src/SqlStreamStore.HAL/Streams/StreamResource.cs`
- `src/SqlStreamStore.HAL/Streams/AppendStreamOperation.cs`
- `src/SqlStreamStore.HAL/Streams/ReadStreamOperation.cs`
- `src/SqlStreamStore.HAL/Streams/StreamsLinkExtensions.cs`
- `src/SqlStreamStore.HAL/StreamMessage/StreamMessageMiddleware.cs`
- `src/SqlStreamStore.HAL/StreamMessage/StreamMessageResource.cs`
- `src/SqlStreamStore.HAL/StreamMessage/StreamMessageLinkExtensions.cs`
- `src/SqlStreamStore.HAL/StreamMetadata/StreamMetadataResource.cs`
- `src/SqlStreamStore.HAL/StreamMetadata/SetStreamMetadataOperation.cs`
- `src/SqlStreamStore.HAL/StreamBrowser/StreamBrowserResource.cs`
- `src/SqlStreamStore.HAL/StreamBrowser/ListStreamsOperation.cs`
- `src/SqlStreamStore.HAL/StreamBrowser/StreamBrowserLinkExtensions.cs`
- `src/SqlStreamStore.HAL/Docs/DocsResource.cs`
- `src/SqlStreamStore.HAL/Docs/DocsMiddleware.cs`
- `src/SqlStreamStore.HAL/SchemaSet.cs`
- `src/SqlStreamStore/Streams/ErrorMessages.cs`
- `src/SqlStreamStore/Infrastructure/StreamStoreBase.cs`
- `src/SqlStreamStore/Infrastructure/ReadonlyStreamStoreBase.cs`
- `tests/SqlStreamStore.HAL.Tests/SqlStreamStoreHalMiddlewareFixture.cs`
- `tests/SqlStreamStore.HAL.Tests/RedirectingHandler.cs`
- `tests/SqlStreamStore.HAL.Tests/` the class for the phase

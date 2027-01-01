# SQL Stream Store

Erlang port of [SQL Stream Store](https://github.com/SQLStreamStore/SQLStreamStore).

A stream store library for Erlang. It targets SQL implementations and is used to build event-sourced applications. Depend on the store for the database you need. The others are not pulled in.

The original .NET libraries are no longer actively maintained. This port follows that API, the SQL scripts, and the acceptance tests.

| Application | What it is |
| --- | --- |
| [sql_stream_store_common](apps/sql_stream_store_common/README.md) | Behaviour, records, and the calls you make on a store handle. Every other application depends on this. |
| [sql_stream_store_postgres](apps/sql_stream_store_postgres/README.md) | PostgreSQL |
| [sql_stream_store_mysql](apps/sql_stream_store_mysql/README.md) | MySQL |
| [sql_stream_store_mssql](apps/sql_stream_store_mssql/README.md) | Microsoft SQL Server |
| [sql_stream_store_sqlite](apps/sql_stream_store_sqlite/README.md) | SQLite |
| [sql_stream_store_in_memory](apps/sql_stream_store_in_memory/README.md) | In-memory store, for tests |
| [sql_stream_store_http](apps/sql_stream_store_http/README.md) | HTTP client for a HAL server |
| [sql_stream_store_hal](apps/sql_stream_store_hal/README.md) | HAL HTTP server in front of a store |
| [sql_stream_store_acceptance](apps/sql_stream_store_acceptance/README.md) | Shared acceptance tests. Not a library to depend on. |

These applications are separate Hex packages. Until they are published, depend on this repository and the application name in the table.

# Design considerations

Same rules as the [original library](https://github.com/SQLStreamStore/SQLStreamStore):

- The SQL stores are the product. The in-memory store is for tests. HTTP and HAL are optional.
- Subscriptions are eventually consistent. They poll.
- The API follows the C# library. That library was influenced by [EventStore](https://eventstore.org/) and is not compatible with it.
- Event data and metadata are JSON binaries. There is no other payload type.
- One append is one transaction. The stream is the consistency boundary. There is no transaction that spans streams.

# Building

```
rebar3 compile
rebar3 ct
```

`rebar3 ct` runs each store's suite with that store's factory. PostgreSQL, MySQL, and SQL Server need Docker. SQLite and in-memory do not.

The cross-store check is separate:

```
rebar3 as identity ct --dir identity_test --suite cross_store_identity_SUITE
```

`script/ci` runs the EUnit tests, `rebar3 ct`, that cross-store check, and the HTTP and HAL suites. GitHub runs that script on a push or a pull request to `main`. A change that only updates a version runs that application's suite. The shared acceptance cases are called from the store suite, so they run with it. A common or acceptance version runs every store that compiles those cases.

# Publishing

Publish from the application directory. `rebar3 hex publish --app` at this root uses the umbrella lock, and that lock lists every driver. `sql_stream_store_common` would then depend on MySQL, PostgreSQL, SQLite, and Cowboy.

`sql_stream_store_common` goes first. The other packages depend on it. `sql_stream_store_acceptance` is not a package.

```
script/hex-build sql_stream_store_common --unpack
script/hex-publish sql_stream_store_common
script/hex-publish sql_stream_store_postgres
```

`hex-build` writes the tarball under that application's `_build` directory. `--unpack` leaves the files there so the requirements can be checked before publishing.

That publishes the package, not the docs. edoc cannot read the markdown backticks in the module comments, so `rebar3 hex publish` fails while generating documentation. The docs config is in each application's `rebar.config` for when those comments are accepted.

# Upgrades

1.1.0 is the boot version. It has no `.appup`. A node on 1.0.0 cannot relup to it. Restart onto 1.1.0.

`sql_stream_store_hal` 1.2.0 upgrades from 1.1.0, and from unpublished 1.1.1, by `{restart_application, sql_stream_store_hal}`. Cowboy 2.23 pulls Ranch 2.5. Ranch 1.8 to Ranch 2 cannot be upgraded live, and a 1.1.0 `sql_stream_store_hal_clear` connection inside `sys:handle_system_msg` has no `passive_tag`. After the application restart, call `sql_stream_store_hal:start_link/2` again. A node restart onto 1.2.0 is also enough. `sql_stream_store_http` 1.2.0 changes no client module and does not depend on Cowboy. See [CHANGELOG](CHANGELOG.md).

Every later version of a changed application must ship an `.appup` in `src/`, beside the `.app.src`. Bumping `vsn` does not create a relup. `systools:make_relup` fails when the version moved and the file is missing. Publish the file with the package. The consumer rebuilds the release. They do not write the instructions.

Give that application an upgrade and a downgrade from each of its published versions since 1.1.0. Not from 1.0.0. An unchanged application keeps its version.

`{update, Callback}` for a changed `gen_server`. That suspends the children whose `modules` list names it, loads, and resumes. It does not call `code_change/3`. `{load_module, Mod}` for every other changed module, including supervisors and `sql_stream_store_hal_clear`. Do not `{update, Sup}` a supervisor. The release handler then asks a suspended supervisor for its children and the relup fails. If `init/1` changed the child spec, use `{update, Sup, supervisor}`.

Update a callback only when that module changed:

- `sql_stream_store_postgres_store`
- `sql_stream_store_mysql_store`
- `sql_stream_store_mssql_store`
- `sql_stream_store_sqlite_store`
- `sql_stream_store_in_memory_store`
- `sql_stream_store_in_memory_notifier`
- `sql_stream_store_http_store`
- `sql_stream_store_http_fanout`
- `sql_stream_store_subscription`
- `sql_stream_store_notifier`
- `sql_stream_store_hal_listener`

The purge is brutal. A process that is not that child, or that is still inside a module that was only loaded, is killed. Keep long-lived work in those callbacks. Continuations stay `{Module, Function, Args}`. `sql_stream_store_hal_clear` must answer `{system, From, Request}` while it holds the socket, then tail-call `cowboy_http:init/6`.

A state change is `{update, Mod, {advanced, Extra}}` and a real `code_change/3`. The stubs already in some modules do not run for `{update, Mod}`.

A common appup cannot name a store module. If `sql_stream_store_common` changes, a store in another application can still be inside that module. Suspend those store callbacks in the same relup before the common modules load, or the purge kills them.

```erlang
%% src/sql_stream_store_common.appup
{"1.2.0",
 [{"1.1.0", [
     {update, sql_stream_store_subscription},
     {load_module, sql_stream_store}
 ]}],
 [{"1.1.0", [
     {update, sql_stream_store_subscription},
     {load_module, sql_stream_store}
 ]}]
}.
```

# Licence

Licensed under [MIT](LICENSE). The original library is MIT as well.

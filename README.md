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

# Licence

Licensed under [MIT](LICENSE). The original library is MIT as well.

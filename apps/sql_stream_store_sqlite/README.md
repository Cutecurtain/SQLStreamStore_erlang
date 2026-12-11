# sql_stream_store_sqlite

SQLite store. One file, one connection owned by the store process. Pass a file path. Do not pass `:memory:` or a `mode=memory` URI.

Corresponds to `SqlStreamStore.Sqlite`. The original README still lists SQLite as unfinished. This port implements that store.

## Depend

```erlang
{deps, [
    {sql_stream_store_sqlite, "0.0.1"}
]}.
```

That pulls `sql_stream_store_common` and `esqlite`. It does not pull Postgres, MySQL, or SQL Server. The package is not on Hex yet. Until it is, depend on this repository.

## Usage

`path` is a string, the kind `esqlite3:open/1` accepts. A binary is rejected. `get_utc_now` is required and must return microseconds.

After open, the store sets `foreign_keys`, `journal_mode = WAL`, and `busy_timeout = 30000`. It does not retry `SQLITE_BUSY`.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_sqlite),

{ok, Pid} = sql_stream_store_sqlite_store:start(#{
    path => "/var/lib/events/store.sqlite",
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_sqlite_store, Pid).
```

Omit `disable_deletion_tracking`, or set it to `false`, to keep deletion tracking on.

Append, read, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md).

`create_schema_if_not_exists/1` installs `priv/Tables.sql`. A second call does not fail. `dispose/1` closes the connection. It does not delete the file.

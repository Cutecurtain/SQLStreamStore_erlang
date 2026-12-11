# sql_stream_store_mysql

MySQL store. The procedures own append, expected version, idempotency, delete, and read. This application binds parameters and maps errors.

Corresponds to `SqlStreamStore.MySql`. Tested against MySQL 5.6, which is what the original library uses.

## Depend

```erlang
{deps, [
    {sql_stream_store_mysql, "0.0.1"}
]}.
```

That pulls `sql_stream_store_common` and [mysql-otp](https://github.com/mysql-otp/mysql-otp) (`mysql`). It does not pull Postgres, SQL Server, or SQLite. The package is not on Hex yet. Until it is, depend on this repository.

## Usage

The database must already exist. `connect` is called for each operation and must return `{ok, Conn}` from `mysql:start_link/1`. The store stops that connection.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_mysql),

Connect = fun() ->
    mysql:start_link([
        {host, "127.0.0.1"},
        {port, 3306},
        {user, "root"},
        {password, "secret"},
        {database, "events"}
    ])
end,

{ok, Pid} = sql_stream_store_mysql_store:start(#{
    connect => Connect,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_mysql_store, Pid).
```

There is no schema name. The procedures live in the database you connect to. `get_utc_now` must return microseconds. Omit `disable_deletion_tracking`, or set it to `false`, to keep deletion tracking on.

A deadlock on append is retried when `append_deadlock_retry_attempts` is set. The default is `0`. The original fixture uses `25`.

Append, read, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md).

`create_schema_if_not_exists/1` installs the scripts in `priv/`. `drop_all/1` removes the store objects. It does not drop the database.

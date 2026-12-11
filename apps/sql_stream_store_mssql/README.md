# sql_stream_store_mssql

Microsoft SQL Server store. This is the V3 schema from `SqlStreamStore.MsSql`, not the obsolete V2 store.

The scripts own append, expected version, idempotency, delete, and read. This application binds parameters and maps errors. It uses OTP `odbc`, not a Hex driver. The machine needs ODBC Driver 18 for SQL Server.

## Depend

```erlang
{deps, [
    {sql_stream_store_mssql, "1.0.0"}
]}.
```

That pulls `sql_stream_store_common`. It does not pull Postgres, MySQL, or SQLite. The package is not on Hex yet. Until it is, depend on this repository.

## Usage

The database must already exist. `connect` is called for each operation. Return `{ok, Conn}` from `odbc:connect/2`. The store disconnects that reference. `Encrypt=no` matches this port: no certificate is installed, and Driver 18 encrypts by default.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_mssql),

Connect = fun() ->
    odbc:connect(
        "Driver={ODBC Driver 18 for SQL Server};"
        "Server=127.0.0.1,1433;Uid=sa;Pwd={password};"
        "Database=events;Encrypt=no",
        []
    )
end,

{ok, Pid} = sql_stream_store_mssql_store:start(#{
    connect => Connect,
    schema => <<"dbo">>,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_mssql_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_mssql_store, Pid).
```

`schema` defaults to `dbo`. `get_utc_now` must return microseconds. Omit `disable_deletion_tracking`, or set it to `false`, to keep deletion tracking on.

Append, read, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md).

`create_schema_if_not_exists/1` installs the V3 scripts in `priv/`. `get_schema_creation_script/1` returns that script. `check_schema/1` reads the extended property. `drop_all/1` removes the store objects in that schema. It does not drop the database.

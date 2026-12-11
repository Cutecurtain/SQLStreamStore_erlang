# sql_stream_store_postgres

PostgreSQL store. The SQL functions own append, expected version, idempotency, delete, read, and scavenge. This application binds parameters and maps errors.

Corresponds to `SqlStreamStore.Postgres`.

## Depend

```erlang
{deps, [
    {sql_stream_store_postgres, "0.0.1"}
]}.
```

That pulls `sql_stream_store_common` and `epgsql`. It does not pull MySQL, SQL Server, or SQLite. The package is not on Hex yet. Until it is, depend on this repository.

## Usage

The database must already exist. `connect` is called for each operation and must return `{ok, Conn}` from `epgsql:connect/1`. The store closes that connection.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_postgres),

Connect = fun() ->
    epgsql:connect(#{
        host => "127.0.0.1",
        username => "postgres",
        database => "events",
        port => 5432
    })
end,

{ok, Pid} = sql_stream_store_postgres_store:start(#{
    connect => Connect,
    schema => <<"dbo">>,
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
ok = sql_stream_store_postgres_store:create_schema_if_not_exists(Pid),
Store = sql_stream_store:store(sql_stream_store_postgres_store, Pid).
```

`schema` defaults to `dbo`. `get_utc_now` must return microseconds. Omit `disable_deletion_tracking`, or set it to `false`, to keep deletion tracking on. `scavenge_asynchronously` defaults to `true`.

Append, read, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md).

`create_schema_if_not_exists/1` installs the scripts in `priv/`. `get_schema_creation_script/1` returns that script. `check_schema/1` reads the schema version back. `drop_all/1` removes the store objects in that schema. It does not drop the database.

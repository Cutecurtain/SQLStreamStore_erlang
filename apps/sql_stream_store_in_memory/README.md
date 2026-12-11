# sql_stream_store_in_memory

In-memory store. No file, no schema, no connection. Use it in tests. Do not use it as the store you deploy.

Corresponds to the in-memory store shipped inside the `SqlStreamStore` package.

## Depend

```erlang
{deps, [
    {sql_stream_store_in_memory, "0.0.1"}
]}.
```

That pulls `sql_stream_store_common` and nothing else. The package is not on Hex yet. Until it is, depend on this repository.

## Usage

`get_utc_now` is required and must return microseconds. A new pid is a new store. Nothing is shared between them.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_in_memory),

{ok, Pid} = sql_stream_store_in_memory_store:start(#{
    get_utc_now => fun() -> erlang:system_time(microsecond) end
}),
Store = sql_stream_store:store(sql_stream_store_in_memory_store, Pid).
```

There is no schema to create. Deletion tracking is not supported. Do not pass `disable_deletion_tracking`.

Append, read, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md). `dispose/1` drops subscriptions and rejects later calls. The messages are gone with the process.

# sql_stream_store_http

HTTP client for a [HAL](../sql_stream_store_hal/README.md) server. It speaks the same store API as the SQL applications. It does not open a database, and starting the application does not open a socket.

Corresponds to `SqlStreamStore.HttpClient`.

## Depend

```erlang
{deps, [
    {sql_stream_store_http, "1.0.0"}
]}.
```

That pulls `sql_stream_store_common`. The client speaks HTTP with `gen_tcp`. It does not start Cowboy and does not depend on Cowboy. Cowboy stays in the HAL application.

## Usage

`base_address` must be a binary and must end with `/`. A missing slash is `badarg` before any request.

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

application:ensure_all_started(sql_stream_store_http),

{ok, Pid} = sql_stream_store_http_store:start_link(#{
    base_address => <<"http://127.0.0.1:2113/">>
}),
Store = sql_stream_store:store(sql_stream_store_http_store, Pid).
```

Append, read, subscribe, and dispose go through `sql_stream_store`. See [sql_stream_store_common](../sql_stream_store_common/README.md).

Reads use `application/hal+json`. A message body is loaded from the message link when prefetch is false. Subscriptions poll the server. They are not push from the store behind it.

`dispose/1` drops subscriptions and stops this client. It does not stop the server, and it does not dispose the store the server is using.

# sql_stream_store_hal

HAL HTTP server in front of a store you already started. Starting the application does not bind a port. `start_link/2` does.

Corresponds to `SqlStreamStore.HAL`. Pair it with [sql_stream_store_http](../sql_stream_store_http/README.md) or any client that speaks that API.

## Depend

```erlang
{deps, [
    {sql_stream_store_hal, "1.0.0"},
    {sql_stream_store_postgres, "1.0.0"}
]}.
```

HAL pulls `sql_stream_store_common` and Cowboy. It requires Cowboy `~> 2.21` and Cowlib `~> 2.22`. It does not pull a database driver. Depend on the store you want behind it as well.

1.2.0 upgrades from 1.1.0 by restarting this application. Starting the application does not bind a port. After the restart, call `start_link/2` again. See [CHANGELOG](../../CHANGELOG.md).

## Usage

```erlang
{ok, Listener} = sql_stream_store_hal:start_link(Store, #{port => 2113}),
Port = sql_stream_store_hal:port(Listener).
```

`Store` is a `{store, Module, Pid}` handle from one of the store applications. `port` defaults to `0`, which asks the OS for a free port. `use_canonical_urls` defaults to `true`.

`sql_stream_store_hal:stop/1` closes that listener. It does not dispose the store. Dispose the store yourself when you are done with it.

The routes, link relations, and JSON shapes follow the original HAL server, including the quirks that server has. Do not treat a difference from a clean HTTP API as a bug until you have checked the C# server.

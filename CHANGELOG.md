# Changelog

## sql_stream_store_hal 1.2.0

`sql_stream_store_hal` is 1.2.0. 1.1.1 is on main and was not tagged
and was not published. The upgrade paths are from 1.1.0 and from 1.1.1.

1.2.0 is tagged `v1.2.0` and was published to Hex on 2027-01-02.
Release: https://github.com/Cutecurtain/SQLStreamStore_erlang/releases/tag/v1.2.0

### Dependencies

- Cowboy `~> 2.21` and Cowlib `~> 2.22`. The previous requirement had
  no upper bound.
- Cowboy 2.23.0 pulls Ranch 2.5.0. 1.1.0 ran Cowboy 2.12.0 and Ranch
  1.8.0.

### Upgrade

The upgrade from 1.1.0, and from unpublished 1.1.1, **restarts**
`sql_stream_store_hal`. `{restart_application, sql_stream_store_hal}`
is the `.appup` instruction. There is no `code_change` on
`sql_stream_store_hal_clear`.

A live `load_module` of `sql_stream_store_hal_clear` is not safe.
On 1.1.0 that process state has no `passive_tag`. A connection inside
`sys:handle_system_msg` resumes into the new `wait/2` and crashes with
`badmatch`. Adding `code_change` for that map would still leave Ranch
1.8 listeners, Cowboy, and a connection already inside `cowboy_http`
on the old major.

Ranch 1.8 to Ranch 2 is a major change of the listener and of the
transport messages. Restart the application. Starting
`sql_stream_store_hal` does not bind a port. After the restart, call
`sql_stream_store_hal:start_link/2` again for each listener.

A live relup from tagged 1.1.0 also cannot upgrade Cowlib or Cowboy:
those packages ship no `.appup`. Ranch 2.5 `.appup` does not cover
Ranch 1.8. A node restart onto 1.2.0 is the upgrade from 1.1.0.

## sql_stream_store_http 1.2.0

`sql_stream_store_http` is 1.2.0. 1.1.1 is on main and was not tagged
and was not published. The upgrade paths are from 1.1.0 and from 1.1.1.

1.2.0 is tagged `v1.2.0` and was published to Hex on 2027-01-02.
Release: https://github.com/Cutecurtain/SQLStreamStore_erlang/releases/tag/v1.2.0

The client speaks HTTP with `gen_tcp`. It does not start Cowboy and
does not depend on Cowboy. Cowboy stays in `sql_stream_store_hal`.

No HTTP client module changed. `.appup` from 1.1.0 and from 1.1.1
loads no module.

## 1.1.0

Boot version for the published packages. No `.appup`. Restart onto
1.1.0.

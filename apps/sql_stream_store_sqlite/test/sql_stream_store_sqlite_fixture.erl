%%%-------------------------------------------------------------------
%% @doc SQLite test fixture.
%%
%% One real temp file per `start/0`. Not `:memory:`, not a named
%% in-memory URI, not Docker. `esqlite3:open/1` runs in the calling
%% process. The first Prepare installs `Tables.sql` and does not delete.
%% A second exec of that script must not fail.
%%
%% After every open, not as part of Tables.sql:
%% `PRAGMA foreign_keys = true`, `PRAGMA journal_mode = WAL`, and
%% `PRAGMA busy_timeout = 30000`. The driver sets a 2 second busy
%% timeout inside `sqlite3_open`. The pragma replaces it. This module
%% does not retry `SQLITE_BUSY`.
%%
%% The clock fun is read on each operation, so `set_utc_now` is visible
%% after the store starts. Smoke and the spike keep the caller
%% connection. The store opens its own.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite_fixture).

-export([start/0, stop/1, open_connection/1, configure_connection/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    case application:ensure_all_started(esqlite) of
        {ok, _} ->
            _ = application:ensure_all_started(crypto),
            start_1();
        {error, Reason} ->
            {error, {esqlite, Reason}}
    end.

start_1() ->
    case temp_file() of
        {ok, Path} ->
            open_file(Path);
        {error, {temp_dir_not_writable, Dir, Reason}} ->
            %% The plan stops here. Do not fall back to an in-memory database.
            {error, {temp_dir_not_writable, Dir, Reason}};
        {error, Reason} ->
            {error, Reason}
    end.

%% `esqlite3:open/1` takes a latin1 string. A binary is `invalid_filename`.
%% `sqlite3_open` runs in this process. Do not pass `:memory:` or a
%% `mode=memory` URI.
open_file(Path) ->
    case memory_path(Path) of
        true ->
            _ = file:delete(Path),
            {error, in_memory_database};
        false ->
            case esqlite3:open(Path) of
                {ok, Connection} ->
                    case filelib:is_regular(Path) of
                        true ->
                            finish_open(Connection, Path);
                        false ->
                            _ = esqlite3:close(Connection),
                            _ = file:delete(Path),
                            {error, {not_a_file, Path}}
                    end;
                {error, Reason} ->
                    _ = file:delete(Path),
                    {error, Reason}
            end
    end.

%% Open another connection to an existing file. Latin1 string, not a
%% binary. No shared cache. Not `:memory:` and not `mode=memory`.
%% The caller closes the connection. This does not delete the file.
-spec open_connection(string()) -> {ok, term()} | {error, term()}.
open_connection(Path) when is_list(Path) ->
    case memory_path(Path) of
        true ->
            {error, in_memory_database};
        false ->
            case esqlite3:open(Path) of
                {ok, Connection} ->
                    case configure_connection(Connection) of
                        ok ->
                            {ok, Connection};
                        {error, Reason} ->
                            _ = esqlite3:close(Connection),
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end
    end.

%% Connection setup from `OpenConnection`. Not a Tables.sql edit.
%% `PRAGMA busy_timeout = 30000` overrides the driver's 2 second default.
-spec configure_connection(term()) -> ok | {error, term()}.
configure_connection(Connection) ->
    esqlite3:exec(
        Connection,
        "PRAGMA foreign_keys = true; "
        "PRAGMA journal_mode = WAL; "
        "PRAGMA busy_timeout = 30000;"
    ).

finish_open(Connection, Path) ->
    case configure_connection(Connection) of
        ok ->
            start_store(Connection, Path);
        {error, Reason} ->
            _ = esqlite3:close(Connection),
            _ = delete_sidecars(Path),
            _ = file:delete(Path),
            {error, Reason}
    end.

%% First Prepare: create the schema, do not delete. The caller connection
%% stays open for smoke and the spike. The store opens a second connection
%% to the same file.
start_store(Connection, Path) ->
    Tracking = atomics:new(1, [{signed, true}]),
    atomics:put(Tracking, 1, 0),
    Clock = ets:new(sql_stream_store_sqlite_clock, [set, public]),
    ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
    GetUtcNow = fun() ->
        [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
        Fun()
    end,
    case sql_stream_store_sqlite_store:start(#{
        path => Path,
        get_utc_now => GetUtcNow,
        disable_deletion_tracking => Tracking
    }) of
        {ok, Pid} ->
            case sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid) of
                ok ->
                    {ok, caller_map(Connection, Path, Pid, GetUtcNow, Clock, Tracking)};
                {error, Reason} ->
                    _ = try sql_stream_store_sqlite_store:dispose(Pid) catch _:_ -> ok end,
                    _ = esqlite3:close(Connection),
                    _ = ets:delete(Clock),
                    _ = delete_sidecars(Path),
                    _ = file:delete(Path),
                    {error, Reason}
            end;
        {error, Reason} ->
            _ = esqlite3:close(Connection),
            _ = ets:delete(Clock),
            _ = delete_sidecars(Path),
            _ = file:delete(Path),
            {error, Reason}
    end.

caller_map(Connection, Path, Pid, GetUtcNow, Clock, Tracking) ->
    #{
        fixture => sql_stream_store_sqlite_fixture,
        connection => Connection,
        path => Path,
        store => sql_stream_store:store(sql_stream_store_sqlite_store, Pid),
        get_utc_now => GetUtcNow,
        set_utc_now => fun(Fun) when is_function(Fun, 0) ->
            true = ets:insert(Clock, {utc_now, Fun}),
            ok
        end,
        min_position => 0,
        max_subscription_count => 100,
        disable_deletion_tracking => false,
        set_disable_deletion_tracking => fun(true) ->
                atomics:put(Tracking, 1, 1);
            (false) ->
                atomics:put(Tracking, 1, 0)
        end,
        clock => Clock,
        deletion_tracking => Tracking
    }.

-spec stop(map()) -> ok.
stop(#{fixture := sql_stream_store_sqlite_fixture,
       connection := Connection,
       path := Path} = Fixture) ->
    _ = dispose_store(maps:get(store, Fixture, undefined)),
    _ = delete_clock(Fixture),
    ok = esqlite3:close(Connection),
    ok = file:delete(Path),
    ok = delete_sidecars(Path),
    ok.

dispose_store({store, _, Pid}) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            try sql_stream_store_sqlite_store:dispose(Pid) catch _:_ -> ok end;
        false ->
            ok
    end;
dispose_store(_) ->
    ok.

delete_clock(#{clock := Clock}) ->
    try ets:delete(Clock) catch _:_ -> ok end,
    ok;
delete_clock(_) ->
    ok.

delete_sidecars(Path) ->
    ok = delete_if_exists(Path ++ "-wal"),
    ok = delete_if_exists(Path ++ "-shm"),
    ok.

delete_if_exists(Path) ->
    case file:delete(Path) of
        ok ->
            ok;
        {error, enoent} ->
            ok;
        {error, Reason} ->
            {error, {Path, Reason}}
    end.

temp_file() ->
    Dir = temp_dir(),
    case writable_dir(Dir) of
        ok ->
            Path = filename:join(Dir, unique_name()),
            case file:open(Path, [write, exclusive]) of
                {ok, Fd} ->
                    ok = file:close(Fd),
                    {ok, Path};
                {error, Reason} ->
                    {error, {temp_dir_not_writable, Dir, Reason}}
            end;
        {error, Reason} ->
            {error, {temp_dir_not_writable, Dir, Reason}}
    end.

temp_dir() ->
    case os:getenv("TMPDIR") of
        false ->
            "/tmp";
        "" ->
            "/tmp";
        Dir ->
            Dir
    end.

writable_dir(Dir) ->
    case filelib:is_dir(Dir) of
        false ->
            {error, enotdir};
        true ->
            Probe = filename:join(Dir, unique_name()),
            case file:write_file(Probe, <<>>) of
                ok ->
                    case file:delete(Probe) of
                        ok ->
                            ok;
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end
    end.

unique_name() ->
    N = erlang:unique_integer([positive, monotonic]),
    lists:flatten(io_lib:format("sss-sqlite-~s-~b.db", [os:getpid(), N])).

memory_path(Path) ->
    Lower = string:lowercase(Path),
    Lower =:= ":memory:" orelse
        string:find(Lower, "mode=memory") =/= nomatch orelse
        string:find(Lower, ":memory:") =/= nomatch.

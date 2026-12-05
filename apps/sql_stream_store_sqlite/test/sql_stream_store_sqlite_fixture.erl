%%%-------------------------------------------------------------------
%% @doc SQLite test fixture.
%%
%% One real temp file per `start/0`. Not `:memory:`, not a named
%% in-memory URI, not Docker. `esqlite3:open/1` runs in the calling
%% process. Schema is not installed.
%%
%% After every open, not as part of Tables.sql:
%% `PRAGMA foreign_keys = true`, `PRAGMA journal_mode = WAL`, and
%% `PRAGMA busy_timeout = 30000`. The driver sets a 2 second busy
%% timeout inside `sqlite3_open`. The pragma replaces it. This module
%% does not retry `SQLITE_BUSY`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite_fixture).

-export([start/0, stop/1, open_connection/1, configure_connection/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    case application:ensure_all_started(esqlite) of
        {ok, _} ->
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
            {ok, #{
                fixture => sql_stream_store_sqlite_fixture,
                connection => Connection,
                path => Path
            }};
        {error, Reason} ->
            _ = esqlite3:close(Connection),
            _ = delete_sidecars(Path),
            _ = file:delete(Path),
            {error, Reason}
    end.

-spec stop(map()) -> ok.
stop(#{fixture := sql_stream_store_sqlite_fixture,
       connection := Connection,
       path := Path}) ->
    ok = esqlite3:close(Connection),
    ok = file:delete(Path),
    ok = delete_sidecars(Path),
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

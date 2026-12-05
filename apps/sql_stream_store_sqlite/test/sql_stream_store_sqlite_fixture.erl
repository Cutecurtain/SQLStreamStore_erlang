%%%-------------------------------------------------------------------
%% @doc SQLite test fixture.
%%
%% One real temp file per `start/0`. Not `:memory:`, not a named
%% in-memory URI, not Docker. `esqlite3:open/1` runs in the calling
%% process. Schema is not installed.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite_fixture).

-export([start/0, stop/1]).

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
                            {ok, #{
                                fixture => sql_stream_store_sqlite_fixture,
                                connection => Connection,
                                path => Path
                            }};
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

-spec stop(map()) -> ok.
stop(#{fixture := sql_stream_store_sqlite_fixture,
       connection := Connection,
       path := Path}) ->
    ok = esqlite3:close(Connection),
    ok = file:delete(Path),
    ok.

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

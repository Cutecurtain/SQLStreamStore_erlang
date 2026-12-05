-module(sqlite_smoke_SUITE).

-export([suite/0, all/0, select_one/1]).

suite() ->
    %% No container. A file open and SELECT 1.
    [{timetrap, {seconds, 30}}].

all() ->
    [select_one].

%% Create one temp file, open it, SELECT 1.
%% The factory in Config must be this app's fixture, not Postgres.
select_one(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_sqlite_fixture, start, []} = Factory,
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    Path = maps:get(path, Fixture),
    try
        sql_stream_store_sqlite_fixture = maps:get(fixture, Fixture),
        true = filelib:is_regular(Path),
        nomatch = string:find(Path, ":memory:"),
        nomatch = string:find(Path, "mode=memory"),
        ct:pal("sqlite fixture path=~s", [Path]),
        Conn = maps:get(connection, Fixture),
        [[1]] = esqlite3:q(Conn, "SELECT 1")
    after
        ok = sql_stream_store_sqlite_fixture:stop(Fixture)
    end,
    false = filelib:is_file(Path).

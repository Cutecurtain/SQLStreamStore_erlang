-module(mysql_smoke_SUITE).

-export([suite/0, all/0, select_one/1]).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [select_one].

%% Start the container, create one database, SELECT 1.
%% The factory in Config must be this app's fixture, not Postgres.
select_one(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_mysql_fixture, start, []} = Factory,
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    try
        sql_stream_store_mysql_fixture = maps:get(fixture, Fixture),
        Database = maps:get(database, Fixture),
        match = re:run(Database, "^test_[0-9a-f]{32}$", [{capture, none}]),
        ct:pal("mysql fixture database=~s", [Database]),
        Conn = maps:get(connection, Fixture),
        {ok, _Columns, [[1]]} = mysql:query(Conn, "SELECT 1")
    after
        ok = sql_stream_store_mysql_fixture:stop(Fixture)
    end.

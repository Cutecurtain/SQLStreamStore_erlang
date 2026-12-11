-module(mssql_smoke_SUITE).

%% OTP 29 deprecates the whole odbc module. The plan requires it.
-compile({nowarn_deprecated_function, [{odbc, sql_query, 2}]}).

-export([suite/0, all/0, select_one/1]).

suite() ->
    %% Image pull plus SQL Server boot. The run removes the container.
    [{timetrap, {minutes, 30}}].

all() ->
    [select_one].

%% Start the container, create one database, SELECT 1.
%% The factory in Config must be this app's fixture, not Postgres.
select_one(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_mssql_fixture, start, []} = Factory,
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    try
        sql_stream_store_mssql_fixture = maps:get(fixture, Fixture),
        Database = maps:get(database, Fixture),
        match = re:run(Database, "^sss-v3-[0-9a-f]{32}$", [{capture, none}]),
        ct:pal("mssql fixture database=~s", [Database]),
        ct:pal("connection_string=~s", [maps:get(connection_string, Fixture)]),
        Conn = maps:get(connection, Fixture),
        {selected, _Columns, [{1}]} = odbc:sql_query(Conn, "SELECT 1")
    after
        ok = sql_stream_store_mssql_fixture:stop(Fixture)
    end.

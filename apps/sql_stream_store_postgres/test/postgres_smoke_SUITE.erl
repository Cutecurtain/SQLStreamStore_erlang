-module(postgres_smoke_SUITE).

-export([suite/0, all/0, select_one/1, schema_script_substitutes_placeholder/1]).

suite() ->
    [
        {timetrap, {minutes, 5}},
        {ct_hooks, [{sql_stream_store_ct_hook, [
            {store_factory, {sql_stream_store_postgres_fixture, start, []}}
        ]}]}
    ].

all() ->
    [select_one, schema_script_substitutes_placeholder].

select_one(Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    try
        Conn = maps:get(connection, Fixture),
        {ok, _Columns, [{1}]} = epgsql:equery(Conn, "SELECT 1", [])
    after
        ok = sql_stream_store_postgres_fixture:stop(Fixture)
    end.

schema_script_substitutes_placeholder(_Config) ->
    PrivDir = code:priv_dir(sql_stream_store_postgres),
    {ok, Script} = sql_stream_store_scripts:create_schema(PrivDir, <<"dbo">>),
    nomatch = binary:match(Script, <<"__schema__">>),
    {_, _} = binary:match(Script, <<"dbo.streams">>),
    {_, _} = binary:match(Script, <<"dbo.new_stream_message">>),
    ok.

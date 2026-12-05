-module(lifecycle_SUITE).

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    'When_dispose_and_read_then_should_throw'/1,
    'Can_dispose_more_than_once'/1
]).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    sql_stream_store_acceptance_lifecycle:all().

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_postgres_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_dispose_and_read_then_should_throw'(Config) ->
    sql_stream_store_acceptance_lifecycle:'When_dispose_and_read_then_should_throw'(Config).

'Can_dispose_more_than_once'(Config) ->
    sql_stream_store_acceptance_lifecycle:'Can_dispose_more_than_once'(Config).

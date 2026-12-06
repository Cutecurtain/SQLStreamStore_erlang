-module(in_memory_list_streams_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_list_streams__stream'/1,
    'Can_list_streams__slash'/1,
    'Can_list_streams__percent'/1,
    'Can_list_streams_starting_with__stream'/1,
    'Can_list_streams_starting_with__slash'/1,
    'Can_list_streams_starting_with__percent'/1,
    'Can_list_streams_ending_with__stream'/1,
    'Can_list_streams_ending_with__slash'/1,
    'Can_list_streams_ending_with__percent'/1,
    'When_list_streams_after_deletion_empty_results_should_not_be_returned'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, list_streams}].

groups() ->
    [{list_streams, [sequence], sql_stream_store_acceptance_list_streams:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Fixture stop is `ok` when the case already disposed the store.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'Can_list_streams__stream'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams__stream'(Config).

'Can_list_streams__slash'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams__slash'(Config).

'Can_list_streams__percent'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams__percent'(Config).

'Can_list_streams_starting_with__stream'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_starting_with__stream'(Config).

'Can_list_streams_starting_with__slash'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_starting_with__slash'(Config).

'Can_list_streams_starting_with__percent'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_starting_with__percent'(Config).

'Can_list_streams_ending_with__stream'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_ending_with__stream'(Config).

'Can_list_streams_ending_with__slash'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_ending_with__slash'(Config).

'Can_list_streams_ending_with__percent'(Config) ->
    sql_stream_store_acceptance_list_streams:'Can_list_streams_ending_with__percent'(Config).

'When_list_streams_after_deletion_empty_results_should_not_be_returned'(Config) ->
    sql_stream_store_acceptance_list_streams:'When_list_streams_after_deletion_empty_results_should_not_be_returned'(Config).

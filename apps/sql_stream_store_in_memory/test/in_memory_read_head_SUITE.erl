-module(in_memory_read_head_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Given_empty_store_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_messages_then_can_get_head_position'/1,
    'Given_no_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_no_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_version_then_returns_expected_result'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, read_head}].

groups() ->
    [{read_head, [sequence], sql_stream_store_acceptance_read_head:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Stop must succeed when the case already disposed the store, and when
%% no fixture was started.
end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_in_memory_fixture:stop(Fixture),
            Config
    end.

'Given_empty_store_when_get_head_position_Then_should_be_minus_one'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_empty_store_when_get_head_position_Then_should_be_minus_one'(Config).

'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'(Config).

'Given_store_with_messages_then_can_get_head_position'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_store_with_messages_then_can_get_head_position'(Config).

'Given_no_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_no_stream_when_get_head_position_then_returns_expected_result'(Config).

'Given_no_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_no_stream_when_get_head_version_then_returns_expected_result'(Config).

'Given_empty_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_empty_stream_when_get_head_position_then_returns_expected_result'(Config).

'Given_empty_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_empty_stream_when_get_head_version_then_returns_expected_result'(Config).

'Given_filled_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_filled_stream_when_get_head_position_then_returns_expected_result'(Config).

'Given_filled_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    sql_stream_store_acceptance_read_head:'Given_filled_stream_when_get_head_version_then_returns_expected_result'(Config).

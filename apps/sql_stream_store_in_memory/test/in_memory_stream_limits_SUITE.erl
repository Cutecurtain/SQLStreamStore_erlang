-module(in_memory_stream_limits_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__no_stream'/1,
    'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__any'/1,
    'When_empty_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__empty_stream'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__1_1'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__2_2'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__6_4'/1,
    'When_stream_has_expired_messages_and_read_forwards_then_should_not_get_expired_messages'/1,
    'When_stream_has_expired_messages_and_read_backward_then_should_not_get_expired_messages'/1,
    'When_streams_have_expired_messages_and_read_all_forwards_then_should_not_get_expired_messages'/1,
    'When_streams_have_expired_messages_and_read_all_backwards_then_should_not_get_expired_messages'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, stream_limits}].

groups() ->
    [{stream_limits, [sequence], sql_stream_store_acceptance_stream_limits:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Stop is `ok` if the case already disposed the store.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__no_stream'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__no_stream'(Config).

'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__any'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__any'(Config).

'When_empty_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__empty_stream'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_empty_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__empty_stream'(Config).

'When_stream_max_count_is_set_then_stream_should_have_max_count__1_1'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_max_count_is_set_then_stream_should_have_max_count__1_1'(Config).

'When_stream_max_count_is_set_then_stream_should_have_max_count__2_2'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_max_count_is_set_then_stream_should_have_max_count__2_2'(Config).

'When_stream_max_count_is_set_then_stream_should_have_max_count__6_4'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_max_count_is_set_then_stream_should_have_max_count__6_4'(Config).

'When_stream_has_expired_messages_and_read_forwards_then_should_not_get_expired_messages'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_has_expired_messages_and_read_forwards_then_should_not_get_expired_messages'(Config).

'When_stream_has_expired_messages_and_read_backward_then_should_not_get_expired_messages'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_stream_has_expired_messages_and_read_backward_then_should_not_get_expired_messages'(Config).

'When_streams_have_expired_messages_and_read_all_forwards_then_should_not_get_expired_messages'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_streams_have_expired_messages_and_read_all_forwards_then_should_not_get_expired_messages'(Config).

'When_streams_have_expired_messages_and_read_all_backwards_then_should_not_get_expired_messages'(Config) ->
    sql_stream_store_acceptance_stream_limits:'When_streams_have_expired_messages_and_read_all_backwards_then_should_not_get_expired_messages'(Config).

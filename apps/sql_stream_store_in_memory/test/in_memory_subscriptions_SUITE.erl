-module(in_memory_subscriptions_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_subscribe_to_a_stream_from_start'/1,
    'When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance'/1,
    'Can_subscribe_to_a_stream_from_start_before_messages_are_written'/1,
    'Can_subscribe_to_all_stream_from_start'/1,
    'When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance'/1,
    'Can_subscribe_to_all_stream_from_start_before_messages_are_written'/1,
    'Can_subscribe_to_a_stream_from_end'/1,
    'Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end'/1,
    'Given_empty_streamstore_can_subscribe_to_all_stream_from_end'/1,
    'Can_subscribe_to_a_stream_from_a_specific_version'/1,
    'Can_have_multiple_subscriptions_to_all'/1,
    'Can_have_multiple_subscriptions_to_stream'/1,
    'When_delete_then_deleted_message_should_have_correct_position'/1,
    'When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'/1,
    'When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'/1,
    'When_stream_subscription_dropped_then_should_supply_subscription_instance'/1,
    'When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'/1,
    'Can_dispose_stream_subscription_multiple_times'/1,
    'When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'/1,
    'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'/1,
    'When_all_stream_subscription_dropped_then_should_supply_subscription_instance'/1,
    'When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'/1,
    'Can_dispose_all_stream_subscription_multiple_times'/1,
    'When_caught_up_to_all_then_then_should_notify'/1,
    'When_caught_up_to_all_then_then_should_notify_only_twice'/1,
    'When_caughtup_to_stream_then_then_should_notify'/1,
    'When_falls_behind_on_all_then_then_should_notify'/1,
    'When_falls_behind_on_stream_then_then_should_notify'/1,
    'When_dispose_store_then_should_dispose_stream_subscriptions'/1,
    'When_dispose_store_then_should_dispose_all_stream_subscriptions'/1,
    'When_subscribe_to_stream_and_append_messages_then_should_receive_message'/1,
    'When_subscribe_to_all_with_empty_store_should_raise_has_caught_up'/1,
    'When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, subscriptions}].

groups() ->
    [{subscriptions, [sequence], sql_stream_store_acceptance_subscriptions:all()}].

init_per_testcase(Case, Config) ->
    case maps:find(Case, sql_stream_store_acceptance_subscriptions:skipped()) of
        {ok, Reason} ->
            {skip, Reason};
        error ->
            {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
            [{fixture, Fixture} | Config]
    end.

%% A test may already have disposed the store. Skip starts no fixture.
%% Stop must succeed in both cases.
end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_in_memory_fixture:stop(Fixture),
            Config
    end.

'Can_subscribe_to_a_stream_from_start'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_a_stream_from_start'(Config).

'When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance'(Config).

'Can_subscribe_to_a_stream_from_start_before_messages_are_written'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_a_stream_from_start_before_messages_are_written'(Config).

'Can_subscribe_to_all_stream_from_start'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_all_stream_from_start'(Config).

'When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance'(Config).

'Can_subscribe_to_all_stream_from_start_before_messages_are_written'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_all_stream_from_start_before_messages_are_written'(Config).

'Can_subscribe_to_a_stream_from_end'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_a_stream_from_end'(Config).

'Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config).

'Given_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Given_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config).

'Can_subscribe_to_a_stream_from_a_specific_version'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_subscribe_to_a_stream_from_a_specific_version'(Config).

'Can_have_multiple_subscriptions_to_all'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_have_multiple_subscriptions_to_all'(Config).

'Can_have_multiple_subscriptions_to_stream'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_have_multiple_subscriptions_to_stream'(Config).

'When_delete_then_deleted_message_should_have_correct_position'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_delete_then_deleted_message_should_have_correct_position'(Config).

'When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config).

'When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(Config).

'When_stream_subscription_dropped_then_should_supply_subscription_instance'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_stream_subscription_dropped_then_should_supply_subscription_instance'(Config).

'When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config).

'Can_dispose_stream_subscription_multiple_times'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_dispose_stream_subscription_multiple_times'(Config).

'When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config).

'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(Config).

'When_all_stream_subscription_dropped_then_should_supply_subscription_instance'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_all_stream_subscription_dropped_then_should_supply_subscription_instance'(Config).

'When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config).

'Can_dispose_all_stream_subscription_multiple_times'(Config) ->
    sql_stream_store_acceptance_subscriptions:'Can_dispose_all_stream_subscription_multiple_times'(Config).

'When_caught_up_to_all_then_then_should_notify'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_caught_up_to_all_then_then_should_notify'(Config).

'When_caught_up_to_all_then_then_should_notify_only_twice'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_caught_up_to_all_then_then_should_notify_only_twice'(Config).

'When_caughtup_to_stream_then_then_should_notify'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_caughtup_to_stream_then_then_should_notify'(Config).

'When_falls_behind_on_all_then_then_should_notify'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_falls_behind_on_all_then_then_should_notify'(Config).

'When_falls_behind_on_stream_then_then_should_notify'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_falls_behind_on_stream_then_then_should_notify'(Config).

'When_dispose_store_then_should_dispose_stream_subscriptions'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_dispose_store_then_should_dispose_stream_subscriptions'(Config).

'When_dispose_store_then_should_dispose_all_stream_subscriptions'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_dispose_store_then_should_dispose_all_stream_subscriptions'(Config).

'When_subscribe_to_stream_and_append_messages_then_should_receive_message'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_subscribe_to_stream_and_append_messages_then_should_receive_message'(Config).

'When_subscribe_to_all_with_empty_store_should_raise_has_caught_up'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_subscribe_to_all_with_empty_store_should_raise_has_caught_up'(Config).

'When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up'(Config) ->
    sql_stream_store_acceptance_subscriptions:'When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up'(Config).

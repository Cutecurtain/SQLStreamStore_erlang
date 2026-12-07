%%%-------------------------------------------------------------------
%% @doc Subscription wrappers. Assertions stay in the acceptance module.
%%
%% The four skipped tests stay skipped. Those functions already return
%% the skip. This module returns that tuple. It does not invent a new
%% reason and it does not omit them.
%%
%% There are no percent-id rows in this group.
%% @end
%%%-------------------------------------------------------------------

-module(http_subscriptions_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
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

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_subscriptions:Name(Config)).

%% Poll interval is 1000 ms. Several cases wait 5000 or 10000 ms.
%% A timeout is not a skip.
suite() ->
    [{timetrap, {minutes, 5}}].

%% Arity 1 is a test. The four skips are exports, so they are in this
%% list. Do not omit them.
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('Can_subscribe_to_a_stream_from_start').
?WRAP('When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance').
?WRAP('Can_subscribe_to_a_stream_from_start_before_messages_are_written').
?WRAP('Can_subscribe_to_all_stream_from_start').
?WRAP('When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance').
?WRAP('Can_subscribe_to_all_stream_from_start_before_messages_are_written').
?WRAP('Can_subscribe_to_a_stream_from_end').
?WRAP('Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end').
?WRAP('Given_empty_streamstore_can_subscribe_to_all_stream_from_end').
?WRAP('Can_subscribe_to_a_stream_from_a_specific_version').
?WRAP('Can_have_multiple_subscriptions_to_all').
?WRAP('Can_have_multiple_subscriptions_to_stream').
?WRAP('When_delete_then_deleted_message_should_have_correct_position').
?WRAP('When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError').
?WRAP('When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed').
?WRAP('When_stream_subscription_dropped_then_should_supply_subscription_instance').
?WRAP('When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed').
?WRAP('Can_dispose_stream_subscription_multiple_times').
?WRAP('When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError').
?WRAP('When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed').
?WRAP('When_all_stream_subscription_dropped_then_should_supply_subscription_instance').
?WRAP('When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed').
?WRAP('Can_dispose_all_stream_subscription_multiple_times').
?WRAP('When_caught_up_to_all_then_then_should_notify').
?WRAP('When_caught_up_to_all_then_then_should_notify_only_twice').
?WRAP('When_caughtup_to_stream_then_then_should_notify').
?WRAP('When_falls_behind_on_all_then_then_should_notify').
?WRAP('When_falls_behind_on_stream_then_then_should_notify').
?WRAP('When_dispose_store_then_should_dispose_stream_subscriptions').
?WRAP('When_dispose_store_then_should_dispose_all_stream_subscriptions').
?WRAP('When_subscribe_to_stream_and_append_messages_then_should_receive_message').
?WRAP('When_subscribe_to_all_with_empty_store_should_raise_has_caught_up').
?WRAP('When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up').

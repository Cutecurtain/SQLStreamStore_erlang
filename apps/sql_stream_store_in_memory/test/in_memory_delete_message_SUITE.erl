-module(in_memory_delete_message_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_delete_message_then_message_should_be_removed_from_stream'/1,
    'When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream'/1,
    'When_delete_message_that_does_not_exist_then_nothing_should_happen'/1,
    'When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number'/1,
    'When_delete_a_messages_from_stream_with_then_can_read_all_forwards'/1,
    'When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards'/1,
    'When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards'/1,
    'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash'/1,
    'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__percent'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, delete_message}].

groups() ->
    [{delete_message, [sequence], sql_stream_store_acceptance_delete_message:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Fixture stop is `ok` when the case already disposed the store.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_delete_message_then_message_should_be_removed_from_stream'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_message_then_message_should_be_removed_from_stream'(Config).

'When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream'(Config).

'When_delete_message_that_does_not_exist_then_nothing_should_happen'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_message_that_does_not_exist_then_nothing_should_happen'(Config).

'When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number'(Config).

'When_delete_a_messages_from_stream_with_then_can_read_all_forwards'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_a_messages_from_stream_with_then_can_read_all_forwards'(Config).

'When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards'(Config).

'When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards'(Config).

'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash'(Config).

'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__percent'(Config) ->
    sql_stream_store_acceptance_delete_message:'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__percent'(Config).

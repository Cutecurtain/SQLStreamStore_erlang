-module(in_memory_delete_stream_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound'/1,
    'When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message'/1,
    'When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'/1,
    'When_delete_stream_that_does_not_exist'/1,
    'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound'/1,
    'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message'/1,
    'When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'/1,
    'When_delete_stream_that_does_not_exist_then_should_not_throw'/1,
    'When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_not_throw'/1,
    'When_delete_stream_with_a_non_matching_expected_version_then_should_throw'/1,
    'When_delete_stream_with_url_encodable_characters_then_should_not_throw__slash'/1,
    'When_delete_stream_with_url_encodable_characters_then_should_not_throw__percent'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, delete_stream}].

groups() ->
    [{delete_stream, [sequence], sql_stream_store_acceptance_delete_stream:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Fixture stop is `ok` when the case already disposed the store.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound'(Config).

'When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message'(Config).

'When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config).

'When_delete_stream_that_does_not_exist'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_that_does_not_exist'(Config).

'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound'(Config).

'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message'(Config).

'When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config).

'When_delete_stream_that_does_not_exist_then_should_not_throw'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_that_does_not_exist_then_should_not_throw'(Config).

'When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_not_throw'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_not_throw'(Config).

'When_delete_stream_with_a_non_matching_expected_version_then_should_throw'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_a_non_matching_expected_version_then_should_throw'(Config).

'When_delete_stream_with_url_encodable_characters_then_should_not_throw__slash'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_url_encodable_characters_then_should_not_throw__slash'(Config).

'When_delete_stream_with_url_encodable_characters_then_should_not_throw__percent'(Config) ->
    sql_stream_store_acceptance_delete_stream:'When_delete_stream_with_url_encodable_characters_then_should_not_throw__percent'(Config).

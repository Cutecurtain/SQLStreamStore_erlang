%%%-------------------------------------------------------------------
%% @doc Append-stream acceptance cases. One function per live C# Fact
%% or Theory row.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_append).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'When_append_stream_second_time_with_no_stream_expected_and_different_message_then_should_throw'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_be_idempotent'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_additional_messages_then_should_throw'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_be_idempotent'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_have_expected_result'/1,
    'When_append_stream_second_time_with_no_stream_expected_and_different_inital_messages_then_should_throw'/1,
    'When_append_with_wrong_expected_version_then_should_throw'/1,
    'Can_append_multiple_messages_to_stream_with_correct_expected_version'/1,
    'Can_append_single_message_to_stream_with_correct_expected_version'/1,
    'When_append_stream_with_correct_expected_version_second_time_with_same_messages_then_should_not_throw'/1,
    'When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result'/1,
    'When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result'/1,
    'When_append_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_not_throw'/1,
    'When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result'/1,
    'When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result'/1,
    'When_append_stream_with_correct_expected_version_second_time_with_additional_messages_then_should_throw'/1,
    'Can_append_multiple_messages_to_non_existing_stream_with_expected_version_any'/1,
    'Can_append_single_message_to_non_existing_stream_with_expected_version_any'/1,
    'Can_create_empty_stream'/1,
    'Can_append_to_empty_stream'/1,
    'When_append_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_first_message'/1,
    'When_append_stream_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_subsequent_message'/1,
    'When_append_stream_second_time_with_expected_version_any_single_message_and_all_messages_committed_then_should_be_idempotent'/1,
    'When_append_multiple_messages_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result'/1,
    'When_append_single_message_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result'/1,
    'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_be_idempotent'/1,
    'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_but_out_of_order_then_should_throw'/1,
    'When_append_multiple_messages_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result'/1,
    'When_append_single_message_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result'/1,
    'Can_append_stream_with_expected_version_any_and_none_of_the_messages_previously_committed'/1,
    'Can_append_multiple_messages_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'/1,
    'Can_append_single_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'/1,
    'Can_append_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'/1,
    'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_and_with_additional_messages_then_should_throw'/1,
    'When_append_stream_with_expected_version_and_no_messages_then_should_have_expected_result'/1,
    'When_append_stream_with_expected_version_no_stream_and_no_messages_then_should_have_expected_result'/1,
    'When_append_stream_with_expected_version_and_duplicate_message_Id_then_should_throw'/1,
    'When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__no_stream'/1,
    'When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__any'/1,
    'When_append_to_many_streams_returns_expected_position__any'/1,
    'When_append_to_many_streams_returns_expected_position__no_stream'/1,
    'When_append_stream_with_higher_wrong_expected_version_then_should_throw'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_percent_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_percent_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_percent_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_percent_id'/1,
    'When_append_stream_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'/1,
    'When_append_to_different_streams_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'/1
]).

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_append_stream_second_time_with_no_stream_expected_and_different_message_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} =
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([2, 3, 4])).

'When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_be_idempotent'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])).

'When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    1 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_stream_second_time_with_no_stream_expected_and_additional_messages_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    {error, wrong_expected_version} =
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])).

'When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_be_idempotent'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1])).

'When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1])),
    1 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_stream_second_time_with_no_stream_expected_and_different_inital_messages_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    {error, wrong_expected_version} =
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([2])).

'When_append_with_wrong_expected_version_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} = ?A:append(Config, "stream-1", 1, ?A:messages([4, 5, 6])).

'Can_append_multiple_messages_to_stream_with_correct_expected_version'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result2 = ?A:append(Config, "stream-1", ?A:version(Result1), ?A:messages([4, 5, 6])),
    5 = ?A:version(Result2),
    true = ?A:position(Result2) > ?A:position(Result1).

'Can_append_single_message_to_stream_with_correct_expected_version'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result2 = ?A:append(Config, "stream-1", ?A:version(Result1), ?A:messages([4])),
    3 = ?A:version(Result2),
    true = ?A:position(Result2) > ?A:position(Result1).

'When_append_stream_with_correct_expected_version_second_time_with_same_messages_then_should_not_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    {ok, _} = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5, 6])).

'When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result1 = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    Result2 = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    5 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result1 = ?A:append(Config, "stream-1", 2, ?A:messages([4])),
    Result2 = ?A:append(Config, "stream-1", 2, ?A:messages([4])),
    3 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_not_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    {ok, _} = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5])).

'When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result1 = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    Result2 = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5])),
    5 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result1 = ?A:append(Config, "stream-1", 2, ?A:messages([4])),
    Result2 = ?A:append(Config, "stream-1", 1, ?A:messages([3])),
    3 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2).

'When_append_stream_with_correct_expected_version_second_time_with_additional_messages_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", 2, ?A:messages([4, 5, 6])),
    {error, wrong_expected_version} = ?A:append(Config, "stream-1", 2, ?A:messages([4, 5, 6, 7])).

'Can_append_multiple_messages_to_non_existing_stream_with_expected_version_any'(Config) ->
    Result = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4)).

'Can_append_single_message_to_non_existing_stream_with_expected_version_any'(Config) ->
    Result = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    0 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config),
    1 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2)).

'Can_create_empty_stream'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, []),
    0 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2)).

'Can_append_to_empty_stream'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, []),
    Result = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_EMPTY_STREAM, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result).

'When_append_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_first_message'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_stream_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_subsequent_message'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([2])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([2])),
    2 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_stream_second_time_with_expected_version_any_single_message_and_all_messages_committed_then_should_be_idempotent'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    1 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_multiple_messages_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_single_message_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    0 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config),
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    0 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2),
    1 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 3)).

'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_be_idempotent'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2])),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_but_out_of_order_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} =
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([2, 1])).

'When_append_multiple_messages_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2])),
    2 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'When_append_single_message_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    2 = ?A:version(Result2),
    Pos1 = ?A:position(Result1),
    Pos1 = ?A:position(Result2),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4)).

'Can_append_stream_with_expected_version_any_and_none_of_the_messages_previously_committed'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([4, 5, 6])),
    6 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'Can_append_multiple_messages_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([4, 5, 6])),
    5 = ?A:version(Result2),
    true = ?A:position(Result2) >= ?A:position(Result1) + 3,
    6 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 10)).

'Can_append_single_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'(Config) ->
    none_committed_single(Config).

'Can_append_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results'(Config) ->
    none_committed_single(Config).

'When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_and_with_additional_messages_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} =
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([2, 3, 4])).

'When_append_stream_with_expected_version_and_no_messages_then_should_have_expected_result'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    Result = ?A:append(Config, "stream-1", 2, []),
    2 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config) + 2.

'When_append_stream_with_expected_version_no_stream_and_no_messages_then_should_have_expected_result'(Config) ->
    Result = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, []),
    -1 = ?A:version(Result),
    true = ?A:position(Result) < ?A:min_position(Config).

'When_append_stream_with_expected_version_and_duplicate_message_Id_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} = ?A:append(Config, "stream-1", 2, ?A:messages([1])).

'When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__no_stream'(Config) ->
    empty_collection(Config, ?EXPECTED_VERSION_NO_STREAM).

'When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__any'(Config) ->
    empty_collection(Config, ?EXPECTED_VERSION_ANY).

'When_append_to_many_streams_returns_expected_position__any'(Config) ->
    many_streams(Config, ?EXPECTED_VERSION_ANY).

'When_append_to_many_streams_returns_expected_position__no_stream'(Config) ->
    many_streams(Config, ?EXPECTED_VERSION_NO_STREAM).

'When_append_stream_with_higher_wrong_expected_version_then_should_throw'(Config) ->
    ok = append_ok(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {error, wrong_expected_version} = ?A:append(Config, "stream-1", 10, ?A:messages([4])).

'When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_slash_id'(Config) ->
    url_no_stream(Config, "stream/id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_percent_id'(Config) ->
    url_no_stream(Config, "stream%id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_slash_id'(Config) ->
    url_any(Config, "stream/id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_percent_id'(Config) ->
    url_any(Config, "stream%id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_slash_id'(Config) ->
    url_empty(Config, "stream/id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_percent_id'(Config) ->
    url_empty(Config, "stream%id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_slash_id'(Config) ->
    url_version(Config, "stream/id").

'When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_percent_id'(Config) ->
    url_version(Config, "stream%id").

'When_append_stream_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'(Config) ->
    Messages = ?A:messages([1, 2]),
    Results = parallel(10, fun() ->
        ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, Messages)
    end),
    Positions = [?A:position(Result) || Result <- Results],
    [1 = ?A:version(Result) || Result <- Results],
    Expected = hd(Positions),
    [Expected = Position || Position <- Positions],
    ok.

'When_append_to_different_streams_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'(Config) ->
    Messages = ?A:messages([1, 2]),
    Results = parallel(10, fun(Index) ->
        StreamId = "stream-" ++ integer_to_list(Index),
        ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, Messages)
    end),
    [1 = ?A:version(Result) || Result <- Results],
    ok.

append_ok(Config, StreamId, ExpectedVersion, Messages) ->
    {ok, _} = ?A:append(Config, StreamId, ExpectedVersion, Messages),
    ok.

none_committed_single(Config) ->
    Result1 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([4])),
    3 = ?A:version(Result2),
    true = ?A:position(Result2) >= ?A:position(Result1) + 1,
    4 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 5)).

empty_collection(Config, ExpectedVersion) ->
    ok = append_ok(Config, "stream-1", ExpectedVersion, []),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 1),
    success = Page#read_stream_page.status,
    0 = Page#read_stream_page.from_stream_version,
    -1 = Page#read_stream_page.last_stream_version,
    -1 = Page#read_stream_page.last_stream_position,
    0 = Page#read_stream_page.next_stream_version,
    true = Page#read_stream_page.is_end.

many_streams(Config, ExpectedVersion) ->
    Result1 = ?A:append(Config, "stream-1", ExpectedVersion, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result1),
    true = ?A:position(Result1) >= ?A:min_position(Config) + 2,
    Result2 = ?A:append(Config, "stream-2", ExpectedVersion, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result2),
    true = ?A:position(Result2) >= ?A:position(Result1) + 2.

url_no_stream(Config, StreamId) ->
    Result = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config) + 2.

url_any(Config, StreamId) ->
    Result = ?A:append(Config, StreamId, ?EXPECTED_VERSION_ANY, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config) + 2.

url_empty(Config, StreamId) ->
    ok = append_ok(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, []),
    Result = ?A:append(Config, StreamId, ?EXPECTED_VERSION_EMPTY_STREAM, ?A:messages([1, 2, 3])),
    2 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config) + 2.

url_version(Config, StreamId) ->
    ok = append_ok(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1])),
    Result = ?A:append(Config, StreamId, 0, ?A:messages([2, 3])),
    2 = ?A:version(Result),
    true = ?A:position(Result) >= ?A:min_position(Config) + 2.

parallel(N, Fun) ->
    Parent = self(),
    Pids = [
        spawn_link(fun() ->
            Result = case erlang:fun_info(Fun, arity) of
                {arity, 0} ->
                    Fun();
                {arity, 1} ->
                    Fun(Index)
            end,
            Parent ! {self(), Result}
        end)
        || Index <- lists:seq(0, N - 1)
    ],
    [receive {Pid, Result} -> Result end || Pid <- Pids].

%%%-------------------------------------------------------------------
%% @doc Append-stream wrappers. Assertions stay in the acceptance module.
%%
%% Percent-id rows are not exported and not skipped. A wrapper that
%% called them and returned `{skip, _}` would still be those rows.
%% `all/0` is this module's arity-1 exports, not
%% `sql_stream_store_acceptance_append:all/0`.
%% @end
%%%-------------------------------------------------------------------

-module(http_append_stream_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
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
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_slash_id'/1,
    'When_append_stream_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'/1,
    'When_append_to_different_streams_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result'/1,
    append_expected_version_minus_4_is_badarg_and_does_not_connect/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_append:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

%% Arity 1 is a test. `module_info/1` is not. `suite/0` and the
%% per-testcase hooks are not either.
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('When_append_stream_second_time_with_no_stream_expected_and_different_message_then_should_throw').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_be_idempotent').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_additional_messages_then_should_throw').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_be_idempotent').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_have_expected_result').
?WRAP('When_append_stream_second_time_with_no_stream_expected_and_different_inital_messages_then_should_throw').
?WRAP('When_append_with_wrong_expected_version_then_should_throw').
?WRAP('Can_append_multiple_messages_to_stream_with_correct_expected_version').
?WRAP('Can_append_single_message_to_stream_with_correct_expected_version').
?WRAP('When_append_stream_with_correct_expected_version_second_time_with_same_messages_then_should_not_throw').
?WRAP('When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result').
?WRAP('When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result').
?WRAP('When_append_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_not_throw').
?WRAP('When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result').
?WRAP('When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result').
?WRAP('When_append_stream_with_correct_expected_version_second_time_with_additional_messages_then_should_throw').
?WRAP('Can_append_multiple_messages_to_non_existing_stream_with_expected_version_any').
?WRAP('Can_append_single_message_to_non_existing_stream_with_expected_version_any').
?WRAP('Can_create_empty_stream').
?WRAP('Can_append_to_empty_stream').
?WRAP('When_append_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_first_message').
?WRAP('When_append_stream_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_subsequent_message').
?WRAP('When_append_stream_second_time_with_expected_version_any_single_message_and_all_messages_committed_then_should_be_idempotent').
?WRAP('When_append_multiple_messages_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result').
?WRAP('When_append_single_message_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result').
?WRAP('When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_be_idempotent').
?WRAP('When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_but_out_of_order_then_should_throw').
?WRAP('When_append_multiple_messages_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result').
?WRAP('When_append_single_message_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result').
?WRAP('Can_append_stream_with_expected_version_any_and_none_of_the_messages_previously_committed').
?WRAP('Can_append_multiple_messages_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results').
?WRAP('Can_append_single_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results').
?WRAP('Can_append_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results').
?WRAP('When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_and_with_additional_messages_then_should_throw').
?WRAP('When_append_stream_with_expected_version_and_no_messages_then_should_have_expected_result').
?WRAP('When_append_stream_with_expected_version_no_stream_and_no_messages_then_should_have_expected_result').
?WRAP('When_append_stream_with_expected_version_and_duplicate_message_Id_then_should_throw').
?WRAP('When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__no_stream').
?WRAP('When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream__any').
?WRAP('When_append_to_many_streams_returns_expected_position__any').
?WRAP('When_append_to_many_streams_returns_expected_position__no_stream').
?WRAP('When_append_stream_with_higher_wrong_expected_version_then_should_throw').
?WRAP('When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result__stream_slash_id').
?WRAP('When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result__stream_slash_id').
?WRAP('When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result__stream_slash_id').
?WRAP('When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result__stream_slash_id').
?WRAP('When_append_stream_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result').
?WRAP('When_append_to_different_streams_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result').

%% `-4` is below no-stream. The client rejects it before a socket.
%% HAL's 400 is not the proof. The stripper count is.
append_expected_version_minus_4_is_badarg_and_does_not_connect(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Client = maps:get(store, Fixture),
    InMemory = maps:get(in_memory, Fixture),
    StreamId = <<"stream-1">>,
    {ok, _} = sql_stream_store:append_to_stream(
        InMemory,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [sql_stream_store_acceptance:message(1)]
    ),
    Before = snapshot(InMemory, StreamId),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:append_to_stream(
        Client,
        StreamId,
        -4,
        [sql_stream_store_acceptance:message(2)]
    ),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    Before = snapshot(InMemory, StreamId).

snapshot(Store, StreamId) ->
    {ok, #read_stream_page{
        status = Status,
        from_stream_version = From,
        next_stream_version = Next,
        last_stream_version = LastVersion,
        last_stream_position = LastPosition,
        is_end = IsEnd,
        messages = Messages
    }} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, 10, true),
    {Status, From, Next, LastVersion, LastPosition, IsEnd, [
        {Message#stream_message.message_id, Message#stream_message.stream_version, Message#stream_message.position}
        || Message <- Messages
    ]}.

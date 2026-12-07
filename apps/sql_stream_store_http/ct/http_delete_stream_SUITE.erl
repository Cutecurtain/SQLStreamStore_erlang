%%%-------------------------------------------------------------------
%% @doc Delete-stream wrappers. Assertions stay in the acceptance module.
%%
%% The percent row is not exported and not skipped. `all/0` is this
%% module's arity-1 exports, not the acceptance `all/0`.
%% @end
%%%-------------------------------------------------------------------

-module(http_delete_stream_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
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
    delete_stream_expected_version_minus_3_is_badarg_and_does_not_connect/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_delete_stream:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound').
?WRAP('When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message').
?WRAP('When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages').
?WRAP('When_delete_stream_that_does_not_exist').
?WRAP('When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound').
?WRAP('When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message').
?WRAP('When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages').
?WRAP('When_delete_stream_that_does_not_exist_then_should_not_throw').
?WRAP('When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_not_throw').
?WRAP('When_delete_stream_with_a_non_matching_expected_version_then_should_throw').
?WRAP('When_delete_stream_with_url_encodable_characters_then_should_not_throw__slash').

%% `-3` is no-stream. Append allows it. Delete does not. The client
%% must not send it. HAL would pass `-3` to the store.
delete_stream_expected_version_minus_3_is_badarg_and_does_not_connect(Config) ->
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
    {error, badarg} = sql_stream_store:delete_stream(Client, StreamId, -3),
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

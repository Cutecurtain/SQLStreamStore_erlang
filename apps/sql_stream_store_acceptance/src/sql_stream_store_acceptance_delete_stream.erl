%%%-------------------------------------------------------------------
%% @doc Delete-stream acceptance cases. One function per live C# Fact
%% or Theory row.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_delete_stream).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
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

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound'(Config) ->
    ok = seed(Config),
    ok = delete_any(Config, "stream"),
    {ok, Page} = ?A:read_forwards(Config, "stream", ?STREAM_VERSION_START, 10),
    stream_not_found = Page#read_stream_page.status.

'When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message'(Config) ->
    ok = seed(Config),
    ok = delete(Config, "stream", 2),
    assert_stream_deleted(Config, <<"stream">>).

'When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config) ->
    ok = seed(Config),
    ok = delete_any(Config, "stream"),
    assert_all_hides(Config, <<"stream">>).

'When_delete_stream_that_does_not_exist'(Config) ->
    ok = delete_any(Config, "notexist").

'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound'(Config) ->
    ok = seed(Config),
    ok = delete(Config, "stream", 2),
    {ok, Page} = ?A:read_forwards(Config, "stream", ?STREAM_VERSION_START, 10),
    stream_not_found = Page#read_stream_page.status.

'When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message'(Config) ->
    ok = seed(Config),
    ok = delete(Config, "stream", 2),
    assert_stream_deleted(Config, <<"stream">>).

'When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages'(Config) ->
    ok = seed(Config),
    ok = delete_any(Config, "stream"),
    assert_all_hides(Config, <<"stream">>).

'When_delete_stream_that_does_not_exist_then_should_not_throw'(Config) ->
    ok = delete_any(Config, "notexist").

'When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_not_throw'(Config) ->
    {error, wrong_expected_version} = delete_result(Config, "notexist", 1).

'When_delete_stream_with_a_non_matching_expected_version_then_should_throw'(Config) ->
    ok = seed(Config),
    {error, wrong_expected_version} = delete_result(Config, "stream", 100).

'When_delete_stream_with_url_encodable_characters_then_should_not_throw__slash'(Config) ->
    url_delete(Config, "stream/id").

'When_delete_stream_with_url_encodable_characters_then_should_not_throw__percent'(Config) ->
    url_delete(Config, "stream%id").

seed(Config) ->
    {ok, _} = ?A:append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    ok.

delete_any(Config, StreamId) ->
    ok = delete_result(Config, StreamId, ?EXPECTED_VERSION_ANY).

delete(Config, StreamId, ExpectedVersion) ->
    ok = delete_result(Config, StreamId, ExpectedVersion).

delete_result(Config, StreamId, ExpectedVersion) ->
    sql_stream_store:delete_stream(?A:store(Config), ?A:to_bin(StreamId), ExpectedVersion).

assert_stream_deleted(Config, StreamId) ->
    {ok, Page} = ?A:read_backwards(Config, "$deleted", ?STREAM_VERSION_END, 1),
    success = Page#read_stream_page.status,
    [Message] = Page#read_stream_page.messages,
    <<"$stream-deleted">> = Message#stream_message.type,
    {ok, Json} = sql_stream_store:get_json_data(Message),
    #{<<"StreamId">> := StreamId} = json:decode(Json).

assert_all_hides(Config, StreamId) ->
    {ok, Page} = ?A:read_all_forwards(Config, ?POSITION_START, 10),
    false = lists:any(
        fun(Message) -> Message#stream_message.stream_id =:= StreamId end,
        Page#read_all_page.messages
    ).

url_delete(Config, StreamId) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1])),
    ok = delete_any(Config, StreamId).

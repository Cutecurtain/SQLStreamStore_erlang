%%%-------------------------------------------------------------------
%% @doc Delete-message acceptance cases. One function per live C# Fact
%% or Theory row.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_delete_message).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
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

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_delete_message_then_message_should_be_removed_from_stream'(Config) ->
    Messages = ?A:messages([1, 2, 3]),
    ok = append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, Messages),
    Id = (?A:message_id(2)),
    ok = delete(Config, "stream", Id),
    {ok, Page} = ?A:read_forwards(Config, "stream", ?STREAM_VERSION_START, 3),
    2 = length(Page#read_stream_page.messages),
    false = lists:any(fun(Message) -> Message#stream_message.message_id =:= Id end, Page#read_stream_page.messages).

'When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream'(Config) ->
    Messages = ?A:messages([1, 2, 3]),
    ok = append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, Messages),
    Id = ?A:message_id(2),
    ok = delete(Config, "stream", Id),
    {ok, Page} = ?A:read_backwards(Config, "$deleted", ?STREAM_VERSION_END, 1),
    [Message] = Page#read_stream_page.messages,
    <<"$message-deleted">> = Message#stream_message.type,
    {ok, Json} = sql_stream_store:get_json_data(Message),
    #{<<"StreamId">> := <<"stream">>, <<"MessageId">> := Id} = json:decode(Json).

'When_delete_message_that_does_not_exist_then_nothing_should_happen'(Config) ->
    ok = append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {ok, Head} = ?A:head_position(Config),
    ok = delete(Config, "stream", ?A:message_id(99)),
    {ok, Page} = ?A:read_forwards(Config, "stream", ?STREAM_VERSION_START, 3),
    3 = length(Page#read_stream_page.messages),
    {ok, Head} = ?A:head_position(Config).

'When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number'(Config) ->
    ok = append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    ok = delete(Config, "stream", ?A:message_id(3)),
    ok = append(Config, "stream", 2, ?A:messages([4])),
    {ok, Page} = ?A:read_forwards(Config, "stream", ?STREAM_VERSION_START, 3),
    3 = length(Page#read_stream_page.messages),
    3 = Page#read_stream_page.last_stream_version.

'When_delete_a_messages_from_stream_with_then_can_read_all_forwards'(Config) ->
    ok = append_any(Config, "stream-1", 2),
    {ok, First} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    [Head | _] = First#read_stream_page.messages,
    ok = delete(Config, "stream-1", Head#stream_message.message_id),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    1 = length(Page#read_stream_page.messages),
    1 = Page#read_stream_page.last_stream_version,
    2 = Page#read_stream_page.next_stream_version.

'When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards'(Config) ->
    ok = append_any(Config, "stream-1", 1),
    {ok, First} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    [Only] = First#read_stream_page.messages,
    ok = delete(Config, "stream-1", Only#stream_message.message_id),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    0 = length(Page#read_stream_page.messages),
    0 = Page#read_stream_page.last_stream_version,
    1 = Page#read_stream_page.next_stream_version.

'When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards'(Config) ->
    ok = append_any(Config, "stream-1", 2),
    {ok, First} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    [One, Two] = First#read_stream_page.messages,
    ok = delete(Config, "stream-1", One#stream_message.message_id),
    ok = delete(Config, "stream-1", Two#stream_message.message_id),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
    0 = length(Page#read_stream_page.messages),
    1 = Page#read_stream_page.last_stream_version,
    2 = Page#read_stream_page.next_stream_version.

'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash'(Config) ->
    url_delete(Config, "stream/id").

'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__percent'(Config) ->
    url_delete(Config, "stream%id").

append(Config, StreamId, ExpectedVersion, Messages) ->
    {ok, _} = ?A:append(Config, StreamId, ExpectedVersion, Messages),
    ok.

append_any(Config, StreamId, Count) ->
    lists:foreach(
        fun(Number) ->
            ok = append(Config, StreamId, ?EXPECTED_VERSION_ANY, [?A:message(Number)])
        end,
        lists:seq(1, Count)
    ).

delete(Config, StreamId, MessageId) ->
    sql_stream_store:delete_message(?A:store(Config), ?A:to_bin(StreamId), MessageId).

url_delete(Config, StreamId) ->
    [Message] = ?A:messages([1]),
    ok = append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, [Message]),
    ok = delete(Config, StreamId, Message#new_stream_message.message_id).

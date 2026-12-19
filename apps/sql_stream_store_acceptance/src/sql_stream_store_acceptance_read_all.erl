%%%-------------------------------------------------------------------
%% @doc Read-all acceptance cases. One function per C# Fact or
%% Theory row, including the prefetch-off reads.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_read_all).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'Can_read_all_forwards'/1,
    'Can_read_all_forwards_without_prefetch'/1,
    'When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null'/1,
    'Can_read_all_backwards'/1,
    'Can_read_all_backwards_without_prefetch'/1,
    'When_read_all_forwards__seed_3_from_0_max_3'/1,
    'When_read_all_forwards__seed_3_from_0_max_4'/1,
    'When_read_all_forwards__seed_3_from_0_max_2'/1,
    'When_read_all_forwards__seed_3_from_1_max_2'/1,
    'When_read_all_forwards__seed_3_from_2_max_1'/1,
    'When_read_all_forwards__seed_3_from_3_max_1'/1,
    'When_read_all_backwards__seed_3_from_end_max_1'/1,
    'When_read_all_backwards__seed_3_from_2_max_1'/1,
    'When_read_all_backwards__seed_3_from_1_max_1'/1,
    'When_read_all_backwards__seed_3_from_0_max_1'/1,
    'When_read_all_backwards__seed_3_from_end_max_3'/1,
    'When_read_all_backwards__seed_3_from_end_max_4'/1,
    'When_read_all_backwards__seed_0_from_end_max_1'/1,
    'When_read_all_forwards_with_url_encodable_stream__slash'/1,
    'When_read_all_forwards_with_url_encodable_stream__percent'/1,
    'When_read_all_backwards_with_url_encodable_stream__slash'/1,
    'When_read_all_backwards_with_url_encodable_stream__percent'/1
]).

-define(A, sql_stream_store_acceptance).
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'Can_read_all_forwards'(Config) ->
    seed(Config),
    Expected = [
        expected(<<"stream-1">>, 1, 0),
        expected(<<"stream-1">>, 2, 1),
        expected(<<"stream-1">>, 3, 2),
        expected(<<"stream-2">>, 4, 0),
        expected(<<"stream-2">>, 5, 1),
        expected(<<"stream-2">>, 6, 2)
    ],
    {ok, First} = ?A:read_all_forwards(Config, ?POSITION_START, 4),
    {Messages, Page, Count} = read_forwards_until_end(First, 0),
    true = Count < 20,
    forward = Page#read_all_page.direction,
    true = Page#read_all_page.is_end,
    assert_messages(Messages, Expected).

'Can_read_all_forwards_without_prefetch'(Config) ->
    lazy_all(Config, forward).

'When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    {ok, Page} = ?A:read_all_forwards(Config, ?POSITION_START, 4, false),
    ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY),
    lists:foreach(
        fun(Message) ->
            {ok, undefined} = sql_stream_store:get_json_data(Message)
        end,
        Page#read_all_page.messages
    ).

'Can_read_all_backwards'(Config) ->
    seed(Config),
    Expected = lists:reverse([
        expected(<<"stream-1">>, 1, 0),
        expected(<<"stream-1">>, 2, 1),
        expected(<<"stream-1">>, 3, 2),
        expected(<<"stream-2">>, 4, 0),
        expected(<<"stream-2">>, 5, 1),
        expected(<<"stream-2">>, 6, 2)
    ]),
    {ok, First} = ?A:read_all_backwards(Config, ?POSITION_END, 4),
    {Messages, Page, Count} = read_backwards_until_end(Config, First, First#read_all_page.messages, 0),
    true = Count < 20,
    backward = Page#read_all_page.direction,
    true = Page#read_all_page.is_end,
    assert_messages(Messages, Expected).

'Can_read_all_backwards_without_prefetch'(Config) ->
    lazy_all(Config, backward).

'When_read_all_forwards__seed_3_from_0_max_3'(Config) ->
    when_read_all_forwards(Config, 3, 0, 3, 3, 0, 3).

'When_read_all_forwards__seed_3_from_0_max_4'(Config) ->
    when_read_all_forwards(Config, 3, 0, 4, 3, 0, 3).

'When_read_all_forwards__seed_3_from_0_max_2'(Config) ->
    when_read_all_forwards(Config, 3, 0, 2, 2, 0, 2).

'When_read_all_forwards__seed_3_from_1_max_2'(Config) ->
    when_read_all_forwards(Config, 3, 1, 2, 2, 1, 3).

'When_read_all_forwards__seed_3_from_2_max_1'(Config) ->
    when_read_all_forwards(Config, 3, 2, 1, 1, 2, 3).

'When_read_all_forwards__seed_3_from_3_max_1'(Config) ->
    when_read_all_forwards(Config, 3, 3, 1, 0, 3, 3).

'When_read_all_backwards__seed_3_from_end_max_1'(Config) ->
    when_read_all_backwards(Config, 3, ?POSITION_END, 1, 1, 2, 1).

'When_read_all_backwards__seed_3_from_2_max_1'(Config) ->
    when_read_all_backwards(Config, 3, 2, 1, 1, 2, 1).

'When_read_all_backwards__seed_3_from_1_max_1'(Config) ->
    when_read_all_backwards(Config, 3, 1, 1, 1, 1, 0).

'When_read_all_backwards__seed_3_from_0_max_1'(Config) ->
    when_read_all_backwards(Config, 3, 0, 1, 1, 0, 0).

'When_read_all_backwards__seed_3_from_end_max_3'(Config) ->
    when_read_all_backwards(Config, 3, ?POSITION_END, 3, 3, 2, 0).

'When_read_all_backwards__seed_3_from_end_max_4'(Config) ->
    when_read_all_backwards(Config, 3, ?POSITION_END, 4, 3, 2, 0).

'When_read_all_backwards__seed_0_from_end_max_1'(Config) ->
    when_read_all_backwards(Config, 0, ?POSITION_END, 1, 0, 0, 0).

'When_read_all_forwards_with_url_encodable_stream__slash'(Config) ->
    url_forwards(Config, "stream/1").

'When_read_all_forwards_with_url_encodable_stream__percent'(Config) ->
    url_forwards(Config, "stream%1").

'When_read_all_backwards_with_url_encodable_stream__slash'(Config) ->
    url_backwards(Config, "stream/1").

'When_read_all_backwards_with_url_encodable_stream__percent'(Config) ->
    url_backwards(Config, "stream%1").

when_read_all_forwards(Config, Seed, From, Max, ExpectedCount, ExpectedFrom, ExpectedNext) ->
    seed_count(Config, Seed),
    {ok, Page} = ?A:read_all_forwards(Config, From, Max),
    ExpectedCount = length(Page#read_all_page.messages),
    ExpectedFrom = Page#read_all_page.from_position,
    ExpectedNext = Page#read_all_page.next_position.

when_read_all_backwards(Config, Seed, From, Max, ExpectedCount, ExpectedFrom, ExpectedNext) ->
    seed_count(Config, Seed),
    {ok, Page} = ?A:read_all_backwards(Config, From, Max),
    ExpectedCount = length(Page#read_all_page.messages),
    ExpectedFrom = Page#read_all_page.from_position,
    ExpectedNext = Page#read_all_page.next_position.

seed_count(_Config, 0) ->
    ok;
seed_count(Config, Seed) ->
    append(Config, "stream-1", ?A:messages(lists:seq(1, Seed))).

seed(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    ok = append(Config, "stream-2", ?A:messages([4, 5, 6])).

append(Config, StreamId, Messages) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, Messages),
    ok.

read_forwards_until_end(Page, Count) ->
    read_forwards_until_end(Page, Page#read_all_page.messages, Count).

read_forwards_until_end(#read_all_page{is_end = true} = Page, Messages, Count) ->
    {Messages, Page, Count};
read_forwards_until_end(Page, Messages, Count) when Count >= 20 ->
    {Messages, Page, Count};
read_forwards_until_end(Page, Messages, Count) ->
    {ok, Next} = sql_stream_store:read_next(Page),
    read_forwards_until_end(Next, Messages ++ Next#read_all_page.messages, Count + 1).

read_backwards_until_end(_Config, #read_all_page{is_end = true} = Page, Messages, Count) ->
    {Messages, Page, Count};
read_backwards_until_end(_Config, Page, Messages, Count) when Count >= 20 ->
    {Messages, Page, Count};
read_backwards_until_end(Config, Page, Messages, Count) ->
    {ok, Next} = ?A:read_all_backwards(Config, Page#read_all_page.next_position, 10),
    read_backwards_until_end(
        Config,
        Next,
        Messages ++ Next#read_all_page.messages,
        Count + 1
    ).

lazy_all(Config, Direction) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    {ok, Page} = case Direction of
        forward ->
            ?A:read_all_forwards(Config, ?POSITION_START, 4, false);
        backward ->
            ?A:read_all_backwards(Config, ?POSITION_END, 4, false)
    end,
    3 = length(Page#read_all_page.messages),
    lists:foreach(
        fun(Message) ->
            undefined = Message#stream_message.json_data,
            {Module, Function, Args} = Message#stream_message.get_json_data,
            true = is_atom(Module) andalso is_atom(Function) andalso is_list(Args),
            {ok, Data} = sql_stream_store:get_json_data(Message),
            true = is_binary(Data) andalso Data =/= <<>>
        end,
        Page#read_all_page.messages
    ).

expected(StreamId, MessageNumber, Version) ->
    #{
        stream_id => StreamId,
        message_id => ?A:message_id(MessageNumber),
        version => Version,
        type => <<"type">>,
        json_data => ?DEFAULT_JSON_DATA,
        json_metadata => ?DEFAULT_JSON_METADATA
    }.

assert_messages(Messages, Expected) ->
    ExpectedCount = length(Expected),
    ExpectedCount = length(Messages),
    lists:foreach(
        fun({Message, Exp}) -> assert_message(Message, Exp) end,
        lists:zip(Messages, Expected)
    ).

assert_message(Message, Expected) ->
    MessageId = maps:get(message_id, Expected),
    MessageId = Message#stream_message.message_id,
    StreamId = maps:get(stream_id, Expected),
    StreamId = Message#stream_message.stream_id,
    Version = maps:get(version, Expected),
    Version = Message#stream_message.stream_version,
    Type = maps:get(type, Expected),
    Type = Message#stream_message.type,
    {ok, JsonData} = sql_stream_store:get_json_data(Message),
    true = json:decode(maps:get(json_data, Expected)) =:= json:decode(JsonData),
    true = json:decode(maps:get(json_metadata, Expected)) =:= json:decode(Message#stream_message.json_metadata).

url_forwards(Config, StreamId) ->
    ok = append(Config, StreamId, ?A:messages([1])),
    {ok, Page} = ?A:read_all_forwards(Config, ?POSITION_START, 1),
    [Message] = Page#read_all_page.messages,
    StreamIdBin = unicode:characters_to_binary(StreamId),
    StreamIdBin = Message#stream_message.stream_id.

url_backwards(Config, StreamId) ->
    ok = append(Config, StreamId, ?A:messages([1])),
    {ok, Page} = ?A:read_all_backwards(Config, ?POSITION_END, 1),
    [Message] = Page#read_all_page.messages,
    StreamIdBin = unicode:characters_to_binary(StreamId),
    StreamIdBin = Message#stream_message.stream_id.

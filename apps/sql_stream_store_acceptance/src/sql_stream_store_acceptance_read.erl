%%%-------------------------------------------------------------------
%% @doc Read-stream acceptance cases. One function per C# Fact or
%% Theory row, including the prefetch-off reads.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_read).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'Can_read_streams_forwards_with_prefetch__stream_1_start_2'/1,
    'Can_read_streams_forwards_with_prefetch__not_exist'/1,
    'Can_read_streams_forwards_with_prefetch__stream_2_from_1'/1,
    'Can_read_streams_forwards_without_prefetch'/1,
    'Can_read_whole_stream_forwards_without_prefetch'/1,
    'Can_read_next_page_past_end_of_stream'/1,
    'Can_read_all_messages'/1,
    'Can_read_streams_backwards_with_prefetch__end_1'/1,
    'Can_read_streams_backwards_with_prefetch__end_2'/1,
    'Can_read_streams_backwards_with_prefetch__end_4'/1,
    'Can_read_streams_backwards_without_prefetch'/1,
    'Can_read_stream_backwards_without_prefetch'/1,
    'Can_read_empty_stream_backwards__prefetch'/1,
    'Can_read_empty_stream_backwards__no_prefetch'/1,
    'Can_read_empty_stream_forwards__prefetch'/1,
    'Can_read_empty_stream_forwards__no_prefetch'/1,
    'When_read_non_exist_stream_forwards_then_should_get_StreamNotFound'/1,
    'When_read_non_exist_stream_backwards_then_should_get_StreamNotFound'/1,
    'When_read_deleted_stream_forwards_then_should_get_StreamNotFound'/1,
    'When_read_deleted_stream_backwards_then_should_get_StreamNotFound'/1,
    'Can_read_stream_backwards_starting_past_end_of_stream__0'/1,
    'Can_read_stream_backwards_starting_past_end_of_stream__1'/1,
    'When_read_stream_forwards_with_url_encodable_stream__slash'/1,
    'When_read_stream_forwards_with_url_encodable_stream__percent'/1,
    'When_read_stream_backwards_with_url_encodable_stream__slash'/1,
    'When_read_stream_backwards_with_url_encodable_stream__percent'/1
]).

-define(A, sql_stream_store_acceptance).
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'Can_read_streams_forwards_with_prefetch__stream_1_start_2'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => 0,
            next => 2,
            last => 2,
            direction => forward,
            is_end => false,
            messages => [
                expected(<<"stream-1">>, 1, 0),
                expected(<<"stream-1">>, 2, 1)
            ]
        }
    ).

'Can_read_streams_forwards_with_prefetch__not_exist'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_forwards(Config, "not-exist", 1, 2),
        #{
            stream_id => <<"not-exist">>,
            status => stream_not_found,
            from => 1,
            next => -1,
            last => -1,
            direction => forward,
            is_end => true,
            messages => []
        }
    ).

'Can_read_streams_forwards_with_prefetch__stream_2_from_1'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_forwards(Config, "stream-2", 1, 2),
        #{
            stream_id => <<"stream-2">>,
            status => success,
            from => 1,
            next => 3,
            last => 2,
            direction => forward,
            is_end => true,
            messages => [
                expected(<<"stream-2">>, 5, 1),
                expected(<<"stream-2">>, 6, 2)
            ]
        }
    ).

'Can_read_streams_forwards_without_prefetch'(Config) ->
    seed(Config),
    assert_lazy_page(
        read_stream(Config, forward, "stream-1", ?STREAM_VERSION_START, 2),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => 0,
            next => 2,
            last => 2,
            direction => forward,
            is_end => false,
            messages => [
                expected(<<"stream-1">>, 1, 0),
                expected(<<"stream-1">>, 2, 1)
            ]
        }
    ),
    assert_page(
        read_stream(Config, forward, "not-exist", 1, 2),
        #{
            stream_id => <<"not-exist">>,
            status => stream_not_found,
            from => 1,
            next => -1,
            last => -1,
            direction => forward,
            is_end => true,
            messages => []
        }
    ),
    assert_lazy_page(
        read_stream(Config, forward, "stream-2", 1, 2),
        #{
            stream_id => <<"stream-2">>,
            status => success,
            from => 1,
            next => 3,
            last => 2,
            direction => forward,
            is_end => true,
            messages => [
                expected(<<"stream-2">>, 5, 1),
                expected(<<"stream-2">>, 6, 2)
            ]
        }
    ).

'Can_read_whole_stream_forwards_without_prefetch'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    {ok, Page} = read_stream(Config, forward, "stream-1", ?STREAM_VERSION_START, 5),
    assert_lazy_bodies(Page#read_stream_page.messages).

'Can_read_next_page_past_end_of_stream'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4),
    {ok, Next} = sql_stream_store:read_next(Page),
    0 = length(Next#read_stream_page.messages).

'Can_read_all_messages'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    3 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 2147483647)).

'Can_read_streams_backwards_with_prefetch__end_1'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_backwards(Config, "stream-1", ?STREAM_VERSION_END, 1),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => 1,
            last => 2,
            direction => backward,
            is_end => false,
            messages => [expected(<<"stream-1">>, 3, 2)]
        }
    ).

'Can_read_streams_backwards_with_prefetch__end_2'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_backwards(Config, "stream-1", ?STREAM_VERSION_END, 2),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => 0,
            last => 2,
            direction => backward,
            is_end => false,
            messages => [
                expected(<<"stream-1">>, 3, 2),
                expected(<<"stream-1">>, 2, 1)
            ]
        }
    ).

'Can_read_streams_backwards_with_prefetch__end_4'(Config) ->
    seed(Config),
    assert_page(
        ?A:read_backwards(Config, "stream-1", ?STREAM_VERSION_END, 4),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => -1,
            last => 2,
            direction => backward,
            is_end => true,
            messages => [
                expected(<<"stream-1">>, 3, 2),
                expected(<<"stream-1">>, 2, 1),
                expected(<<"stream-1">>, 1, 0)
            ]
        }
    ).

'Can_read_streams_backwards_without_prefetch'(Config) ->
    seed(Config),
    assert_lazy_page(
        read_stream(Config, backward, "stream-1", ?STREAM_VERSION_END, 1),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => 1,
            last => 2,
            direction => backward,
            is_end => false,
            messages => [expected(<<"stream-1">>, 3, 2)]
        }
    ),
    assert_lazy_page(
        read_stream(Config, backward, "stream-1", ?STREAM_VERSION_END, 2),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => 0,
            last => 2,
            direction => backward,
            is_end => false,
            messages => [
                expected(<<"stream-1">>, 3, 2),
                expected(<<"stream-1">>, 2, 1)
            ]
        }
    ),
    assert_lazy_page(
        read_stream(Config, backward, "stream-1", ?STREAM_VERSION_END, 4),
        #{
            stream_id => <<"stream-1">>,
            status => success,
            from => -1,
            next => -1,
            last => 2,
            direction => backward,
            is_end => true,
            messages => [
                expected(<<"stream-1">>, 3, 2),
                expected(<<"stream-1">>, 2, 1),
                expected(<<"stream-1">>, 1, 0)
            ]
        }
    ).

'Can_read_stream_backwards_without_prefetch'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    {ok, Page} = read_stream(Config, backward, "stream-1", ?STREAM_VERSION_END, 5),
    assert_lazy_bodies(Page#read_stream_page.messages).

'Can_read_empty_stream_backwards__prefetch'(Config) ->
    empty_backwards(Config, true).

'Can_read_empty_stream_backwards__no_prefetch'(Config) ->
    empty_backwards(Config, false).

'Can_read_empty_stream_forwards__prefetch'(Config) ->
    empty_forwards(Config, true).

'Can_read_empty_stream_forwards__no_prefetch'(Config) ->
    empty_forwards(Config, false).

'When_read_non_exist_stream_forwards_then_should_get_StreamNotFound'(Config) ->
    {ok, Page} = ?A:read_forwards(Config, "stream-does-not-exist", ?STREAM_VERSION_START, 1),
    stream_not_found = Page#read_stream_page.status.

'When_read_non_exist_stream_backwards_then_should_get_StreamNotFound'(Config) ->
    {ok, Page} = ?A:read_backwards(Config, "stream-does-not-exist", ?STREAM_VERSION_END, 1),
    stream_not_found = Page#read_stream_page.status.

'When_read_deleted_stream_forwards_then_should_get_StreamNotFound'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY),
    {ok, Page} = ?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 1),
    stream_not_found = Page#read_stream_page.status.

'When_read_deleted_stream_backwards_then_should_get_StreamNotFound'(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY),
    {ok, Page} = ?A:read_backwards(Config, "stream-1", ?STREAM_VERSION_START, 1),
    stream_not_found = Page#read_stream_page.status.

'Can_read_stream_backwards_starting_past_end_of_stream__0'(Config) ->
    past_end(Config, 0).

'Can_read_stream_backwards_starting_past_end_of_stream__1'(Config) ->
    past_end(Config, 1).

'When_read_stream_forwards_with_url_encodable_stream__slash'(Config) ->
    url_forwards(Config, "stream/1").

'When_read_stream_forwards_with_url_encodable_stream__percent'(Config) ->
    url_forwards(Config, "stream%1").

'When_read_stream_backwards_with_url_encodable_stream__slash'(Config) ->
    url_backwards(Config, "stream/1").

'When_read_stream_backwards_with_url_encodable_stream__percent'(Config) ->
    url_backwards(Config, "stream%1").

seed(Config) ->
    ok = append(Config, "stream-1", ?A:messages([1, 2, 3])),
    ok = append(Config, "stream-2", ?A:messages([4, 5, 6])).

append(Config, StreamId, Messages) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, Messages),
    ok.

expected(StreamId, MessageNumber, Version) ->
    #{
        stream_id => StreamId,
        message_id => ?A:message_id(MessageNumber),
        version => Version,
        type => <<"type">>,
        json_data => ?DEFAULT_JSON_DATA,
        json_metadata => ?DEFAULT_JSON_METADATA
    }.

assert_page({ok, Page}, Expected) ->
    From = maps:get(from, Expected),
    From = Page#read_stream_page.from_stream_version,
    Last = maps:get(last, Expected),
    Last = Page#read_stream_page.last_stream_version,
    Next = maps:get(next, Expected),
    Next = Page#read_stream_page.next_stream_version,
    Direction = maps:get(direction, Expected),
    Direction = Page#read_stream_page.direction,
    IsEnd = maps:get(is_end, Expected),
    IsEnd = Page#read_stream_page.is_end,
    Status = maps:get(status, Expected),
    Status = Page#read_stream_page.status,
    StreamId = maps:get(stream_id, Expected),
    StreamId = Page#read_stream_page.stream_id,
    ExpectedMessages = maps:get(messages, Expected),
    MessageCount = length(ExpectedMessages),
    MessageCount = length(Page#read_stream_page.messages),
    lists:foreach(
        fun({Message, Exp}) -> assert_message(Message, Exp) end,
        lists:zip(Page#read_stream_page.messages, ExpectedMessages)
    ).

read_stream(Config, forward, StreamId, From, Count) ->
    sql_stream_store:read_stream_forwards(
        ?A:store(Config),
        ?A:to_bin(StreamId),
        From,
        Count,
        false
    );
read_stream(Config, backward, StreamId, From, Count) ->
    sql_stream_store:read_stream_backwards(
        ?A:store(Config),
        ?A:to_bin(StreamId),
        From,
        Count,
        false
    ).

assert_lazy_page({ok, Page}, Expected) ->
    assert_page({ok, Page#read_stream_page{messages = []}}, Expected#{messages => []}),
    ExpectedMessages = maps:get(messages, Expected),
    ExpectedCount = length(ExpectedMessages),
    ExpectedCount = length(Page#read_stream_page.messages),
    lists:foreach(
        fun({Message, Exp}) -> assert_lazy_message(Message, Exp) end,
        lists:zip(Page#read_stream_page.messages, ExpectedMessages)
    ).

assert_lazy_message(Message, Expected) ->
    undefined = Message#stream_message.json_data,
    true = lazy_json_continuation(Message#stream_message.get_json_data),
    {ok, Data} = sql_stream_store:get_json_data(Message),
    true = json:decode(maps:get(json_data, Expected)) =:= json:decode(Data),
    true = json:decode(maps:get(json_metadata, Expected)) =:=
        json:decode(Message#stream_message.json_metadata),
    MessageId = maps:get(message_id, Expected),
    MessageId = Message#stream_message.message_id,
    StreamId = maps:get(stream_id, Expected),
    StreamId = Message#stream_message.stream_id,
    Version = maps:get(version, Expected),
    Version = Message#stream_message.stream_version,
    Type = maps:get(type, Expected),
    Type = Message#stream_message.type.

lazy_json_continuation({Module, Function, Args})
    when is_atom(Module), is_atom(Function), is_list(Args) ->
    true;
lazy_json_continuation(_) ->
    false.

assert_lazy_bodies(Messages) ->
    true = Messages =/= [],
    lists:foreach(
        fun(Message) ->
            undefined = Message#stream_message.json_data,
            {ok, Data} = sql_stream_store:get_json_data(Message),
            true = is_binary(Data) andalso Data =/= <<>>
        end,
        Messages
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
    true = json:decode(maps:get(json_data, Expected)) =:= json:decode(Message#stream_message.json_data),
    true = json:decode(maps:get(json_metadata, Expected)) =:= json:decode(Message#stream_message.json_metadata).

empty_backwards(Config, Prefetch) ->
    ok = append(Config, "stream-1", []),
    {ok, Page} = sql_stream_store:read_stream_backwards(
        ?A:store(Config),
        <<"stream-1">>,
        ?STREAM_VERSION_END,
        1,
        Prefetch
    ),
    success = Page#read_stream_page.status,
    [] = Page#read_stream_page.messages,
    -1 = Page#read_stream_page.from_stream_version,
    true = Page#read_stream_page.is_end,
    -1 = Page#read_stream_page.last_stream_version,
    -1 = Page#read_stream_page.last_stream_position,
    -1 = Page#read_stream_page.next_stream_version,
    backward = Page#read_stream_page.direction,
    <<"stream-1">> = Page#read_stream_page.stream_id.

empty_forwards(Config, Prefetch) ->
    ok = append(Config, "stream-1", []),
    {ok, Page} = sql_stream_store:read_stream_forwards(
        ?A:store(Config),
        <<"stream-1">>,
        ?STREAM_VERSION_START,
        1,
        Prefetch
    ),
    success = Page#read_stream_page.status,
    [] = Page#read_stream_page.messages,
    0 = Page#read_stream_page.from_stream_version,
    true = Page#read_stream_page.is_end,
    -1 = Page#read_stream_page.last_stream_version,
    -1 = Page#read_stream_page.last_stream_position,
    0 = Page#read_stream_page.next_stream_version,
    forward = Page#read_stream_page.direction,
    <<"stream-1">> = Page#read_stream_page.stream_id.

past_end(Config, FromVersion) ->
    ok = append(Config, "stream-1", []),
    {ok, Page} = ?A:read_backwards(Config, "stream-1", FromVersion, 1),
    success = Page#read_stream_page.status,
    [] = Page#read_stream_page.messages,
    true = Page#read_stream_page.is_end.

url_forwards(Config, StreamId) ->
    ok = append(Config, StreamId, ?A:messages([1])),
    {ok, Page} = ?A:read_forwards(Config, StreamId, ?STREAM_VERSION_START, 1),
    [Message] = Page#read_stream_page.messages,
    StreamIdBin = unicode:characters_to_binary(StreamId),
    StreamIdBin = Message#stream_message.stream_id.

url_backwards(Config, StreamId) ->
    ok = append(Config, StreamId, ?A:messages([1])),
    {ok, Page} = ?A:read_backwards(Config, StreamId, ?STREAM_VERSION_END, 1),
    [Message] = Page#read_stream_page.messages,
    StreamIdBin = unicode:characters_to_binary(StreamId),
    StreamIdBin = Message#stream_message.stream_id.

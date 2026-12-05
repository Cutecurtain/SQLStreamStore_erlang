%%%-------------------------------------------------------------------
%% @doc Stream-limit acceptance cases. One function per live C# Fact
%% or Theory row in AcceptanceTests.StreamLimits.cs.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_stream_limits).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__no_stream'/1,
    'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__any'/1,
    'When_empty_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__empty_stream'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__1_1'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__2_2'/1,
    'When_stream_max_count_is_set_then_stream_should_have_max_count__6_4'/1,
    'When_stream_has_expired_messages_and_read_forwards_then_should_not_get_expired_messages'/1,
    'When_stream_has_expired_messages_and_read_backward_then_should_not_get_expired_messages'/1,
    'When_streams_have_expired_messages_and_read_all_forwards_then_should_not_get_expired_messages'/1,
    'When_streams_have_expired_messages_and_read_all_backwards_then_should_not_get_expired_messages'/1
]).

-define(A, sql_stream_store_acceptance).
-define(T0, {{2016, 1, 1}, {0, 0, 0}}).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__no_stream'(Config) ->
    append_exceeds_max_count(Config, ?EXPECTED_VERSION_NO_STREAM).

'When_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__any'(Config) ->
    append_exceeds_max_count(Config, ?EXPECTED_VERSION_ANY).

'When_empty_stream_has_max_count_and_append_exceeds_then_should_maintain_max_count__empty_stream'(Config) ->
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, undefined, 2, <<"meta">>),
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, []),
    {ok, _} = ?A:append(
        Config,
        "stream-1",
        ?EXPECTED_VERSION_EMPTY_STREAM,
        ?A:messages([1, 2, 3, 4])
    ),
    2 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4)).

'When_stream_max_count_is_set_then_stream_should_have_max_count__1_1'(Config) ->
    max_count_after_append(Config, 1, 1).

'When_stream_max_count_is_set_then_stream_should_have_max_count__2_2'(Config) ->
    max_count_after_append(Config, 2, 2).

'When_stream_max_count_is_set_then_stream_should_have_max_count__6_4'(Config) ->
    max_count_after_append(Config, 6, 4).

'When_stream_has_expired_messages_and_read_forwards_then_should_not_get_expired_messages'(Config) ->
    ok = append_aged(Config, "stream-1"),
    4 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 8)).

'When_stream_has_expired_messages_and_read_backward_then_should_not_get_expired_messages'(Config) ->
    ok = append_aged(Config, "stream-1"),
    4 = ?A:message_count(?A:read_backwards(Config, "stream-1", ?STREAM_VERSION_END, 8)).

'When_streams_have_expired_messages_and_read_all_forwards_then_should_not_get_expired_messages'(Config) ->
    ok = append_aged_streams(Config),
    {ok, Page} = ?A:read_all_forwards(Config, ?POSITION_START, 20),
    2 = count_stream(Page, "stream-1"),
    4 = count_stream(Page, "streamId-2").

'When_streams_have_expired_messages_and_read_all_backwards_then_should_not_get_expired_messages'(Config) ->
    ok = append_aged_streams(Config),
    {ok, Page} = ?A:read_all_backwards(Config, ?POSITION_END, 20),
    2 = count_stream(Page, "stream-1"),
    4 = count_stream(Page, "streamId-2").

append_exceeds_max_count(Config, ExpectedVersion) ->
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, undefined, 2, <<"meta">>),
    {ok, _} = ?A:append(Config, "stream-1", ExpectedVersion, ?A:messages([1, 2, 3, 4])),
    2 = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4)).

max_count_after_append(Config, MaxCount, ExpectedLength) ->
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3, 4])),
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, undefined, MaxCount, <<"meta">>),
    ExpectedLength = ?A:message_count(?A:read_forwards(Config, "stream-1", ?STREAM_VERSION_START, 4)).

append_aged(Config, StreamId) ->
    Clock = freeze(Config),
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3, 4])),
    advance(Clock, 60),
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_ANY, ?A:messages([5, 6, 7, 8])),
    {ok, _} = ?A:set_metadata(Config, StreamId, ?EXPECTED_VERSION_ANY, 30, undefined, <<"meta">>),
    ok.

append_aged_streams(Config) ->
    Clock = freeze(Config),
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2])),
    {ok, _} = ?A:append(Config, "streamId-2", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3, 4])),
    advance(Clock, 60),
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([5, 6])),
    {ok, _} = ?A:append(Config, "streamId-2", ?EXPECTED_VERSION_ANY, ?A:messages([5, 6, 7, 8])),
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, 30, undefined, <<"meta">>),
    {ok, _} = ?A:set_metadata(Config, "streamId-2", ?EXPECTED_VERSION_ANY, 30, undefined, <<"meta">>),
    ok.

count_stream(#read_all_page{messages = Messages}, StreamId) ->
    Bin = ?A:to_bin(StreamId),
    length([Message || Message <- Messages, Message#stream_message.stream_id =:= Bin]).

freeze(Config) ->
    Ref = atomics:new(1, [{signed, true}]),
    atomics:put(Ref, 1, utc_us(?T0)),
    ok = ?A:set_utc_now(Config, fun() -> atomics:get(Ref, 1) end),
    Ref.

advance(Ref, Seconds) ->
    atomics:add(Ref, 1, Seconds * 1000000).

utc_us({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, S}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    (Seconds - Epoch) * 1000000.

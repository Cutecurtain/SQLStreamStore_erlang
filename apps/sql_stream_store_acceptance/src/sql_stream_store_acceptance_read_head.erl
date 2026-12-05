%%%-------------------------------------------------------------------
%% @doc Read-head acceptance cases. One function per live C# Fact.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_read_head).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'Given_empty_store_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_messages_then_can_get_head_position'/1,
    'Given_no_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_no_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_version_then_returns_expected_result'/1
]).

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'Given_empty_store_when_get_head_position_Then_should_be_minus_one'(Config) ->
    {ok, -1} = ?A:head_position(Config).

'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'(Config) ->
    ok = append_empty(Config, "stream-1"),
    {ok, -1} = ?A:head_position(Config).

'Given_store_with_messages_then_can_get_head_position'(Config) ->
    ok = append(Config, "stream-1", [1, 2, 3]),
    {ok, 2} = ?A:head_position(Config).

'Given_no_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    ok = append(Config, "other-stream", [1]),
    {ok, -1} = ?A:stream_head_position(Config, "this-stream").

'Given_no_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    ok = append(Config, "other-stream", [1]),
    {ok, -1} = ?A:stream_head_version(Config, "this-stream").

'Given_empty_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    ok = append_empty(Config, "this-stream"),
    {ok, -1} = ?A:stream_head_position(Config, "this-stream").

'Given_empty_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    ok = append_empty(Config, "this-stream"),
    {ok, -1} = ?A:stream_head_version(Config, "this-stream").

'Given_filled_stream_when_get_head_position_then_returns_expected_result'(Config) ->
    ok = append(Config, "this-stream", [1, 2, 3]),
    {ok, 2} = ?A:stream_head_position(Config, "this-stream").

'Given_filled_stream_when_get_head_version_then_returns_expected_result'(Config) ->
    ok = append(Config, "this-stream", [1, 2, 3]),
    {ok, 2} = ?A:stream_head_version(Config, "this-stream").

append(Config, StreamId, Numbers) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages(Numbers)),
    ok.

append_empty(Config, StreamId) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, []),
    ok.

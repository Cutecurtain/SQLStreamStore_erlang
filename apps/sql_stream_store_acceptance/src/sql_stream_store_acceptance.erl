%%%-------------------------------------------------------------------
%% @doc Shared helpers for acceptance cases.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    store/1,
    min_position/1,
    messages/1,
    message_id/1,
    append/4,
    read_forwards/4,
    read_backwards/4,
    version/1,
    position/1,
    message_count/1
]).

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

min_position(Config) ->
    maps:get(min_position, proplists:get_value(fixture, Config)).

messages(Numbers) ->
    [
        #new_stream_message{
            message_id = message_id(Number),
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        }
        || Number <- Numbers
    ].

message_id(Number) ->
    Suffix = integer_to_binary(Number),
    Pad = 12 - byte_size(Suffix),
    <<"00000000-0000-0000-0000-", (binary:copy(<<"0">>, Pad))/binary, Suffix/binary>>.

append(Config, StreamId, ExpectedVersion, Messages) ->
    sql_stream_store:append_to_stream(store(Config), to_bin(StreamId), ExpectedVersion, Messages).

read_forwards(Config, StreamId, FromVersion, MaxCount) ->
    sql_stream_store:read_stream_forwards(store(Config), to_bin(StreamId), FromVersion, MaxCount, true).

read_backwards(Config, StreamId, FromVersion, MaxCount) ->
    sql_stream_store:read_stream_backwards(store(Config), to_bin(StreamId), FromVersion, MaxCount, true).

version({ok, #append_result{current_version = Version}}) ->
    Version.

position({ok, #append_result{current_position = Position}}) ->
    Position.

message_count({ok, #read_stream_page{messages = Messages}}) ->
    length(Messages).

to_bin(Bin) when is_binary(Bin) ->
    Bin;
to_bin(List) when is_list(List) ->
    unicode:characters_to_binary(List).

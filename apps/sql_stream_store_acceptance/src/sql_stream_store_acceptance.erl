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
    message/1,
    message_id/1,
    to_bin/1,
    append/4,
    read_forwards/4,
    read_backwards/4,
    read_all_forwards/3,
    read_all_forwards/4,
    read_all_backwards/3,
    read_all_backwards/4,
    head_position/1,
    stream_head_position/2,
    stream_head_version/2,
    set_disable_deletion_tracking/2,
    set_utc_now/2,
    set_metadata/6,
    get_metadata/2,
    version/1,
    position/1,
    message_count/1
]).

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

min_position(Config) ->
    maps:get(min_position, proplists:get_value(fixture, Config)).

messages(Numbers) ->
    [message(Number) || Number <- Numbers].

message(Number) ->
    #new_stream_message{
        message_id = message_id(Number),
        type = <<"type">>,
        json_data = ?DEFAULT_JSON_DATA,
        json_metadata = ?DEFAULT_JSON_METADATA
    }.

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

read_all_forwards(Config, From, MaxCount) ->
    read_all_forwards(Config, From, MaxCount, true).

read_all_forwards(Config, From, MaxCount, Prefetch) ->
    sql_stream_store:read_all_forwards(store(Config), From, MaxCount, Prefetch).

read_all_backwards(Config, From, MaxCount) ->
    read_all_backwards(Config, From, MaxCount, true).

read_all_backwards(Config, From, MaxCount, Prefetch) ->
    sql_stream_store:read_all_backwards(store(Config), From, MaxCount, Prefetch).

head_position(Config) ->
    sql_stream_store:read_head_position(store(Config)).

set_disable_deletion_tracking(Config, Value) when is_boolean(Value) ->
    Fixture = proplists:get_value(fixture, Config),
    Fun = maps:get(set_disable_deletion_tracking, Fixture),
    Fun(Value),
    ok.

%% Replace the fixture clock. The fun returns microseconds, matching
%% `erlang:system_time(microsecond)`. The store calls it on each operation.
set_utc_now(Config, Fun) when is_function(Fun, 0) ->
    Fixture = proplists:get_value(fixture, Config),
    Set = maps:get(set_utc_now, Fixture),
    Set(Fun),
    ok.

set_metadata(Config, StreamId, ExpectedVersion, MaxAge, MaxCount, MetadataJson) ->
    sql_stream_store:set_stream_metadata(
        store(Config),
        to_bin(StreamId),
        ExpectedVersion,
        MaxAge,
        MaxCount,
        MetadataJson
    ).

get_metadata(Config, StreamId) ->
    sql_stream_store:get_stream_metadata(store(Config), to_bin(StreamId)).

stream_head_position(Config, StreamId) ->
    sql_stream_store:read_stream_head_position(store(Config), to_bin(StreamId)).

stream_head_version(Config, StreamId) ->
    sql_stream_store:read_stream_head_version(store(Config), to_bin(StreamId)).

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

%%%-------------------------------------------------------------------
%% @doc Shared metadata message identity.
%%
%% Every store appends one `$stream-metadata` message. The JSON and the
%% UUID v5 are part of the stream, so they must not be copied per store.
%% A bare stream id and `$$` ++ that id hash to different message ids.
%% The input is always the metadata stream's original id.
%%
%% Key order is `StreamId`, `MaxAge`, `MaxCount`, `MetaJson`. Nulls are
%% JSON `null`. The hash input is that text, then the expected version
%% as a little-signed 32-bit integer, then the metadata stream id.
%% Namespace is `8D1E0B02-0D78-408E-8211-F899BE6F8AA2`, already in
%% network order (`Guid.ToByteArray` then `SwapByteOrder`).
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_metadata).

-export([json/4, message_id/3]).

-define(METADATA_NAMESPACE, <<
    16#8D, 16#1E, 16#0B, 16#02, 16#0D, 16#78, 16#40, 16#8E,
    16#82, 16#11, 16#F8, 16#99, 16#BE, 16#6F, 16#8A, 16#A2
>>).

-spec json(binary(), integer() | undefined | null, integer() | undefined | null, binary() | undefined | null) ->
    binary().
json(StreamId, MaxAge, MaxCount, MetaJson) when is_binary(StreamId) ->
    iolist_to_binary([
        <<"{\"StreamId\":">>, sql_stream_store_json:string(StreamId),
        <<",\"MaxAge\":">>, number_or_null(MaxAge),
        <<",\"MaxCount\":">>, number_or_null(MaxCount),
        <<",\"MetaJson\":">>, string_or_null(MetaJson),
        <<"}">>
    ]).

%% `MetaStreamId` is `$$` ++ the original stream id, not the original
%% and not a storage hash.
-spec message_id(binary(), integer(), binary()) -> binary().
message_id(MetaStreamId, ExpectedVersion, Json)
    when is_binary(MetaStreamId), is_integer(ExpectedVersion), is_binary(Json) ->
    Version = <<ExpectedVersion:32/little-signed>>,
    Source = <<Json/binary, Version/binary, MetaStreamId/binary>>,
    <<Hash:16/binary, _/binary>> = crypto:hash(sha, <<?METADATA_NAMESPACE/binary, Source/binary>>),
    uuid_v5(Hash).

number_or_null(undefined) ->
    <<"null">>;
number_or_null(null) ->
    <<"null">>;
number_or_null(N) when is_integer(N) ->
    integer_to_binary(N).

string_or_null(undefined) ->
    <<"null">>;
string_or_null(null) ->
    <<"null">>;
string_or_null(Bin) when is_binary(Bin) ->
    sql_stream_store_json:string(Bin);
string_or_null(List) when is_list(List) ->
    sql_stream_store_json:string(unicode:characters_to_binary(List)).

uuid_v5(<<B0:8, B1:8, B2:8, B3:8, B4:8, B5:8, B6:8, B7:8, B8:8, Rest:7/binary>>) ->
    B6b = (B6 band 16#0F) bor 16#50,
    B8b = (B8 band 16#3F) bor 16#80,
    format_uuid(<<B0:8, B1:8, B2:8, B3:8, B4:8, B5:8, B6b:8, B7:8, B8b:8, Rest/binary>>).

format_uuid(<<A:32, B:16, C:16, D:16, E:48>>) ->
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").

%% The dashed id is lowercase. Hashing the bare stream id is a different
%% message, which is the MSSQL/Postgres split this module closes.
message_id_uses_metadata_stream_id_test() ->
    Json = json(<<"orders">>, 60, 10, <<"{\"a\":1}">>),
    <<"{\"StreamId\":\"orders\",\"MaxAge\":60,\"MaxCount\":10,\"MetaJson\":\"{\\\"a\\\":1}\"}">> = Json,
    WithPrefix = message_id(<<"$$orders">>, -2, Json),
    WithoutPrefix = message_id(<<"orders">>, -2, Json),
    true = WithPrefix =/= WithoutPrefix,
    true = is_dashed_uuid(WithPrefix),
    WithPrefix = message_id(<<"$$orders">>, -2, Json).

nulls_stay_in_the_hash_input_test() ->
    <<"{\"StreamId\":\"s\",\"MaxAge\":null,\"MaxCount\":null,\"MetaJson\":null}">> =
        json(<<"s">>, undefined, null, undefined).

is_dashed_uuid(<<A:8/binary, $-, B:4/binary, $-, C:4/binary, $-, D:4/binary, $-, E:12/binary>>) ->
    hex(A) andalso hex(B) andalso hex(C) andalso hex(D) andalso hex(E).

hex(<<>>) ->
    true;
hex(<<C, Rest/binary>>) when C >= $0, C =< $9; C >= $a, C =< $f ->
    hex(Rest);
hex(_) ->
    false.

-endif.

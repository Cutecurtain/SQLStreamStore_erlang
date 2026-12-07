%%%-------------------------------------------------------------------
%% @doc Stream-id encoding. Copied from `EncodedStreamId`.
%%
%% Replace `/` with the three characters `%2f`, then percent-encode
%% every byte that is not unreserved. `%` becomes `%25`, so a slash
%% becomes `%252f`. Do not call the HAL module. The same bytes live
%% there. A runtime dependency on the server is the wrong direction.
%%
%% `percent_encode/1` is the unreserved set. List `p` and `c` use it
%% later. Do not encode read-query `d`, `p`, or `m`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_encode).

-export([encode_stream_id/1, percent_encode/1]).

-spec encode_stream_id(binary()) -> binary().
encode_stream_id(Id) when is_binary(Id) ->
    percent_encode(binary:replace(Id, <<"/">>, <<"%2f">>, [global])).

-spec percent_encode(binary()) -> binary().
percent_encode(Bin) when is_binary(Bin) ->
    << <<(encode_byte(B))/binary>> || <<B>> <= Bin >>.

encode_byte(B)
    when (B >= $A andalso B =< $Z);
         (B >= $a andalso B =< $z);
         (B >= $0 andalso B =< $9);
         B =:= $-; B =:= $_; B =:= $.; B =:= $~ ->
    <<B>>;
encode_byte(B) ->
    Hex = string:lowercase(integer_to_binary(B, 16)),
    Padded = case byte_size(Hex) of
        1 ->
            <<$0, Hex/binary>>;
        _ ->
            Hex
    end,
    <<$%, Padded/binary>>.

%%%-------------------------------------------------------------------
%% @doc Case-sensitive query parse.
%%
%% The raw query, including the leading `?` when it is non-empty, is
%% kept by the caller. Parsing does not rewrite it. `+` becomes space,
%% then percent-decode. A key with no `=` is present and empty. The
%% last duplicate wins.
%%
%% A `%` not followed by two hex digits is an error. The pipeline
%% catch turns that into a response. Do not kill the connection.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_query).

-export([parse/1]).

-spec parse(binary()) -> #{binary() => binary()}.
parse(<<>>) ->
    #{};
parse(<<$?, Qs/binary>>) ->
    parse_qs(Qs);
parse(Qs) when is_binary(Qs) ->
    parse_qs(Qs).

parse_qs(<<>>) ->
    #{};
parse_qs(Qs) ->
    lists:foldl(fun add_pair/2, #{}, binary:split(Qs, <<"&">>, [global])).

add_pair(<<>>, Acc) ->
    Acc;
add_pair(Part, Acc) ->
    {Key, Value} = pair(Part),
    Acc#{Key => Value}.

pair(Part) ->
    case binary:split(Part, <<"=">>) of
        [Key, Value] ->
            {decode(Key), decode(Value)};
        [Key] ->
            {decode(Key), <<>>}
    end.

decode(Bin) ->
    percent_decode(binary:replace(Bin, <<"+">>, <<" ">>, [global])).

percent_decode(Bin) ->
    percent_decode(Bin, <<>>).

percent_decode(<<>>, Acc) ->
    Acc;
percent_decode(<<$%, H1, H2, Rest/binary>>, Acc) ->
    case hex_byte(H1, H2) of
        error ->
            error(uri_format);
        Byte ->
            percent_decode(Rest, <<Acc/binary, Byte>>)
    end;
percent_decode(<<$%, _/binary>>, _Acc) ->
    error(uri_format);
percent_decode(<<C, Rest/binary>>, Acc) ->
    percent_decode(Rest, <<Acc/binary, C>>).

hex_byte(H1, H2) ->
    case {hex_digit(H1), hex_digit(H2)} of
        {A, B} when is_integer(A), is_integer(B) ->
            A * 16 + B;
        _ ->
            error
    end.

hex_digit(C) when C >= $0, C =< $9 ->
    C - $0;
hex_digit(C) when C >= $a, C =< $f ->
    C - $a + 10;
hex_digit(C) when C >= $A, C =< $F ->
    C - $A + 10;
hex_digit(_) ->
    error.

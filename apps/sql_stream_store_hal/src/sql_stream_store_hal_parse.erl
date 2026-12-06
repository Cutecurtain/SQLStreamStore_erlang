%%%-------------------------------------------------------------------
%% @doc Invariant int and `Guid.TryParse` forms used as route segments.
%%
%% Int parses: optional leading sign, leading and trailing space,
%% invariant digits. No thousands separator. No `1.0`. No hex. A
%% value outside the range is a failed parse, not a clamp.
%%
%% Guid forms, case-insensitive hex:
%%
%% * `dddddddd-dddd-dddd-dddd-dddddddddddd`
%% * 32 hex digits
%% * `{D}` and `(D)`
%% * `{0xdddddddd,0xdddd,0xdddd,{0xdd,0xdd,0xdd,0xdd,0xdd,0xdd,0xdd,0xdd}}`
%%
%% `00000000-0000-0000-0000-000000000000` is a successful parse. It is
%% the message-id branch, not a version. This module does not format
%% a guid. Links and stored ids are a later phase.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_parse).

-export([int32/1, int64/1, guid/1]).

-define(INT32_MIN, -2147483648).
-define(INT32_MAX, 2147483647).
-define(INT64_MIN, -9223372036854775808).
-define(INT64_MAX, 9223372036854775807).

-spec int32(binary()) -> {ok, integer()} | error.
int32(Bin) ->
    parse_int(Bin, ?INT32_MIN, ?INT32_MAX).

-spec int64(binary()) -> {ok, integer()} | error.
int64(Bin) ->
    parse_int(Bin, ?INT64_MIN, ?INT64_MAX).

-spec guid(binary()) -> boolean().
guid(Bin) when is_binary(Bin) ->
    try
        guid_form(string:trim(Bin))
    catch
        _:_ ->
            false
    end;
guid(_) ->
    false.

parse_int(Bin, Min, Max) when is_binary(Bin) ->
    case string:trim(Bin) of
        <<>> ->
            error;
        <<C, _/binary>> = Trimmed when C =:= $+; C =:= $-; C >= $0, C =< $9 ->
            try binary_to_integer(Trimmed) of
                N when N >= Min, N =< Max ->
                    {ok, N};
                _ ->
                    error
            catch
                _:_ ->
                    error
            end;
        _ ->
            error
    end;
parse_int(_, _, _) ->
    error.

guid_form(Bin) ->
    is_d(Bin) orelse is_n(Bin) orelse is_braced(Bin) orelse is_paren(Bin) orelse is_x(Bin).

is_d(<<A:8/binary, $-, B:4/binary, $-, C:4/binary, $-, D:4/binary, $-, E:12/binary>>) ->
    is_hex(A) andalso is_hex(B) andalso is_hex(C) andalso is_hex(D) andalso is_hex(E);
is_d(_) ->
    false.

is_n(Bin) when byte_size(Bin) =:= 32 ->
    is_hex(Bin);
is_n(_) ->
    false.

is_braced(<<"{", Inner:36/binary, "}">>) ->
    is_d(Inner);
is_braced(_) ->
    false.

is_paren(<<"(", Inner:36/binary, ")">>) ->
    is_d(Inner);
is_paren(_) ->
    false.

%% Optional whitespace. `0x` is case-insensitive. Field width is at
%% most 8 / 4 / 4 / 2, at least one digit. Extra trailing characters fail.
is_x(<<"{", Rest/binary>>) ->
    x_fields(Rest);
is_x(_) ->
    false.

x_fields(Bin0) ->
    {Bin1, ok} = x_0x_int(Bin0, 8),
    Bin2 = x_comma(Bin1),
    {Bin3, ok} = x_0x_int(Bin2, 4),
    Bin4 = x_comma(Bin3),
    {Bin5, ok} = x_0x_int(Bin4, 4),
    Bin6 = x_comma(Bin5),
    Bin7 = x_char(skip_ws(Bin6), ${),
    Bin8 = x_bytes(Bin7, 8),
    Bin9 = x_char(skip_ws(Bin8), $}),
    skip_ws(x_char(Bin9, $})) =:= <<>>.

x_bytes(Bin, 1) ->
    {Rest, ok} = x_0x_int(Bin, 2),
    Rest;
x_bytes(Bin, N) when N > 1 ->
    {Rest, ok} = x_0x_int(Bin, 2),
    x_bytes(x_comma(Rest), N - 1).

x_0x_int(Bin0, MaxDigits) ->
    Bin1 = skip_ws(Bin0),
    Bin2 = x_prefix(Bin1),
    take_hex(Bin2, MaxDigits, 0).

x_prefix(<<"0x", Rest/binary>>) ->
    Rest;
x_prefix(<<"0X", Rest/binary>>) ->
    Rest;
x_prefix(_) ->
    throw(nomatch).

take_hex(Bin, Max, 0) ->
    case hex_digit(Bin) of
        {Digit, Rest} ->
            take_hex(Rest, Max, 1, Digit);
        error ->
            throw(nomatch)
    end.

take_hex(Bin, Max, N, _Acc) when N =:= Max ->
    {Bin, ok};
take_hex(Bin, Max, N, Acc) ->
    case hex_digit(Bin) of
        {Digit, Rest} ->
            take_hex(Rest, Max, N + 1, Acc * 16 + Digit);
        error ->
            {Bin, ok}
    end.

x_comma(Bin) ->
    x_char(skip_ws(Bin), $,).

x_char(<<C, Rest/binary>>, C) ->
    Rest;
x_char(_, _) ->
    throw(nomatch).

hex_digit(<<C, Rest/binary>>) when C >= $0, C =< $9 ->
    {C - $0, Rest};
hex_digit(<<C, Rest/binary>>) when C >= $a, C =< $f ->
    {C - $a + 10, Rest};
hex_digit(<<C, Rest/binary>>) when C >= $A, C =< $F ->
    {C - $A + 10, Rest};
hex_digit(_) ->
    error.

is_hex(<<>>) ->
    true;
is_hex(<<C, Rest/binary>>) when C >= $0, C =< $9; C >= $a, C =< $f; C >= $A, C =< $F ->
    is_hex(Rest);
is_hex(_) ->
    false.

skip_ws(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t; C =:= $\r; C =:= $\n ->
    skip_ws(Rest);
skip_ws(Bin) ->
    Bin.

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
%% the message-id branch, not a version. `parse_guid/1` returns that
%% form, lowercase and dashed. The store is not asked to lowercase.
%%
%% Stream ids are unescaped twice. The route segment is still the raw
%% path piece. `%252f` becomes `/`. A `%` not followed by two hex
%% digits is `{error, uri_format}`. `+` is not a space.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_parse).

-export([
    int32/1,
    int64/1,
    guid/1,
    parse_guid/1,
    stream_id/1,
    encode_stream_id/1
]).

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

%% `Guid.TryParse`, then the lowercase dashed form `Guid.ToString()`
%% emits. Empty guid is a successful parse. The caller decides that
%% it is empty.
-spec parse_guid(binary()) -> {ok, binary()} | error.
parse_guid(Bin) when is_binary(Bin) ->
    try
        parse_guid_form(string:trim(Bin))
    catch
        _:_ ->
            error
    end;
parse_guid(_) ->
    error.

parse_guid_form(Bin) ->
    case dashed_hex(Bin) of
        {ok, Hex} ->
            {ok, format_dashed(Hex)};
        error ->
            case n_hex(Bin) of
                {ok, Hex} ->
                    {ok, format_dashed(Hex)};
                error ->
                    case braced_or_paren(Bin) of
                        {ok, Hex} ->
                            {ok, format_dashed(Hex)};
                        error ->
                            x_guid(Bin)
                    end
            end
    end.

dashed_hex(<<A:8/binary, $-, B:4/binary, $-, C:4/binary, $-, D:4/binary, $-, E:12/binary>>) ->
    Hex = <<A/binary, B/binary, C/binary, D/binary, E/binary>>,
    case is_hex(Hex) of
        true ->
            {ok, Hex};
        false ->
            error
    end;
dashed_hex(_) ->
    error.

n_hex(Bin) when byte_size(Bin) =:= 32 ->
    case is_hex(Bin) of
        true ->
            {ok, Bin};
        false ->
            error
    end;
n_hex(_) ->
    error.

braced_or_paren(<<"{", Inner:36/binary, "}">>) ->
    dashed_hex(Inner);
braced_or_paren(<<"(", Inner:36/binary, ")">>) ->
    dashed_hex(Inner);
braced_or_paren(_) ->
    error.

x_guid(<<"{", Rest0/binary>>) ->
    {A, Rest1} = x_value(Rest0, 8),
    Rest2 = x_comma(Rest1),
    {B, Rest3} = x_value(Rest2, 4),
    Rest4 = x_comma(Rest3),
    {C, Rest5} = x_value(Rest4, 4),
    Rest6 = x_comma(Rest5),
    Rest7 = x_char(skip_ws(Rest6), ${),
    {Bytes, Rest8} = x_values(Rest7, 8),
    Rest9 = x_char(skip_ws(Rest8), $}),
    case skip_ws(x_char(Rest9, $})) of
        <<>> ->
            Hex = iolist_to_binary([
                pad_hex(A, 8),
                pad_hex(B, 4),
                pad_hex(C, 4)
                | [pad_hex(Byte, 2) || Byte <- Bytes]
            ]),
            {ok, format_dashed(Hex)};
        _ ->
            error
    end;
x_guid(_) ->
    error.

x_values(Bin, 1) ->
    {Value, Rest} = x_value(Bin, 2),
    {[Value], Rest};
x_values(Bin, N) when N > 1 ->
    {Value, Rest} = x_value(Bin, 2),
    {Values, Rest1} = x_values(x_comma(Rest), N - 1),
    {[Value | Values], Rest1}.

x_value(Bin0, MaxDigits) ->
    Bin1 = skip_ws(Bin0),
    Bin2 = x_prefix(Bin1),
    take_hex_value(Bin2, MaxDigits, 0, 0).

take_hex_value(Bin, Max, 0, _Acc) ->
    case hex_digit(Bin) of
        {Digit, Rest} ->
            take_hex_value(Rest, Max, 1, Digit);
        error ->
            throw(nomatch)
    end;
take_hex_value(Bin, Max, N, Acc) when N =:= Max ->
    {Acc, Bin};
take_hex_value(Bin, Max, N, Acc) ->
    case hex_digit(Bin) of
        {Digit, Rest} ->
            take_hex_value(Rest, Max, N + 1, Acc * 16 + Digit);
        error ->
            {Acc, Bin}
    end.

pad_hex(N, Width) when is_integer(N), N >= 0 ->
    Hex = string:lowercase(integer_to_binary(N, 16)),
    Pad = Width - byte_size(Hex),
    <<(binary:copy(<<"0">>, Pad))/binary, Hex/binary>>.

format_dashed(Hex) when byte_size(Hex) =:= 32 ->
    Lower = string:lowercase(Hex),
    <<A:8/binary, B:4/binary, C:4/binary, D:4/binary, E:12/binary>> = Lower,
    <<A/binary, $-, B/binary, $-, C/binary, $-, D/binary, $-, E/binary>>.

%% Route segment, percent-decoded once, then `UnescapeDataString`
%% again. Does not turn `+` into space. A bad `%` is
%% `{error, uri_format}`, which the caller maps to
%% `UriFormatException` before the store.
-spec stream_id(binary()) -> {ok, binary()} | {error, uri_format}.
stream_id(Segment) when is_binary(Segment) ->
    try
        {ok, percent_decode(percent_decode(Segment))}
    catch
        error:uri_format ->
            {error, uri_format}
    end;
stream_id(_) ->
    {error, uri_format}.

%% Before the id is placed in a path: `/` becomes the three characters
%% `%2f`, then every byte that is not unreserved is percent-encoded.
%% `%` becomes `%25`, so a slash becomes `%252f`.
-spec encode_stream_id(binary()) -> binary().
encode_stream_id(Id) when is_binary(Id) ->
    percent_encode(binary:replace(Id, <<"/">>, <<"%2f">>, [global])).

percent_encode(Bin) ->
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

%% `hex_digit/1` consumes a binary. Percent-decoding already split the
%% two characters off, so this takes integers.
hex_byte(H1, H2) ->
    case {hex_char(H1), hex_char(H2)} of
        {A, B} when is_integer(A), is_integer(B) ->
            A * 16 + B;
        _ ->
            error
    end.

hex_char(C) when C >= $0, C =< $9 ->
    C - $0;
hex_char(C) when C >= $a, C =< $f ->
    C - $a + 10;
hex_char(C) when C >= $A, C =< $F ->
    C - $A + 10;
hex_char(_) ->
    error.

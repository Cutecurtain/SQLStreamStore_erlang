%%%-------------------------------------------------------------------
%% @doc Postgres stream id handling.
%%
%% Matches `PostgresqlStreamId`: a GUID string is stored as given,
%% otherwise the id is uppercase SHA1 hex of the UTF-8 bytes. The SQL
%% parameter is CHAR(42), so the value is space-padded.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_stream_id).

-export([info/1, pad_char42/1, deleted/0, storage/1]).

-spec info(binary() | string()) -> map().
info(Original0) ->
    Original = to_binary(Original0),
    case Original of
        <<>> ->
            error({badarg, stream_id});
        <<$$, _/binary>> ->
            error({badarg, stream_id});
        _ ->
            build(Original)
    end.

%% Internal ids, including `$deleted`, are not subject to the public `$` check.
-spec deleted() -> map().
deleted() ->
    build(<<"$deleted">>).

%% Storage id for a known original, including `$deleted` and `$$` metadata ids.
-spec storage(binary() | string()) -> map().
storage(Original0) ->
    build(to_binary(Original0)).

-spec pad_char42(binary()) -> binary().
pad_char42(Bin) when byte_size(Bin) >= 42 ->
    Bin;
pad_char42(Bin) ->
    Pad = 42 - byte_size(Bin),
    <<Bin/binary, (binary:copy(<<" ">>, Pad))/binary>>.

build(Original) ->
    MetaOriginal = <<"$$", Original/binary>>,
    #{
        id => pad_char42(storage_id(Original)),
        id_original => Original,
        metadata_id => pad_char42(storage_id(MetaOriginal)),
        metadata_id_original => MetaOriginal
    }.

storage_id(Original) ->
    case is_guid(Original) of
        true ->
            Original;
        false ->
            sha1_upper(Original)
    end.

is_guid(Bin) ->
    Stripped = strip_wrappers(Bin),
    Hex = binary:replace(Stripped, <<"-">>, <<>>, [global]),
    byte_size(Hex) =:= 32 andalso is_hex(Hex) andalso guid_shape(Stripped).

guid_shape(Bin) when byte_size(Bin) =:= 32 ->
    true;
guid_shape(Bin) when byte_size(Bin) =:= 36 ->
    binary:part(Bin, 8, 1) =:= <<"-">> andalso
        binary:part(Bin, 13, 1) =:= <<"-">> andalso
        binary:part(Bin, 18, 1) =:= <<"-">> andalso
        binary:part(Bin, 23, 1) =:= <<"-">>;
guid_shape(_) ->
    false.

strip_wrappers(<<"{", Rest/binary>>) ->
    strip_trailing(Rest);
strip_wrappers(<<"(", Rest/binary>>) ->
    strip_trailing(Rest);
strip_wrappers(Bin) ->
    Bin.

strip_trailing(Bin) ->
    Size = byte_size(Bin),
    case Bin of
        <<Body:(Size - 1)/binary, "}">> ->
            Body;
        <<Body:(Size - 1)/binary, ")">> ->
            Body;
        _ ->
            Bin
    end.

is_hex(<<>>) ->
    true;
is_hex(<<C, Rest/binary>>) when C >= $0, C =< $9; C >= $a, C =< $f; C >= $A, C =< $F ->
    is_hex(Rest);
is_hex(_) ->
    false.

sha1_upper(Bin) ->
    hex_upper(crypto:hash(sha, Bin)).

hex_upper(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $A + N - 10.

to_binary(Bin) when is_binary(Bin) ->
    Bin;
to_binary(List) when is_list(List) ->
    unicode:characters_to_binary(List).

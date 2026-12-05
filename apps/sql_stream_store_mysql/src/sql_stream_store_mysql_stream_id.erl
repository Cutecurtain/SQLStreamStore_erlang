%%%-------------------------------------------------------------------
%% @doc MySQL stream id handling.
%%
%% Same rule as `MySqlStreamId`: a GUID string is stored as given,
%% otherwise the id is uppercase SHA1 hex of the UTF-8 bytes. The
%% column is `CHAR(42)` with PAD SPACE, and a 36-character id matches
%% without padding. Do not space-pad, and do not call the Postgres
%% stream-id module.
%%
%% Public ids must not start with `$`. Internal ids (`$deleted`,
%% `$$...`) use `storage/1` and bypass that check.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mysql_stream_id).

-export([info/1, deleted/0, storage/1]).

-spec info(binary() | string()) -> map().
info(Original0) ->
    Original = to_binary(Original0),
    case string:trim(Original) of
        <<>> ->
            error({badarg, stream_id});
        _ ->
            case Original of
                <<$$, _/binary>> ->
                    error({badarg, stream_id});
                _ ->
                    build(Original)
            end
    end.

%% Internal ids, including `$deleted`, are not subject to the public `$` check.
-spec deleted() -> map().
deleted() ->
    storage(<<"$deleted">>).

%% Storage id for a known original, including `$deleted` and `$$` metadata ids.
-spec storage(binary() | string()) -> map().
storage(Original0) ->
    build(to_binary(Original0)).

build(Original) ->
    MetaOriginal = <<"$$", Original/binary>>,
    #{
        id => storage_id(Original),
        id_original => Original,
        metadata_id => storage_id(MetaOriginal),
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

%%%-------------------------------------------------------------------
%% @doc SQLite stream ids.
%%
%% Same rule as `StreamIdInfo`. A dashed 8-4-4-4-12 hex id is stored
%% as given. Case is not normalized. Anything else is uppercase SHA1
%% hex of the UTF-8 bytes, no dashes. `id_original` is the unhashed id.
%% The column is `text`. Do not pad. Do not call the Postgres module.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite_stream_id).

-export([info/1, storage_id/1]).

-spec info(binary()) -> #{id := binary(), id_original := binary()}.
info(IdOriginal) when is_binary(IdOriginal), IdOriginal =/= <<>> ->
    #{
        id => storage_id(IdOriginal),
        id_original => IdOriginal
    }.

%% Hash, or the original string when it is a dashed GUID.
-spec storage_id(binary()) -> binary().
storage_id(IdOriginal) ->
    case is_guid(IdOriginal) of
        true ->
            IdOriginal;
        false ->
            sha1_upper(IdOriginal)
    end.

%% 8-4-4-4-12 hex, dashed. Hex case is accepted and not rewritten.
is_guid(<<A:8/binary, $-, B:4/binary, $-, C:4/binary, $-, D:4/binary, $-, E:12/binary>>) ->
    is_hex(A) andalso is_hex(B) andalso is_hex(C) andalso is_hex(D) andalso is_hex(E);
is_guid(_) ->
    false.

is_hex(<<>>) ->
    true;
is_hex(<<C, Rest/binary>>) when
    (C >= $0 andalso C =< $9) orelse
    (C >= $a andalso C =< $f) orelse
    (C >= $A andalso C =< $F)
->
    is_hex(Rest);
is_hex(_) ->
    false.

sha1_upper(Bin) ->
    hex_upper(crypto:hash(sha, Bin)).

hex_upper(Hash) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Hash >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $A + N - 10.

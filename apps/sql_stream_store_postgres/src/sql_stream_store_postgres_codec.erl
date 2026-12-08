%%%-------------------------------------------------------------------
%% @doc epgsql codec for `new_stream_message`.
%%
%% epgsql 4.7 decodes anonymous records but does not encode composites.
%% Field order matches `Tables.sql`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_codec).

-behaviour(epgsql_codec).

-export([init/2, names/0, encode/3, decode/3, decode_text/3]).

-define(UUID_OID, 2950).
-define(VARCHAR_OID, 1043).
-define(JSONB_OID, 3802).
-define(FIELD_COUNT, 4).

init(_, _) ->
    [].

names() ->
    [new_stream_message].

encode({MessageId, Type, JsonData, JsonMetadata}, new_stream_message, _) ->
    Fields = [
        encode_field(?UUID_OID, epgsql_codec_uuid:encode(MessageId, uuid, [])),
        encode_field(?VARCHAR_OID, Type),
        encode_field(?JSONB_OID, encode_jsonb(JsonData)),
        encode_field(?JSONB_OID, encode_jsonb_nullable(JsonMetadata))
    ],
    [<<?FIELD_COUNT:32/signed>> | Fields].

decode(<<?FIELD_COUNT:32/signed, Rest/binary>>, new_stream_message, _) ->
    list_to_tuple(decode_fields(Rest, ?FIELD_COUNT)).

decode_text(Value, _, _) ->
    Value.

encode_jsonb_nullable(null) ->
    null;
encode_jsonb_nullable(undefined) ->
    null;
%% Omitted user metadata is bound as `<<>>`, not SQL NULL. JSONB rejects a
%% raw empty binary, so send the JSON string `""`. `null` stays SQL NULL
%% for deletion and set-metadata.
encode_jsonb_nullable(<<>>) ->
    encode_jsonb(<<"\"\"">>);
encode_jsonb_nullable(Json) ->
    encode_jsonb(Json).

%% jsonb binary format is a version byte followed by the JSON text.
encode_jsonb(Bin) when is_binary(Bin) ->
    <<1, Bin/binary>>.

encode_field(Oid, null) ->
    <<Oid:32/signed, -1:32/signed>>;
encode_field(Oid, Value) ->
    Bin = iolist_to_binary(Value),
    <<Oid:32/signed, (byte_size(Bin)):32/signed, Bin/binary>>.

decode_fields(<<>>, 0) ->
    [];
decode_fields(<<_Oid:32/signed, -1:32/signed, Rest/binary>>, Count) ->
    [null | decode_fields(Rest, Count - 1)];
decode_fields(<<Oid:32/signed, Len:32/signed, Value:Len/binary, Rest/binary>>, Count) ->
    [decode_field(Oid, Value) | decode_fields(Rest, Count - 1)].

decode_field(?UUID_OID, Value) ->
    epgsql_codec_uuid:decode(Value, uuid, []);
decode_field(?VARCHAR_OID, Value) ->
    Value;
decode_field(?JSONB_OID, <<1, Value/binary>>) ->
    Value;
decode_field(_Oid, Value) ->
    Value.

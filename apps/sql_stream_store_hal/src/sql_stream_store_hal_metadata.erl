%%%-------------------------------------------------------------------
%% @doc GET and POST `/streams/{streamId}/metadata`.
%%
%% No query. No 308. DELETE is 405 from the allow-list, not this
%% module. Accept is required on both, before the body is read.
%% Request `Content-Type` is not checked.
%%
%% GET calls `get_stream_metadata`. 200 if the version is `>= 0`,
%% else 404. ETag is always `"{metadataStreamVersion}"`, including
%% the 404. Missing metadata is `-1`. No Cache-Control. Null max age,
%% max count, and metadata JSON are omitted, not JSON null.
%% `metadataJson` is a parsed object when the store string is
%% non-empty. Invalid JSON is 400, type `JsonReaderException`, no
%% detail. Embedded `streamStore:metadata` is `metadata.schema.json`
%% on 200 and on 404. Browse is present.
%%
%% POST body must be a JSON object. An array, empty, or truncated
%% body is the same parse error. Properties are case-sensitive.
%% Unknown keys are ignored. `maxAge` and `maxCount` are an integer
%% or null. `metadataJson` is an object or null. A non-object
%% `metadataJson` means the body is not a metadata object.
%%
%% `SSS-ExpectedVersion` parses as int32, else any. Missing is any.
%% A parsed int32 `< -3` is 400, same type, title, and detail as
%% append, and does not call the store. Do not pre-check a `$` id.
%% Store the compact OTP JSON text of `metadataJson`, or `undefined`
%% when it was null. 200 always. Never 201. No Location. No embedded
%% schema. No browse. Wrong expected version is 409.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_metadata).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([get/2, post/2]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(EXPECTED_HEADER, <<"sss-expectedversion">>).

-spec get(binary(), map()) -> {integer(), map(), binary()}.
get(Segment, #{req := Req, state := #{store := Store}}) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            case sql_stream_store:get_stream_metadata(Store, StreamId) of
                {ok, Meta} ->
                    metadata(cowboy_req:path(Req), StreamId, Meta);
                {error, Reason} ->
                    error(Reason)
            end
    end.

-spec post(binary(), map()) -> {integer(), map(), binary()}.
post(Segment, #{req := Req, state := #{store := Store}}) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            %% Body is read only after Accept has already passed.
            post_body(StreamId, read_body(Req), Req, Store)
    end.

metadata(Path, StreamId, #stream_metadata{
    metadata_stream_version = Version,
    max_age = MaxAge,
    max_count = MaxCount,
    metadata_json = MetadataJson
}) ->
    case metadata_json(MetadataJson) of
        error ->
            json_reader();
        Json ->
            Encoded = sql_stream_store_hal_parse:encode_stream_id(StreamId),
            Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
                {<<"streamId">>, StreamId},
                {<<"metadataStreamVersion">>, Version},
                {<<"maxAge">>, number(MaxAge)},
                {<<"maxCount">>, number(MaxCount)},
                {<<"metadataJson">>, Json},
                {<<"_links">>, links(Path, StreamId, Encoded, true)},
                {<<"_embedded">>, embedded()}
            ])),
            Status = case Version >= 0 of
                true ->
                    200;
                false ->
                    404
            end,
            {Status, #{
                <<"content-type">> => ?HAL_JSON,
                <<"etag">> => <<"\"", (integer_to_binary(Version))/binary, "\"">>
            }, Body}
    end.

%% Header rules match append, including the body parse before the
%% `< -3` check. A bad body wins. A bad header does not call the store.
post_body(StreamId, Body, Req, Store) ->
    case parse_metadata(Body) of
        {error, Response} ->
            Response;
        {ok, MaxAge, MaxCount, MetaText, MetaValue} ->
            Expected = expected_version(Req),
            case Expected < ?EXPECTED_VERSION_NO_STREAM of
                true ->
                    bad_expected_version();
                false ->
                    set_metadata(StreamId, Expected, MaxAge, MaxCount, MetaText, MetaValue, Req, Store)
            end
    end.

set_metadata(StreamId, Expected, MaxAge, MaxCount, MetaText, MetaValue, Req, Store) ->
    case sql_stream_store:set_stream_metadata(
        Store,
        StreamId,
        Expected,
        MaxAge,
        MaxCount,
        MetaText
    ) of
        {ok, _Result} ->
            posted(cowboy_req:path(Req), StreamId, MaxAge, MaxCount, MetaValue);
        {error, Reason} ->
            store_error(Reason, StreamId, Expected)
    end.

%% A JSON object. An array, string, number, null, or boolean is not a
%% metadata object. Empty and truncated are the same parse error.
%% Unknown keys are ignored. Property names are case-sensitive.
parse_metadata(Body) ->
    try json:decode(Body) of
        Map when is_map(Map) ->
            parse_fields(Map);
        _ ->
            {error, json_reader()}
    catch
        _:_ ->
            {error, json_reader()}
    end.

parse_fields(Map) ->
    case field_int(Map, <<"maxAge">>) of
        {ok, MaxAge} ->
            case field_int(Map, <<"maxCount">>) of
                {ok, MaxCount} ->
                    case field_json(Map) of
                        {ok, Text, Value} ->
                            {ok, MaxAge, MaxCount, Text, Value};
                        error ->
                            {error, json_reader()}
                    end;
                error ->
                    {error, json_reader()}
            end;
        error ->
            {error, json_reader()}
    end.

%% Integer or null. Missing is null. Anything else is not a metadata
%% object. Do not coerce a string or a float.
field_int(Map, Key) ->
    case maps:find(Key, Map) of
        error ->
            {ok, undefined};
        {ok, null} ->
            {ok, undefined};
        {ok, N} when is_integer(N) ->
            {ok, N};
        {ok, _} ->
            error
    end.

%% Object or null. Missing is null. A non-object means the body is
%% not a metadata object. Stored text is compact OTP JSON, not the
%% indented request text. Null is `undefined`, not `<<>>`.
field_json(Map) ->
    case maps:find(<<"metadataJson">>, Map) of
        error ->
            {ok, undefined, undefined};
        {ok, null} ->
            {ok, undefined, undefined};
        {ok, Object} when is_map(Object) ->
            {ok, iolist_to_binary(json:encode(Object)), Object};
        {ok, _} ->
            error
    end.

posted(Path, StreamId, MaxAge, MaxCount, MetaValue) ->
    Encoded = sql_stream_store_hal_parse:encode_stream_id(StreamId),
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"streamId">>, StreamId},
        {<<"maxAge">>, number(MaxAge)},
        {<<"maxCount">>, number(MaxCount)},
        {<<"metadataJson">>, MetaValue},
        {<<"_links">>, links(Path, StreamId, Encoded, false)}
    ])),
    %% 200 always. Never 201. No Location. No ETag. No schema.
    {200, #{<<"content-type">> => ?HAL_JSON}, Body}.

metadata_json(undefined) ->
    undefined;
metadata_json(null) ->
    undefined;
metadata_json(<<>>) ->
    undefined;
metadata_json(Bin) when is_binary(Bin) ->
    try sql_stream_store_hal_json:decode(Bin) of
        {object, _} = Object ->
            Object;
        _ ->
            error
    catch
        _:_ ->
            error
    end;
metadata_json(_) ->
    error.

number(N) when is_integer(N) ->
    N;
number(_) ->
    undefined.

%% Browse is present on GET and absent on POST. Metadata and self
%% have no title. Feed title is the raw id, not the encoded id.
links(Path, StreamId, Encoded, Browse) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Meta = <<Prefix/binary, "streams/", Encoded/binary, "/metadata">>,
    Feed = <<Prefix/binary, "streams/", Encoded/binary>>,
    sql_stream_store_hal_json:object(
        [
            {<<"streamStore:index">>, sql_stream_store_hal_links:link(Prefix, <<"Index">>)},
            {<<"streamStore:find">>, sql_stream_store_hal_links:link(
                <<Prefix/binary, "streams/{streamId}">>,
                <<"Find a Stream">>
            )}
        ] ++ browse(Prefix, Browse) ++ [
            {<<"streamStore:metadata">>, sql_stream_store_hal_links:link(Meta, undefined)},
            {<<"self">>, sql_stream_store_hal_links:link(Meta, undefined)},
            {<<"streamStore:feed">>, sql_stream_store_hal_links:link(Feed, StreamId)},
            {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
        ]
    ).

browse(Prefix, true) ->
    [{<<"streamStore:feed-browser">>, sql_stream_store_hal_links:link(
        <<Prefix/binary, "streams{?p,t,m}">>,
        <<"Browse Streams">>
    )}];
browse(_Prefix, false) ->
    [].

embedded() ->
    sql_stream_store_hal_json:object([
        {<<"streamStore:metadata">>, sql_stream_store_hal_schema:get(<<"metadata">>)}
    ]).

%% int32, else any. Missing is any. A failed parse is not 400.
expected_version(Req) ->
    case cowboy_req:header(?EXPECTED_HEADER, Req) of
        undefined ->
            ?EXPECTED_VERSION_ANY;
        Value ->
            case sql_stream_store_hal_parse:int32(Value) of
                {ok, N} ->
                    N;
                error ->
                    ?EXPECTED_VERSION_ANY
            end
    end.

store_error(wrong_expected_version, StreamId, Expected) ->
    conflict(StreamId, Expected);
store_error(disposed, _StreamId, _Expected) ->
    server_error(<<"ObjectDisposedException">>);
store_error({badarg, _}, _StreamId, _Expected) ->
    server_error(<<"ArgumentException">>);
store_error(badarg, _StreamId, _Expected) ->
    server_error(<<"ArgumentException">>);
store_error(Reason, _StreamId, _Expected) ->
    server_error(type_name(Reason)).

%% Same sentence as append. HAL builds it from the id and the header.
%% No trailing period. Do not ask the store for it.
conflict(StreamId, Expected) ->
    Detail = iolist_to_binary([
        <<"Append failed due to WrongExpectedVersion.Stream: ">>,
        StreamId,
        <<", Expected version: ">>,
        integer_to_binary(Expected)
    ]),
    problem(
        409,
        <<"WrongExpectedVersionException">>,
        <<"Wrong expected version.">>,
        Detail
    ).

bad_expected_version() ->
    Detail = iolist_to_binary([
        <<"Expected header 'SSS-ExpectedVersion' to have an expected version => ">>,
        integer_to_binary(?EXPECTED_VERSION_NO_STREAM),
        <<".">>
    ]),
    problem(400, <<"WrongExpectedVersionException">>, <<"Wrong expected version.">>, Detail).

json_reader() ->
    problem(400, <<"JsonReaderException">>, <<"Bad format.">>).

problem(Status, Type, Title) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, Type},
        {<<"title">>, Title}
    ])),
    {Status, #{<<"content-type">> => ?HAL_JSON}, Body}.

problem(Status, Type, Title, Detail) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, Type},
        {<<"title">>, Title},
        {<<"detail">>, Detail}
    ])),
    {Status, #{<<"content-type">> => ?HAL_JSON}, Body}.

server_error(Type) ->
    problem(500, Type, <<"Internal Server Error">>).

type_name(Reason) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
type_name(Reason) ->
    iolist_to_binary(io_lib:format("~0tp", [Reason])).

read_body(Req) ->
    read_body(Req, <<>>).

read_body(Req, Acc) ->
    case cowboy_req:read_body(Req) of
        {ok, Data, _Req1} ->
            <<Acc/binary, Data/binary>>;
        {more, Data, Req1} ->
            read_body(Req1, <<Acc/binary, Data/binary>>)
    end.

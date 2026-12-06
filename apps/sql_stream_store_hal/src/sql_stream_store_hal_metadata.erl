%%%-------------------------------------------------------------------
%% @doc GET `/streams/{streamId}/metadata`.
%%
%% No query. No 308. POST is not this module. ETag is always
%% `"{metadataStreamVersion}"`, including 404. Missing metadata is
%% `-1`. No Cache-Control. Null max age, max count, and metadata JSON
%% are omitted, not JSON null. The version comes from
%% `get_stream_metadata`. Do not invent it.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_metadata).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([get/2]).

-define(HAL_JSON, <<"application/hal+json">>).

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
                {<<"_links">>, links(Path, StreamId, Encoded)}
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

links(Path, StreamId, Encoded) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Meta = <<Prefix/binary, "streams/", Encoded/binary, "/metadata">>,
    Feed = <<Prefix/binary, "streams/", Encoded/binary>>,
    sql_stream_store_hal_json:object([
        {<<"streamStore:index">>, sql_stream_store_hal_links:link(Prefix, <<"Index">>)},
        {<<"streamStore:find">>, sql_stream_store_hal_links:link(
            <<Prefix/binary, "streams/{streamId}">>,
            <<"Find a Stream">>
        )},
        {<<"streamStore:feed-browser">>, sql_stream_store_hal_links:link(
            <<Prefix/binary, "streams{?p,t,m}">>,
            <<"Browse Streams">>
        )},
        {<<"streamStore:metadata">>, sql_stream_store_hal_links:link(Meta, undefined)},
        {<<"self">>, sql_stream_store_hal_links:link(Meta, undefined)},
        {<<"streamStore:feed">>, sql_stream_store_hal_links:link(Feed, StreamId)},
        {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
    ]).

json_reader() ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, <<"JsonReaderException">>},
        {<<"title">>, <<"Bad format.">>}
    ])),
    {400, #{<<"content-type">> => ?HAL_JSON}, Body}.

server_error(Type) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, Type},
        {<<"title">>, <<"Internal Server Error">>}
    ])),
    {500, #{<<"content-type">> => ?HAL_JSON}, Body}.

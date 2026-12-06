%%%-------------------------------------------------------------------
%% @doc Version GET, version DELETE, id DELETE, and all-stream message GET.
%%
%% POST on the message route is already 405. Guid, then int, stays in
%% the handler. GET and HEAD of a message id fall through. There is
%% no read-by-id.
%%
%% A missing message delete, by version or by id, is 204. The store
%% no-ops a nil guid. Not 404.
%%
%% Version `-1` with a message is 307. Location is the version digits
%% only. Not 308. Do not return the message.
%%
%% An all-stream miss links to the requested position. Title is
%% `@{position}` when the stream id is empty. `/stream/0` is the same
%% either way. `/stream/5` uses 5. Do not link every miss to `stream/0`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_message).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all_stream/2, get_by_version/3, delete_by_version/3, delete_by_id/3]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(MAX_COUNT, 20).
-define(ONE_YEAR, <<"max-age=31536000">>).
-define(EMPTY_GUID, <<"00000000-0000-0000-0000-000000000000">>).

-spec all_stream(integer(), map()) -> {integer(), map(), binary()}.
all_stream(Position, Ctx) when is_integer(Position) ->
    case sql_stream_store:read_all_forwards(store(Ctx), Position, 1, true) of
        {ok, #read_all_page{messages = Messages}} ->
            all_response(Ctx, Position, select_position(Messages, Position));
        {error, Reason} ->
            error(Reason)
    end.

-spec get_by_version(binary(), integer(), map()) -> {integer(), map(), binary()}.
get_by_version(Segment, Version, Ctx) when is_integer(Version) ->
    with_stream(Segment, fun(StreamId) ->
        version_get(Ctx, StreamId, Version, read_version(Ctx, StreamId, Version))
    end).

-spec delete_by_version(binary(), integer(), map()) -> {integer(), map(), binary()}.
delete_by_version(Segment, Version, Ctx) when is_integer(Version) ->
    with_stream(Segment, fun(StreamId) ->
        MessageId = case read_version(Ctx, StreamId, Version) of
            {ok, Message} ->
                Message#stream_message.message_id;
            missing ->
                ?EMPTY_GUID
        end,
        deleted(Ctx, StreamId, MessageId)
    end).

%% No read. No Accept check. No expected-version header. A miss is 204.
-spec delete_by_id(binary(), binary(), map()) -> {integer(), map(), binary()}.
delete_by_id(Segment, RawId, Ctx) ->
    with_stream(Segment, fun(StreamId) ->
        case sql_stream_store_hal_parse:parse_guid(RawId) of
            {ok, MessageId} ->
                deleted(Ctx, StreamId, MessageId);
            error ->
                error(bad_guid)
        end
    end).

with_stream(Segment, Fun) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            Fun(StreamId)
    end.

%% `read_stream_backwards(id, version, 1, true)`. Take the first
%% message if the requested version is -1, otherwise the first whose
%% stream version equals the request. A non-matching page is a miss.
read_version(Ctx, StreamId, Version) ->
    case sql_stream_store:read_stream_backwards(store(Ctx), StreamId, Version, 1, true) of
        {ok, #read_stream_page{messages = Messages}} ->
            select_version(Messages, Version);
        {error, Reason} ->
            error(Reason)
    end.

select_version(Messages, ?STREAM_VERSION_END) ->
    first(Messages);
select_version(Messages, Version) ->
    first([
        Message
     || #stream_message{stream_version = Got} = Message <- Messages,
        Got =:= Version
    ]).

select_position(Messages, Position) ->
    first([
        Message
     || #stream_message{position = Got} = Message <- Messages,
        Got =:= Position
    ]).

first([Message | _]) ->
    {ok, Message};
first([]) ->
    missing.

all_response(Ctx, Position, missing) ->
    %% No state properties. Links use the requested position, not 0.
    Body = hal([
        {<<"_links">>, all_links(path(Ctx), Position, <<>>, Position)}
    ]),
    {404, #{<<"content-type">> => ?HAL_JSON}, Body};
all_response(Ctx, _Position, {ok, Message}) ->
    case sql_stream_store_hal_read:message_state(Message) of
        error ->
            json_reader();
        {ok, Fields} ->
            Links = all_links(
                path(Ctx),
                Message#stream_message.position,
                Message#stream_message.stream_id,
                Message#stream_message.stream_version
            ),
            %% No ETag. No Cache-Control. No embedded delete form.
            {200, #{<<"content-type">> => ?HAL_JSON}, hal(Fields ++ [{<<"_links">>, Links}])}
    end.

%% 404 if there is no message. 307 if the request was -1 and a message
%% was found. 200 otherwise. Do not return the message on 307.
version_get(Ctx, StreamId, Version, missing) ->
    not_found(Ctx, StreamId, Version);
version_get(_Ctx, _StreamId, ?STREAM_VERSION_END, {ok, Message}) ->
    {307, #{<<"location">> => integer_to_binary(Message#stream_message.stream_version)}, <<>>};
version_get(Ctx, StreamId, Version, {ok, Message}) ->
    found(Ctx, StreamId, Version, Message).

not_found(Ctx, StreamId, Version) ->
    %% State is the request, not a message. No ETag. No embedded schema.
    %% No next, because the missing message has no stream id.
    Body = hal([
        {<<"streamId">>, StreamId},
        {<<"streamVersion">>, Version},
        {<<"_links">>, version_links(path(Ctx), StreamId, Version, false)}
    ]),
    {404, #{<<"content-type">> => ?HAL_JSON}, Body}.

found(Ctx, StreamId, Version, Message) ->
    case sql_stream_store_hal_read:message_state(Message) of
        error ->
            json_reader();
        {ok, Fields} ->
            Body = hal(Fields ++ [
                {<<"_links">>, version_links(path(Ctx), StreamId, Version, true)},
                {<<"_embedded">>, sql_stream_store_hal_json:object([
                    {<<"streamStore:delete-message">>, sql_stream_store_hal_schema:get(<<"delete-message">>)}
                ])}
            ]),
            {200, #{
                <<"content-type">> => ?HAL_JSON,
                <<"etag">> => etag(Message#stream_message.stream_version),
                <<"cache-control">> => ?ONE_YEAR
            }, Body}
    end.

deleted(Ctx, StreamId, MessageId) ->
    case sql_stream_store:delete_message(store(Ctx), StreamId, MessageId) of
        ok ->
            {204, #{}, <<>>};
        {error, Reason} ->
            error(Reason)
    end.

all_links(Path, HrefPosition, TitleId, TitleNumber) ->
    Href = <<"stream/", (integer_to_binary(HrefPosition))/binary>>,
    Title = title(TitleId, TitleNumber),
    apply_prefix(Path, common() ++ [
        {<<"streamStore:message">>, Href, Title},
        {<<"self">>, Href, Title},
        {<<"streamStore:feed">>, <<"stream?", (feed_query(?POSITION_END))/binary>>, undefined}
    ]).

version_links(Path, StreamId, Version, Found) ->
    apply_prefix(Path, version_items(StreamId, Version, Found)).

version_items(StreamId, Version, Found) ->
    Encoded = sql_stream_store_hal_parse:encode_stream_id(StreamId),
    Base = <<"streams/", Encoded/binary>>,
    VersionBin = integer_to_binary(Version),
    Href = <<Base/binary, "/", VersionBin/binary>>,
    common() ++ [
        {<<"first">>, <<Base/binary, "/0">>, undefined}
    ] ++ previous(Base, Version) ++ next(Base, Version, Found) ++ [
        {<<"last">>, <<Base/binary, "/-1">>, undefined},
        {<<"streamStore:feed">>, <<Base/binary, "?", (feed_query(?STREAM_VERSION_END))/binary>>, StreamId},
        {<<"streamStore:message">>, Href, title(StreamId, Version)},
        {<<"self">>, Href, title(StreamId, Version)}
    ].

previous(Base, Version) when Version > 0 ->
    [{<<"previous">>, <<Base/binary, "/", (integer_to_binary(Version - 1))/binary>>, undefined}];
previous(_Base, _Version) ->
    [].

next(Base, Version, true) ->
    [{<<"next">>, <<Base/binary, "/", (integer_to_binary(Version + 1))/binary>>, undefined}];
next(_Base, _Version, false) ->
    [].

common() ->
    [
        {<<"streamStore:index">>, <<>>, <<"Index">>},
        {<<"streamStore:find">>, <<"streams/{streamId}">>, <<"Find a Stream">>},
        {<<"streamStore:feed-browser">>, <<"streams{?p,t,m}">>, <<"Browse Streams">>}
    ].

feed_query(From) ->
    iolist_to_binary([
        <<"d=b&p=">>,
        integer_to_binary(From),
        <<"&m=">>,
        integer_to_binary(?MAX_COUNT)
    ]).

%% Empty stream id interpolates to nothing, so the title is `@{n}`.
title(undefined, N) ->
    <<"@", (integer_to_binary(N))/binary>>;
title(<<>>, N) ->
    <<"@", (integer_to_binary(N))/binary>>;
title(Id, N) when is_binary(Id) ->
    <<Id/binary, "@", (integer_to_binary(N))/binary>>.

apply_prefix(Path, Items) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Pairs = [
        {Rel, sql_stream_store_hal_links:link(<<Prefix/binary, Href/binary>>, Title)}
     || {Rel, Href, Title} <- Items
    ],
    sql_stream_store_hal_json:object(Pairs ++ [
        {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
    ]).

etag(N) when is_integer(N) ->
    <<"\"", (integer_to_binary(N))/binary, "\"">>.

hal(Pairs) ->
    sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object(Pairs)).

json_reader() ->
    Body = hal([
        {<<"type">>, <<"JsonReaderException">>},
        {<<"title">>, <<"Bad format.">>}
    ]),
    {400, #{<<"content-type">> => ?HAL_JSON}, Body}.

server_error(Type) ->
    Body = hal([
        {<<"type">>, Type},
        {<<"title">>, <<"Internal Server Error">>}
    ]),
    {500, #{<<"content-type">> => ?HAL_JSON}, Body}.

path(#{req := Req}) ->
    cowboy_req:path(Req).

store(#{state := #{store := Store}}) ->
    Store.

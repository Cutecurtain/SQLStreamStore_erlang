%%%-------------------------------------------------------------------
%% @doc All-stream GET and stream GET.
%%
%% Accept is already required. Other methods stay on the allow-list.
%% HEAD is the pipeline rewrite. This module always builds the GET
%% body. The pipeline discards it.
%%
%% Canonical URLs are on by default. A raw query that is not the
%% canonical query is 308 and does not call the store. Forwards
%% `p < 0` clamps to 0 before that compare, so a forwards read is
%% never sent to the store as `-1`.
%%
%% Embedded messages are position descending, including on a forwards
%% read. ETag positions are store order, not that order.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_read).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all_stream/1, stream/2, message_state/1]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(MAX_COUNT, 20).
-define(NO_CACHE, <<"max-age=0, no-cache, must-revalidate">>).
-define(ONE_YEAR, <<"max-age=31536000">>).

-spec all_stream(map()) -> {integer(), map(), binary()}.
all_stream(Ctx) ->
    Params = read_params(query(Ctx), int64),
    Canonical = canonical_query(Params),
    case maybe_redirect(Ctx, Canonical, <<"stream?", Canonical/binary>>) of
        continue ->
            read_all(Ctx, Params, <<"stream">>);
        Response ->
            Response
    end.

-spec stream(binary(), map()) -> {integer(), map(), binary()}.
stream(Segment, Ctx) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            Params = read_params(query(Ctx), int32),
            Encoded = sql_stream_store_hal_parse:encode_stream_id(StreamId),
            Base = <<"streams/", Encoded/binary>>,
            Canonical = canonical_query(Params),
            case maybe_redirect(Ctx, Canonical, <<"../", Base/binary, "?", Canonical/binary>>) of
                continue ->
                    read_stream(Ctx, StreamId, Base, Params);
                Response ->
                    Response
            end
    end.

%% Forwards `p < 0` is already 0. Backwards `p < -1` is already -1.
%% Failed `p` is the direction default. Failed `m` is 20. `e` is true
%% only for the exact string `1`.
read_params(Query, Width) ->
    Direction = direction(Query),
    #{
        direction => Direction,
        from => normalize_from(parsed_from(Query, Direction, Width), Direction),
        max => parsed_max(Query),
        embed => embed(Query)
    }.

direction(Query) ->
    case qget(Query, $d) of
        {ok, <<"f">>} ->
            forward;
        {ok, <<"F">>} ->
            forward;
        _ ->
            backward
    end.

parsed_from(Query, Direction, Width) ->
    case qget(Query, $p) of
        {ok, Value} ->
            case parse_width(Width, Value) of
                {ok, N} ->
                    N;
                error ->
                    default_from(Direction)
            end;
        error ->
            default_from(Direction)
    end.

parse_width(int64, Value) ->
    sql_stream_store_hal_parse:int64(Value);
parse_width(int32, Value) ->
    sql_stream_store_hal_parse:int32(Value).

default_from(forward) ->
    ?POSITION_START;
default_from(backward) ->
    ?POSITION_END.

%% Same clamp for all-stream and stream. All-stream forwards must not
%% reach the store as `-1`. The canonical URL is built after this.
normalize_from(N, forward) when N < ?POSITION_START ->
    ?POSITION_START;
normalize_from(N, backward) when N < ?POSITION_END ->
    ?POSITION_END;
normalize_from(N, _Direction) ->
    N.

parsed_max(Query) ->
    case qget(Query, $m) of
        {ok, Value} ->
            case sql_stream_store_hal_parse:int32(Value) of
                {ok, N} when N > 0 ->
                    N;
                _ ->
                    ?MAX_COUNT
            end;
        error ->
            ?MAX_COUNT
    end.

embed(Query) ->
    case qget(Query, $e) of
        {ok, <<"1">>} ->
            true;
        _ ->
            false
    end.

%% `D` matches `d`. `dd` does not. Lower form first, then upper.
qget(Query, Char) when is_integer(Char) ->
    Lower = string:lowercase(<<Char>>),
    Upper = string:uppercase(<<Char>>),
    case maps:find(Lower, Query) of
        {ok, Value} ->
            {ok, Value};
        error ->
            maps:find(Upper, Query)
    end.

%% `d`, `p`, `m`, then `&e=1` only when embed is true. Letters are
%% `f` and `b`. Values are concatenated raw.
canonical_query(#{direction := Direction, from := From, max := Max, embed := Embed}) ->
    query_string(Direction, From, Max, Embed).

query_string(Direction, From, Max, Embed) ->
    Base = iolist_to_binary([
        <<"d=">>,
        direction_letter(Direction),
        <<"&p=">>,
        integer_to_binary(From),
        <<"&m=">>,
        integer_to_binary(Max)
    ]),
    case Embed of
        true ->
            <<Base/binary, "&e=1">>;
        false ->
            Base
    end.

direction_letter(forward) ->
    <<"f">>;
direction_letter(backward) ->
    <<"b">>.

%% Compare the raw query, including the leading `?` when it is
%% non-empty. No query is not canonical. Parameter order, extra keys,
%% `e=0`, and `d=F` fail. Do not call the store on a miss.
maybe_redirect(Ctx, CanonicalQuery, Location) ->
    case use_canonical(Ctx) andalso not is_canonical(raw_query(Ctx), CanonicalQuery) of
        true ->
            {308, #{<<"location">> => Location}, <<>>};
        false ->
            continue
    end.

use_canonical(#{state := #{use_canonical_urls := false}}) ->
    false;
use_canonical(_Ctx) ->
    true.

is_canonical(RawQuery, CanonicalQuery) ->
    RawQuery =:= <<$?, CanonicalQuery/binary>>.

read_all(Ctx, #{direction := Direction, from := From, max := Max, embed := Embed} = Params, Base) ->
    case read_all_page(store(Ctx), Direction, From, Max, Embed) of
        {ok, Page} ->
            all_page(Ctx, Params, Base, Page);
        {error, Reason} ->
            error(Reason)
    end.

read_all_page(Store, forward, From, Max, Embed) ->
    sql_stream_store:read_all_forwards(Store, From, Max, Embed);
read_all_page(Store, backward, From, Max, Embed) ->
    sql_stream_store:read_all_backwards(Store, From, Max, Embed).

read_stream(Ctx, StreamId, Base, #{direction := Direction, from := From, max := Max, embed := Embed} = Params) ->
    case read_stream_page(store(Ctx), Direction, StreamId, From, Max, Embed) of
        {ok, Page} ->
            stream_page(Ctx, StreamId, Base, Params, Page);
        {error, Reason} ->
            error(Reason)
    end.

read_stream_page(Store, forward, StreamId, From, Max, Embed) ->
    sql_stream_store:read_stream_forwards(Store, StreamId, From, Max, Embed);
read_stream_page(Store, backward, StreamId, From, Max, Embed) ->
    sql_stream_store:read_stream_backwards(Store, StreamId, From, Max, Embed).

all_page(Ctx, Params, Base, #read_all_page{messages = Messages} = Page) ->
    case embed_messages(Messages, maps:get(embed, Params), path(Ctx)) of
        {error, Response} ->
            Response;
        {ok, Embedded} ->
            Self = <<Base/binary, "?", (canonical_query(Params))/binary>>,
            Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
                {<<"fromPosition">>, Page#read_all_page.from_position},
                {<<"nextPosition">>, Page#read_all_page.next_position},
                {<<"isEnd">>, Page#read_all_page.is_end},
                {<<"_links">>, page_links(path(Ctx), all_links(Base, Self, Params, Page))},
                {<<"_embedded">>, sql_stream_store_hal_json:object([
                    {<<"streamStore:message">>, Embedded}
                ])}
            ])),
            {200, all_headers(Params, Page), Body}
    end.

stream_page(Ctx, StreamId, Base, Params, #read_stream_page{messages = Messages} = Page) ->
    case embed_messages(Messages, maps:get(embed, Params), path(Ctx)) of
        {error, Response} ->
            Response;
        {ok, Embedded} ->
            Self = <<Base/binary, "?", (canonical_query(Params))/binary>>,
            Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
                {<<"lastStreamVersion">>, Page#read_stream_page.last_stream_version},
                {<<"lastStreamPosition">>, Page#read_stream_page.last_stream_position},
                {<<"fromStreamVersion">>, Page#read_stream_page.from_stream_version},
                {<<"nextStreamVersion">>, Page#read_stream_page.next_stream_version},
                {<<"isEnd">>, Page#read_stream_page.is_end},
                {<<"_links">>, page_links(path(Ctx), stream_links(Base, Self, StreamId, Params, Page))},
                {<<"_embedded">>, sql_stream_store_hal_json:object([
                    {<<"streamStore:append">>, sql_stream_store_hal_schema:get(<<"append">>)},
                    {<<"streamStore:delete-stream">>, sql_stream_store_hal_schema:get(<<"delete-stream">>)},
                    {<<"streamStore:message">>, Embedded}
                ])}
            ])),
            Status = case Page#read_stream_page.status of
                stream_not_found ->
                    404;
                _ ->
                    200
            end,
            {Status, stream_headers(Page), Body}
    end.

all_headers(#{from := From}, Page) ->
    Headers0 = #{<<"content-type">> => ?HAL_JSON},
    Headers1 = case all_etag(Page, From) of
        {ok, Position} ->
            Headers0#{
                <<"etag">> => etag_value(Position),
                <<"cache-control">> => ?NO_CACHE
            };
        none ->
            Headers0#{<<"cache-control">> => ?ONE_YEAR}
    end,
    case head_position(From, Page#read_all_page.messages) of
        none ->
            Headers1;
        {ok, Head} ->
            %% Unquoted. The page max, not `read_head_position`.
            Headers1#{<<"sss-headposition">> => integer_to_binary(Head)}
    end.

%% Backwards from -1: first message in store order, or -1. Forwards
%% and end: last in store order, or -1. Backwards and end: first in
%% store order, or -1. Otherwise none. Store order, not the embedded
%% position-descending order.
all_etag(#read_all_page{direction = backward, messages = Messages}, ?POSITION_END) ->
    {ok, store_position(Messages, first)};
all_etag(#read_all_page{direction = forward, is_end = true, messages = Messages}, _From) ->
    {ok, store_position(Messages, last)};
all_etag(#read_all_page{direction = backward, is_end = true, messages = Messages}, _From) ->
    {ok, store_position(Messages, first)};
all_etag(_Page, _From) ->
    none.

store_position([], _Which) ->
    ?POSITION_END;
store_position(Messages, first) ->
    (hd(Messages))#stream_message.position;
store_position(Messages, last) ->
    (lists:last(Messages))#stream_message.position.

%% Parsed from-position -1, any direction. Highest position in the
%% page, or -1 when the page is empty.
head_position(?POSITION_END, []) ->
    {ok, ?POSITION_END};
head_position(?POSITION_END, Messages) ->
    {ok, lists:max([Position || #stream_message{position = Position} <- Messages])};
head_position(_From, _Messages) ->
    none.

%% End, including not-found: last stream version. Else backwards from
%% -1: the same. Else none. No Cache-Control. A not-found page is end,
%% last version -1, so the 404 ETag is `"-1"`.
stream_headers(#read_stream_page{is_end = true, last_stream_version = Version}) ->
    #{
        <<"content-type">> => ?HAL_JSON,
        <<"etag">> => etag_value(Version)
    };
stream_headers(#read_stream_page{
    direction = backward,
    from_stream_version = ?STREAM_VERSION_END,
    last_stream_version = Version
}) ->
    #{
        <<"content-type">> => ?HAL_JSON,
        <<"etag">> => etag_value(Version)
    };
stream_headers(_Page) ->
    #{<<"content-type">> => ?HAL_JSON}.

etag_value(N) when is_integer(N) ->
    <<"\"", (integer_to_binary(N))/binary, "\"">>.

all_links(Base, Self, Params, #read_all_page{is_end = IsEnd, messages = Messages}) ->
    common_links() ++ navigation(Base, Self, undefined, Params, IsEnd, Messages, position) ++ [
        {<<"last">>, read_href(Base, backward, ?POSITION_END, maps:get(max, Params), maps:get(embed, Params)), undefined}
    ].

stream_links(Base, Self, StreamId, Params, #read_stream_page{is_end = IsEnd, messages = Messages}) ->
    common_links() ++ navigation(Base, Self, StreamId, Params, IsEnd, Messages, version) ++ [
        {<<"last">>, read_href(Base, backward, ?STREAM_VERSION_END, maps:get(max, Params), maps:get(embed, Params)), undefined},
        {<<"streamStore:metadata">>, <<Base/binary, "/metadata">>, undefined}
    ].

navigation(Base, Self, FeedTitle, #{max := Max, embed := Embed}, IsEnd, Messages, Field) ->
    First = read_href(Base, forward, ?POSITION_START, Max, Embed),
    [
        {<<"first">>, First, undefined}
    ] ++ previous(Base, Self, First, Max, Embed, IsEnd, Messages, Field) ++ [
        {<<"streamStore:feed">>, Self, FeedTitle},
        {<<"self">>, Self, FeedTitle}
    ] ++ next(Base, Self, Max, Embed, IsEnd, Messages, Field).

previous(Base, Self, First, Max, Embed, IsEnd, Messages, Field) ->
    case Self =/= First andalso not IsEnd andalso Messages =/= [] of
        true ->
            From = lists:min([field(Field, Message) || Message <- Messages]) - 1,
            [{<<"previous">>, read_href(Base, backward, From, Max, Embed), undefined}];
        false ->
            []
    end.

next(Base, Self, Max, Embed, IsEnd, Messages, Field) ->
    Last = read_href(Base, backward, ?POSITION_END, Max, Embed),
    case Self =/= Last andalso not IsEnd andalso Messages =/= [] of
        true ->
            From = lists:max([field(Field, Message) || Message <- Messages]) + 1,
            [{<<"next">>, read_href(Base, forward, From, Max, Embed), undefined}];
        false ->
            []
    end.

field(position, #stream_message{position = Position}) ->
    Position;
field(version, #stream_message{stream_version = Version}) ->
    Version.

read_href(Base, Direction, From, Max, Embed) ->
    <<Base/binary, "?", (query_string(Direction, From, Max, Embed))/binary>>.

common_links() ->
    [
        {<<"streamStore:index">>, <<>>, <<"Index">>},
        {<<"streamStore:find">>, <<"streams/{streamId}">>, <<"Find a Stream">>},
        {<<"streamStore:feed-browser">>, <<"streams{?p,t,m}">>, <<"Browse Streams">>}
    ].

page_links(Path, Items) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Pairs = [
        {Rel, sql_stream_store_hal_links:link(<<Prefix/binary, Href/binary>>, Title)}
     || {Rel, Href, Title} <- Items
    ],
    sql_stream_store_hal_json:object(Pairs ++ [
        {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
    ]).

%% Position descending, including a forwards page. An array even for
%% one message. Links use the page path, not a message path.
embed_messages(Messages, Embed, Path) ->
    Sorted = lists:sort(
        fun(#stream_message{position = A}, #stream_message{position = B}) ->
            A > B
        end,
        Messages
    ),
    build_messages(Sorted, Embed, Path, []).

build_messages([], _Embed, _Path, Acc) ->
    {ok, lists:reverse(Acc)};
build_messages([Message | Rest], Embed, Path, Acc) ->
    case message_resource(Message, Embed, Path) of
        {ok, Resource} ->
            build_messages(Rest, Embed, Path, [Resource | Acc]);
        error ->
            {error, json_reader()}
    end.

message_resource(Message, Embed, Path) ->
    case payload(Embed, Message) of
        error ->
            error;
        Payload ->
            case metadata_object(Message#stream_message.json_metadata) of
                error ->
                    error;
                Metadata ->
                    {ok, message_object(Message, Payload, Metadata, Path)}
            end
    end.

%% Do not call `get_json_data` when embed is false. Empty or missing
%% payload is omitted. A non-object is 400, not a string in a 200.
payload(false, _Message) ->
    undefined;
payload(true, Message) ->
    case sql_stream_store:get_json_data(Message) of
        {ok, undefined} ->
            undefined;
        {ok, <<>>} ->
            undefined;
        {ok, Bin} when is_binary(Bin) ->
            case parse_object(Bin) of
                {ok, Object} ->
                    Object;
                error ->
                    error
            end;
        {error, Reason} ->
            error(Reason)
    end.

metadata_object(undefined) ->
    undefined;
metadata_object(null) ->
    undefined;
metadata_object(<<>>) ->
    undefined;
metadata_object(Bin) when is_binary(Bin) ->
    case parse_object(Bin) of
        {ok, Object} ->
            Object;
        error ->
            error
    end;
metadata_object(_) ->
    error.

parse_object(Bin) ->
    try sql_stream_store_hal_json:decode(Bin) of
        {object, _} = Object ->
            {ok, Object};
        _ ->
            error
    catch
        _:_ ->
            error
    end.

message_object(Message, Payload, Metadata, Path) ->
    sql_stream_store_hal_json:object(
        message_fields(Message, Payload, Metadata) ++ [
            {<<"_links">>, message_links(
                Path,
                Message#stream_message.stream_id,
                Message#stream_message.stream_version
            )}
        ]
    ).

%% Payload loaded. Pairs are the message object without `_links`.
%% A non-object payload or metadata is `error`. Null and empty values
%% stay `undefined` so `object/1` omits them. Integers stay integers.
%% `createdUtc` is the ISO-8601 `Z` form.
-spec message_state(#stream_message{}) -> {ok, [{binary(), term()}]} | error.
message_state(Message) ->
    case payload(true, Message) of
        error ->
            error;
        Payload ->
            case metadata_object(Message#stream_message.json_metadata) of
                error ->
                    error;
                Metadata ->
                    {ok, message_fields(Message, Payload, Metadata)}
            end
    end.

message_fields(
    #stream_message{
        message_id = MessageId,
        created_utc = Created,
        position = Position,
        stream_id = StreamId,
        stream_version = Version,
        type = Type
    },
    Payload,
    Metadata
) ->
    [
        {<<"messageId">>, message_id(MessageId)},
        {<<"createdUtc">>, format_utc(Created)},
        {<<"position">>, number(Position)},
        {<<"streamId">>, omit_empty(StreamId)},
        {<<"streamVersion">>, number(Version)},
        {<<"type">>, omit_empty(Type)},
        {<<"payload">>, Payload},
        {<<"metadata">>, Metadata}
    ].

message_links(Path, StreamId, Version) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Encoded = sql_stream_store_hal_parse:encode_stream_id(omit_empty_id(StreamId)),
    VersionBin = integer_to_binary(Version),
    Href = <<Prefix/binary, "streams/", Encoded/binary, "/", VersionBin/binary>>,
    Title = <<(omit_empty_id(StreamId))/binary, "@", VersionBin/binary>>,
    Feed = <<Prefix/binary, "streams/", Encoded/binary>>,
    sql_stream_store_hal_json:object([
        {<<"streamStore:message">>, sql_stream_store_hal_links:link(Href, Title)},
        {<<"self">>, sql_stream_store_hal_links:link(Href, Title)},
        {<<"streamStore:feed">>, sql_stream_store_hal_links:link(Feed, omit_empty(StreamId))},
        {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
    ]).

message_id(<<>>) ->
    undefined;
message_id(Id) when is_binary(Id) ->
    string:lowercase(Id);
message_id(_) ->
    undefined.

omit_empty(<<>>) ->
    undefined;
omit_empty(Bin) when is_binary(Bin) ->
    Bin;
omit_empty(_) ->
    undefined.

omit_empty_id(Id) ->
    case omit_empty(Id) of
        undefined ->
            <<>>;
        Bin ->
            Bin
    end.

number(N) when is_integer(N) ->
    N;
number(_) ->
    undefined.

%% UTC ISO-8601, `Z` suffix. The store clock is microseconds. Six
%% fractional digits, trailing zeros trimmed, no decimal point when
%% the fraction is 0. The seventh digit is the zero 100-nanosecond
%% place and is not emitted. Not a bare integer. Not `+00:00`.
format_utc(Micro) when is_integer(Micro), Micro >= 0 ->
    {{Year, Month, Day}, {Hour, Minute, Second}} =
        calendar:system_time_to_universal_time(Micro, microsecond),
    iolist_to_binary([
        pad(Year, 4),
        $-,
        pad(Month, 2),
        $-,
        pad(Day, 2),
        $T,
        pad(Hour, 2),
        $:,
        pad(Minute, 2),
        $:,
        pad(Second, 2),
        fraction(Micro rem 1000000),
        $Z
    ]);
format_utc(_) ->
    undefined.

fraction(0) ->
    <<>>;
fraction(Micros) when Micros > 0, Micros < 1000000 ->
    <<$., (trim_zeros(pad(Micros, 6)))/binary>>.

trim_zeros(Bin) ->
    trim_zeros(Bin, byte_size(Bin)).

trim_zeros(Bin, N) ->
    case binary:at(Bin, N - 1) of
        $0 when N > 1 ->
            trim_zeros(Bin, N - 1);
        _ ->
            binary:part(Bin, 0, N)
    end.

pad(N, Width) when is_integer(N), N >= 0 ->
    Bin = integer_to_binary(N),
    case byte_size(Bin) >= Width of
        true ->
            Bin;
        false ->
            <<(binary:copy(<<"0">>, Width - byte_size(Bin)))/binary, Bin/binary>>
    end.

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

query(#{query := Query}) ->
    Query.

raw_query(#{raw_query := RawQuery}) ->
    RawQuery.

path(#{req := Req}) ->
    cowboy_req:path(Req).

store(#{state := #{store := Store}}) ->
    Store.

%%%-------------------------------------------------------------------
%% @doc HAL pipeline. One plain Cowboy handler. Not `cowboy_rest`.
%%
%% Cowboy has a single catch-all route so it cannot skip an earlier
%% template. First match is `sql_stream_store_hal_routes`.
%%
%% Order: catch, parse the query case-sensitively and keep the raw
%% query, exact `HEAD` rewrite to GET and discard the body, then the
%% first matching route. No match, or a matched route that falls
%% through, is 404 with an empty body. No HAL document.
%%
%% Method match on a branch is ignore-case. The `HEAD` rewrite is
%% exact. Lowercase `head` is not rewritten.
%%
%% `GET /spike` stays the phase-0 308. It is not a route and not a
%% HAL document. Do not let it collide with a real route.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_handler).

-export([init/2, spike_path/0, spike_location/0]).

-define(SPIKE_PATH, <<"/spike">>).
-define(SPIKE_LOCATION, <<"../streams/a-stream?d=b&p=-1&m=20">>).
-define(HAL_JSON, <<"application/hal+json">>).
-define(TEXT_MARKDOWN, <<"text/markdown">>).
-define(SCHEMA_JSON, <<"application/schema+json">>).
-define(MEDIA_ANY, <<"*/*">>).
-define(CORS_HEADERS, <<"Content-Type,X-Requested-With,Authorization">>).
-define(CORS_ORIGIN, <<"*">>).

-spec spike_path() -> binary().
spike_path() ->
    ?SPIKE_PATH.

-spec spike_location() -> binary().
spike_location() ->
    ?SPIKE_LOCATION.

init(Req0, State) ->
    try
        Req = case cowboy_req:path(Req0) of
            ?SPIKE_PATH ->
                spike(Req0);
            _Path ->
                pipeline(Req0, State)
        end,
        {ok, Req, State}
    catch
        Class:Reason:Stack ->
            logger:error("hal pipeline ~p:~p ~p", [Class, Reason, Stack]),
            {ok, server_error(Req0, Reason), State}
    end.

%% Not a route. Any method. Relative `Location`. Empty body.
%% `Content-Length` is set. The body is not chunked.
spike(Req) ->
    reply(308, #{<<"location">> => ?SPIKE_LOCATION}, <<>>, Req).

pipeline(Req, State) ->
    %% Keep the raw query, including the leading `?` when it is
    %% non-empty. Parsing must not rewrite it. Do not write it back.
    RawQuery = raw_query(Req),
    Query = sql_stream_store_hal_query:parse(RawQuery),
    {Method, Head} = rewrite_head(request_method(Req)),
    Ctx = #{
        req => Req,
        method => Method,
        head => Head,
        raw_query => RawQuery,
        query => Query,
        state => State
    },
    {Status0, Headers0, Body0} = dispatch(cowboy_req:path(Req), Ctx),
    %% Discard after the GET branch. Do not special-case HEAD inside
    %% a handler. Content-Length is the bytes actually sent.
    Body1 = case Head of
        true ->
            <<>>;
        false ->
            Body0
    end,
    %% After the handler, including a stream 404 that carries an ETag.
    %% A match is 304 with no body. Do not copy Content-Type or Location.
    {Status, Headers, Body} = maybe_not_modified(Req, Status0, Headers0, Body1),
    reply(Status, Headers, Body, Req).

%% Cowboy 2.12 rejects `TRACE` before the handler. The clear protocol
%% rewrites those five bytes to `TRACX`. Map them back. The client sent
%% `TRACE`.
request_method(Req) ->
    case cowboy_req:method(Req) of
        <<"TRACX">> ->
            <<"TRACE">>;
        Method ->
            Method
    end.

%% Exact method `HEAD` only. Lowercase `head` is not this branch.
rewrite_head(<<"HEAD">>) ->
    {<<"GET">>, true};
rewrite_head(Method) ->
    {Method, false}.

raw_query(Req) ->
    case cowboy_req:qs(Req) of
        undefined ->
            <<>>;
        <<>> ->
            <<>>;
        Qs ->
            <<"?", Qs/binary>>
    end.

dispatch(Path, Ctx) ->
    case sql_stream_store_hal_routes:match(Path) of
        nomatch ->
            not_found();
        Route ->
            dispatch_route(Route, Ctx)
    end.

dispatch_route(Route, #{method := Method} = Ctx) ->
    Allowed = sql_stream_store_hal_routes:allowed(Route),
    case classify(Method, Allowed) of
        options ->
            options(Allowed);
        not_allowed ->
            method_not_allowed(Allowed);
        allowed ->
            case invoke(Route, Ctx) of
                fallthrough ->
                    not_found();
                Response ->
                    Response
            end
    end.

%% OPTIONS is ignore-case, and it is answered before a method branch.
%% A method that is allowed but has no branch falls through to 404.
classify(Method, Allowed) ->
    case string:lowercase(Method) of
        <<"options">> ->
            options;
        Lower ->
            case lists:member(Lower, allowed_methods(Allowed)) of
                true ->
                    allowed;
                false ->
                    not_allowed
            end
    end.

allowed_methods(Allowed) ->
    [string:lowercase(Method) || Method <- binary:split(Allowed, <<",">>, [global])].

invoke(index, Ctx) ->
    get_accept(Ctx, [?HAL_JSON], fun index_ok/1);
invoke(all_stream, Ctx) ->
    get_accept(Ctx, [?HAL_JSON], fun sql_stream_store_hal_read:all_stream/1);
invoke({all_stream_message, Position}, Ctx) ->
    get_accept(Ctx, [?HAL_JSON], fun(C) ->
        sql_stream_store_hal_message:all_stream(Position, C)
    end);
%% The browser does not check Accept. A navigation Accept of
%% `text/html` is still this branch. HEAD was rewritten to GET.
%% POST is already 405. OPTIONS is already the CORS response.
invoke(browser, Ctx) ->
    case method_is(Ctx, <<"get">>) of
        true ->
            sql_stream_store_hal_browser:get(Ctx);
        false ->
            fallthrough
    end;
invoke({stream, Id}, Ctx) ->
    case branch_method(Ctx) of
        <<"get">> ->
            accept_then(Ctx, [?HAL_JSON], fun(C) ->
                sql_stream_store_hal_read:stream(Id, C)
            end);
        <<"post">> ->
            %% Accept before the fun, so a 406 does not read the body.
            accept_then(Ctx, [?HAL_JSON], fun(C) ->
                sql_stream_store_hal_stream:append(Id, C)
            end);
        <<"delete">> ->
            %% DELETE does not check Accept.
            sql_stream_store_hal_stream:delete(Id, Ctx);
        _ ->
            fallthrough
    end;
invoke({metadata, Id}, Ctx) ->
    case branch_method(Ctx) of
        <<"get">> ->
            accept_then(Ctx, [?HAL_JSON], fun(C) ->
                sql_stream_store_hal_metadata:get(Id, C)
            end);
        <<"post">> ->
            %% Accept before the fun, so a 406 does not read the body.
            %% Request Content-Type is not checked. DELETE is already 405.
            accept_then(Ctx, [?HAL_JSON], fun(C) ->
                sql_stream_store_hal_metadata:post(Id, C)
            end);
        _ ->
            fallthrough
    end;
%% Accept is `text/markdown`, `application/schema+json`, or `*/*`.
%% Selection is in the docs module. Unknown rel falls through.
%% Not a HAL body. No ETag.
invoke({docs, Rel}, Ctx) ->
    get_accept(Ctx, [?TEXT_MARKDOWN, ?SCHEMA_JSON], fun(C) ->
        sql_stream_store_hal_docs:get(Rel, C)
    end);
invoke({message, Id, P}, Ctx) ->
    %% Allow-list already ran, so POST is already 405. Guid, then
    %% int. A hyphenated guid, an N guid, a braced or parenthesized
    %% guid, and the X form take the message-id branch. `-1`, `0`,
    %% and `00` take the version branch. The nil guid is a successful
    %% parse and is the message-id branch, not a version. Anything
    %% else falls through to 404 empty.
    case sql_stream_store_hal_parse:guid(P) of
        true ->
            message_id_branch(Id, P, Ctx);
        false ->
            case sql_stream_store_hal_parse:int32(P) of
                {ok, Version} ->
                    message_version_branch(Id, Version, Ctx);
                error ->
                    fallthrough
            end
    end.

%% GET and HEAD fall through to 404 empty. Do not scan the stream
%% to invent a read-by-id. DELETE does not check Accept.
message_id_branch(Id, P, Ctx) ->
    case branch_method(Ctx) of
        <<"delete">> ->
            sql_stream_store_hal_message:delete_by_id(Id, P, Ctx);
        _ ->
            fallthrough
    end.

%% Accept required on GET only. DELETE does not check Accept.
message_version_branch(Id, Version, Ctx) ->
    case branch_method(Ctx) of
        <<"get">> ->
            accept_then(Ctx, [?HAL_JSON], fun(C) ->
                sql_stream_store_hal_message:get_by_version(Id, Version, C)
            end);
        <<"delete">> ->
            sql_stream_store_hal_message:delete_by_version(Id, Version, Ctx);
        _ ->
            fallthrough
    end.

get_accept(Ctx, Types, Fun) ->
    case method_is(Ctx, <<"get">>) of
        true ->
            accept_then(Ctx, Types, Fun);
        false ->
            %% Allowed, but not the GET branch. `head` lands here.
            fallthrough
    end.

accept_then(#{req := Req} = Ctx, Types, Fun) ->
    case accepts(Req, Types) of
        true ->
            Fun(Ctx);
        false ->
            not_acceptable(Types)
    end.

method_is(#{method := Method}, Expected) ->
    string:lowercase(Method) =:= Expected.

branch_method(#{method := Method}) ->
    string:lowercase(Method).

%% Split commas. `*` matches. A weak tag matches when its quoted body
%% equals the strong ETag. An exact quoted tag still matches. On
%% match, copy only the headers a 304 is allowed to keep.
maybe_not_modified(Req, Status, Headers, Body) ->
    case header_value(<<"etag">>, Headers) of
        undefined ->
            {Status, Headers, Body};
        ETag ->
            case none_match(Req, ETag) of
                true ->
                    {304, not_modified_headers(Headers), <<>>};
                false ->
                    {Status, Headers, Body}
            end
    end.

none_match(Req, ETag) ->
    case cowboy_req:header(<<"if-none-match">>, Req) of
        undefined ->
            false;
        Header ->
            lists:any(
                fun(Tag) -> tag_matches(string:trim(Tag), ETag) end,
                binary:split(Header, <<",">>, [global])
            )
    end.

tag_matches(<<>>, _ETag) ->
    false;
tag_matches(<<"*">>, _ETag) ->
    true;
tag_matches(ETag, ETag) ->
    true;
tag_matches(<<"W/", Rest/binary>>, ETag) ->
    string:trim(Rest) =:= ETag;
tag_matches(<<"w/", Rest/binary>>, ETag) ->
    string:trim(Rest) =:= ETag;
tag_matches(_, _) ->
    false.

not_modified_headers(Headers) ->
    maps:filter(
        fun(Key, _Value) ->
            lists:member(string:lowercase(Key), [
                <<"cache-control">>,
                <<"content-location">>,
                <<"date">>,
                <<"etag">>,
                <<"expires">>,
                <<"vary">>
            ])
        end,
        Headers
    ).

header_value(Name, Headers) ->
    Name1 = string:lowercase(Name),
    case [Value || {Key, Value} <- maps:to_list(Headers), string:lowercase(Key) =:= Name1] of
        [Value | _] ->
            Value;
        [] ->
            undefined
    end.

index_ok(#{state := #{index_body := Body}}) ->
    %% The snapshot built at start is the body. No store call. No ETag.
    %% No Cache-Control.
    {200, #{<<"content-type">> => ?HAL_JSON}, Body}.

%% Missing Accept is not acceptable. `*/*` matches. `application/*`
%% does not. `q=0` is not a rejection. Compare after lowercasing.
accepts(Req, Allowed) ->
    case cowboy_req:header(<<"accept">>, Req) of
        undefined ->
            false;
        Header ->
            lists:any(
                fun(Type) ->
                    Type =:= ?MEDIA_ANY orelse lists:member(Type, Allowed)
                end,
                media_types(Header)
            )
    end.

media_types(Header) ->
    [media_type(Part) || Part <- binary:split(Header, <<",">>, [global])].

media_type(Part) ->
    [Type | _] = binary:split(string:trim(Part), <<";">>),
    string:lowercase(string:trim(Type)).

not_found() ->
    {404, #{}, <<>>}.

method_not_allowed(Allowed) ->
    %% `Allowed` and `Allow`, same list, no spaces. Do not replace
    %% `Allowed` with `Allow`. Empty body. No CORS headers.
    {405, #{
        <<"allowed">> => Allowed,
        <<"allow">> => Allowed
    }, <<>>}.

options(Allowed) ->
    %% 200, empty body, no `Allowed` header. CORS is this response only.
    {200, #{
        <<"access-control-allow-methods">> => Allowed,
        <<"access-control-allow-headers">> => ?CORS_HEADERS,
        <<"access-control-allow-origin">> => ?CORS_ORIGIN
    }, <<>>}.

not_acceptable(Types) ->
    Detail = iolist_to_binary([
        <<"The target resource only understands ">>,
        lists:join(<<", ">>, Types),
        <<".">>
    ]),
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, <<"Not Acceptable">>},
        {<<"title">>, <<"Not Acceptable">>},
        {<<"detail">>, Detail}
    ])),
    {406, #{<<"content-type">> => ?HAL_JSON}, Body}.

server_error(Req, Reason) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, error_type(Reason)},
        {<<"title">>, <<"Internal Server Error">>}
    ])),
    reply(500, #{<<"content-type">> => ?HAL_JSON}, Body, Req).

error_type(uri_format) ->
    <<"UriFormatException">>;
error_type(disposed) ->
    <<"ObjectDisposedException">>;
error_type(badarg) ->
    <<"ArgumentException">>;
error_type({badarg, _}) ->
    <<"ArgumentException">>;
error_type(Reason) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
error_type({Reason, _}) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
error_type(Reason) ->
    iolist_to_binary(io_lib:format("~0tp", [Reason])).

%% `cowboy_req:reply/4` sets `Content-Length` from the body. Set it
%% explicitly as well. Do not set `transfer-encoding`. Do not chunk.
reply(Status, Headers, Body, Req) ->
    cowboy_req:reply(
        Status,
        Headers#{<<"content-length">> => integer_to_binary(iolist_size(Body))},
        Body,
        Req
    ).

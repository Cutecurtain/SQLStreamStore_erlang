%%%-------------------------------------------------------------------
%% @doc One socket per request. `gen_tcp`, `Content-Length`, no `httpc`.
%%
%% `httpc` is not used. A 308 must come back as 308, and `Location`
%% must be the relative bytes the server set. Absolutizing that header
%% would send the next request at `/` and drop the prefix.
%%
%% Follows 301, 302, 303, and 308. Does not follow 307. Maximum 50
%% hops. One more is an error. Relative `Location` resolves against
%% the previous request URI, so the prefix stays. 308 keeps the method
%% and the body. 301 POST becomes GET and drops the body. 301 of any
%% other method keeps the method and drops the body. 302 and 303 keep
%% HEAD and otherwise become GET and drop the body.
%%
%% The no-follow option is the phase-0 spike only. That caller sees
%% the `Location` bytes the server sent, not an absolutized URI.
%%
%% A successful response includes `uri`, the final request URI after
%% redirects. `follow/3` resolves a link href against that URI and
%% GETs it. `request_href/5` is the same resolution for a method that
%% is not GET. Set-metadata POSTs the metadata resource's `self`
%% href that way. Relative resolution keeps the prefix. Do not
%% resolve against `/`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_transport).

-export([request/5, request/6, follow/3, request_href/5]).

-define(TIMEOUT, 5000).
-define(MAX_REDIRECTS, 50).

-spec request(binary(), binary(), binary(), [{binary(), binary()}], binary()) ->
    {ok, map()} | {error, term()}.
request(Base, Method, Path, Headers, Body) ->
    request(Base, Method, Path, Headers, Body, #{}).

-spec request(binary(), binary(), binary(), [{binary(), binary()}], binary(), map()) ->
    {ok, map()} | {error, term()}.
request(Base, Method, Path, Headers, Body, Opts)
    when is_binary(Base), is_binary(Method), is_binary(Path), is_binary(Body), is_map(Opts) ->
    try
        do_request(Base, Method, Path, Headers, Body, Opts)
    catch
        Class:Reason:Stack ->
            {error, {Class, Reason, Stack}}
    end.

do_request(Base, Method, Path, Headers, Body, Opts) ->
    Follow = maps:get(follow, Opts, true),
    case parse_base(Base) of
        {ok, BaseUri} ->
            Uri = join_relative(BaseUri, Path),
            send_follow(Uri, Method, Headers, Body, 0, Follow);
        {error, Reason} ->
            {error, Reason}
    end.

%% GET `Href` resolved against the page URI. The page URI is the
%% request that returned the link, after redirects. A relative href
%% replaces the last path segment, so `../` stays under the prefix.
-spec follow(map(), binary(), [{binary(), binary()}]) -> {ok, map()} | {error, term()}.
follow(PageUri, Href, Headers) when is_map(PageUri), is_binary(Href), is_list(Headers) ->
    request_href(PageUri, <<"GET">>, Href, Headers, <<>>).

%% Same resolution as `follow/3`. 308 keeps the method and the body.
%% 301, 302, and 303 still become GET and drop the body. Do not
%% resolve the href against `/`.
-spec request_href(map(), binary(), binary(), [{binary(), binary()}], binary()) ->
    {ok, map()} | {error, term()}.
request_href(PageUri, Method, Href, Headers, Body)
    when is_map(PageUri), is_binary(Method), is_binary(Href), is_list(Headers), is_binary(Body) ->
    try
        send_follow(resolve(PageUri, Href), Method, Headers, Body, 0, true)
    catch
        Class:Reason:Stack ->
            {error, {Class, Reason, Stack}}
    end.

send_follow(Uri, Method, Headers, Body, _Count, false) ->
    case exchange(Uri, Method, Headers, Body) of
        {ok, Resp} ->
            {ok, Resp#{uri => Uri}};
        {error, Reason} ->
            {error, Reason}
    end;
send_follow(Uri, Method, Headers, Body, Count, true) ->
    case exchange(Uri, Method, Headers, Body) of
        {ok, Resp} ->
            maybe_follow(Uri, Method, Headers, Body, Count, Resp);
        {error, Reason} ->
            {error, Reason}
    end.

%% Fifty followed hops are the maximum. The response that would be hop
%% 51 is an error. A non-redirect at the limit is still that response.
maybe_follow(Uri, Method, Headers, Body, Count, #{status := Status, headers := RespHeaders} = Resp) ->
    case redirect_location(Status, RespHeaders) of
        undefined ->
            {ok, Resp#{uri => Uri}};
        _Location when Count >= ?MAX_REDIRECTS ->
            {error, too_many_redirects};
        Location ->
            Next = resolve(Uri, Location),
            {Method1, Body1} = next_request(Status, Method, Body),
            send_follow(Next, Method1, next_headers(Headers, Body1), Body1, Count + 1, true)
    end.

exchange(#{host := Host, port := Port} = Uri, Method, Headers, Body) ->
    case gen_tcp:connect(connect_addr(Host), Port, [
        binary,
        {active, false},
        {packet, raw},
        {nodelay, true}
    ], ?TIMEOUT) of
        {ok, Sock} ->
            try
                ok = gen_tcp:send(Sock, format(Uri, Method, request_target(Uri), Headers, Body)),
                read_response(Sock, Method)
            catch
                Class:Reason ->
                    {error, {Class, Reason}}
            after
                gen_tcp:close(Sock)
            end;
        {error, Reason} ->
            {error, {connect, Reason}}
    end.

connect_addr(<<"127.0.0.1">>) ->
    {127, 0, 0, 1};
connect_addr(Host) when is_binary(Host) ->
    binary_to_list(Host).

%% 301 POST becomes GET and drops the body. 301 of anything else keeps
%% the method and drops the body. 302 and 303 keep HEAD and otherwise
%% become GET and drop the body. 308 keeps the method and the body.
%% 307 is not in this function. It is not followed.
next_request(301, <<"POST">>, _Body) ->
    {<<"GET">>, <<>>};
next_request(301, Method, _Body) ->
    {Method, <<>>};
next_request(302, <<"HEAD">>, _Body) ->
    {<<"HEAD">>, <<>>};
next_request(302, _Method, _Body) ->
    {<<"GET">>, <<>>};
next_request(303, <<"HEAD">>, _Body) ->
    {<<"HEAD">>, <<>>};
next_request(303, _Method, _Body) ->
    {<<"GET">>, <<>>};
next_request(308, Method, Body) ->
    {Method, Body}.

next_headers(Headers, <<>>) ->
    drop_names(Headers, [<<"content-type">>, <<"content-length">>]);
next_headers(Headers, _Body) ->
    drop_names(Headers, [<<"content-length">>]).

drop_names(Headers, Names) ->
    [
        {Name, Value}
     || {Name, Value} <- Headers,
        not lists:member(string:lowercase(Name), Names)
    ].

redirect_location(Status, Headers)
    when Status =:= 301; Status =:= 302; Status =:= 303; Status =:= 308 ->
    case header_values(<<"location">>, Headers) of
        [Value] ->
            case string:trim(Value) of
                <<>> ->
                    undefined;
                Location ->
                    Location
            end;
        _ ->
            undefined
    end;
redirect_location(_Status, _Headers) ->
    undefined.

header_values(Name, Headers) ->
    Name1 = string:lowercase(Name),
    [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1].

%% RFC 3986 resolution against the previous request URI. A leading
%% slash replaces the path and drops the prefix. A relative segment
%% replaces the last segment, so `stream?d=b&p=-1&m=20` from
%% `/{guid}/stream` stays under the prefix. Do not resolve against `/`.
resolve(Uri, Location) ->
    case classify_location(Location) of
        {absolute, Absolute} ->
            Absolute;
        {scheme_relative, Rest} ->
            parse_scheme_relative(maps:get(scheme, Uri, <<"http">>), Rest);
        relative ->
            merge_relative(Uri, Location)
    end.

classify_location(<<"//", Rest/binary>>) ->
    {scheme_relative, Rest};
classify_location(Location) ->
    case binary:match(Location, <<"://">>) of
        nomatch ->
            relative;
        {Pos, _} ->
            Scheme = binary:part(Location, 0, Pos),
            case scheme_ok(Scheme) of
                true ->
                    {absolute, parse_absolute(Location)};
                false ->
                    relative
            end
    end.

scheme_ok(<<>>) ->
    false;
scheme_ok(Scheme) ->
    lists:all(fun scheme_char/1, binary_to_list(Scheme)).

scheme_char(C) ->
    (C >= $A andalso C =< $Z) orelse
        (C >= $a andalso C =< $z) orelse
        (C >= $0 andalso C =< $9) orelse
        C =:= $+ orelse C =:= $- orelse C =:= $..

parse_absolute(Location) ->
    [Scheme, Rest] = binary:split(Location, <<"://">>),
    parse_scheme_relative(Scheme, Rest).

parse_scheme_relative(Scheme, Rest) ->
    {Authority, PathQuery} = split_authority_rest(Rest),
    {Host, Port} = split_host_port(Authority, default_port(Scheme)),
    {Path0, Query} = split_query(PathQuery),
    Path = case Path0 of
        <<>> ->
            <<"/">>;
        <<$/, _/binary>> = Absolute ->
            normalize_path(Absolute);
        Relative ->
            normalize_path(<<$/, Relative/binary>>)
    end,
    #{scheme => Scheme, host => Host, port => Port, path => Path, query => Query}.

split_authority_rest(Rest) ->
    case binary:split(Rest, <<"/">>) of
        [Authority, Path] ->
            {Authority, <<$/, Path/binary>>};
        [Authority] ->
            case binary:split(Authority, <<"?">>) of
                [Host, Query] ->
                    {Host, <<$?, Query/binary>>};
                [Host] ->
                    {Host, <<>>}
            end
    end.

default_port(<<"https">>) ->
    443;
default_port(_) ->
    80.

merge_relative(#{path := BasePath} = Uri, Location) ->
    {RefPath, RefQuery} = split_query(Location),
    Path = case RefPath of
        <<>> ->
            BasePath;
        <<$/, _/binary>> ->
            normalize_path(RefPath);
        _ ->
            normalize_path(merge_paths(BasePath, RefPath))
    end,
    Query = case RefQuery of
        undefined when RefPath =:= <<>> ->
            maps:get(query, Uri);
        undefined ->
            undefined;
        RefQuery ->
            RefQuery
    end,
    Uri#{path => Path, query => Query}.

merge_paths(BasePath, RefPath) ->
    case binary:split(BasePath, <<"/">>, [global]) of
        [_] ->
            RefPath;
        Segments ->
            iolist_to_binary([
                lists:join(<<"/">>, lists:droplast(Segments)),
                <<"/">>,
                RefPath
            ])
    end.

normalize_path(Path) ->
    Absolute = byte_size(Path) > 0 andalso binary:first(Path) =:= $/,
    Segments = lists:foldl(
        fun
            (<<>>, Acc) ->
                Acc;
            (<<".">>, Acc) ->
                Acc;
            (<<"..">>, []) ->
                [];
            (<<"..">>, Acc) ->
                lists:droplast(Acc);
            (Segment, Acc) ->
                Acc ++ [Segment]
        end,
        [],
        binary:split(Path, <<"/">>, [global])
    ),
    Joined = iolist_to_binary(lists:join(<<"/">>, Segments)),
    case Absolute of
        true ->
            <<$/, Joined/binary>>;
        false ->
            Joined
    end.

parse_base(<<"http://", Rest/binary>>) ->
    case binary:split(Rest, <<"/">>) of
        [Authority, Path] ->
            case split_host_port(Authority, 80) of
                {Host, Port} when is_integer(Port) ->
                    {ok, #{
                        scheme => <<"http">>,
                        host => Host,
                        port => Port,
                        base_path => <<$/, Path/binary>>
                    }};
                error ->
                    {error, bad_base}
            end;
        _ ->
            {error, bad_base}
    end;
parse_base(_) ->
    {error, bad_base}.

split_host_port(Authority, Default) ->
    case binary:split(Authority, <<":">>) of
        [Host, PortBin] when Host =/= <<>> ->
            try binary_to_integer(PortBin) of
                Port when Port > 0, Port < 65536 ->
                    {Host, Port};
                _ ->
                    error
            catch
                _:_ ->
                    error
            end;
        [Host] when Host =/= <<>> ->
            {Host, Default};
        _ ->
            error
    end.

%% Base path ends with `/`. The relative path has no leading slash.
%% A query in the relative path is not part of the path.
join_relative(#{base_path := BasePath} = Base, Relative) ->
    {RelPath, Query} = split_query(Relative),
    Base#{
        path => <<BasePath/binary, RelPath/binary>>,
        query => Query
    }.

split_query(Target) ->
    case binary:split(Target, <<"?">>) of
        [Path, Query] ->
            {Path, Query};
        [Path] ->
            {Path, undefined}
    end.

request_target(#{path := Path, query := undefined}) ->
    Path;
request_target(#{path := Path, query := Query}) ->
    <<Path/binary, $?, Query/binary>>.

format(Uri, Method, Target, Headers, Body) ->
    [
        Method,
        <<" ">>,
        Target,
        <<" HTTP/1.1\r\n">>,
        header_lines(wire_headers(Uri, Headers, Body)),
        <<"\r\n">>,
        Body
    ].

%% Hop-by-hop headers that would pin the next socket are dropped.
%% `Host` is this request's host, not a rewritten loopback address.
%% The port is included when it is not the default for the scheme.
%% `Content-Length` is recomputed. `Authorization` and
%% `If-None-Match` are not sent.
wire_headers(Uri, Headers, Body) ->
    Drop = [
        <<"host">>,
        <<"connection">>,
        <<"content-length">>,
        <<"transfer-encoding">>,
        <<"keep-alive">>,
        <<"proxy-authenticate">>,
        <<"proxy-authorization">>,
        <<"te">>,
        <<"trailer">>,
        <<"upgrade">>,
        <<"authorization">>,
        <<"if-none-match">>
    ],
    Kept = [
        {Name, Value}
     || {Name, Value} <- Headers,
        not lists:member(string:lowercase(Name), Drop)
    ],
    Length = case Body of
        <<>> ->
            [];
        _ ->
            [{<<"Content-Length">>, integer_to_binary(iolist_size(Body))}]
    end,
    [{<<"Host">>, host_header(Uri)}, {<<"Connection">>, <<"close">>} | Kept] ++ Length.

%% `http` omits 80. `https` omits 443. Any other port is `host:port`.
%% The host bytes are the URI host. Do not resolve the name and write
%% the address. A caller-supplied `Host` was already dropped.
host_header(#{host := Host, port := Port} = Uri) ->
    Scheme = maps:get(scheme, Uri, <<"http">>),
    case Port =:= default_port(Scheme) of
        true ->
            Host;
        false ->
            <<Host/binary, $:, (integer_to_binary(Port))/binary>>
    end.

header_lines(Headers) ->
    [[Name, <<": ">>, Value, <<"\r\n">>] || {Name, Value} <- Headers].

read_response(Sock, Method) ->
    {Head, Rest} = recv_head(Sock, <<>>),
    {Status, Headers} = parse_head(Head),
    case chunked(Headers) of
        true ->
            {error, chunked};
        false ->
            case content_length(Sock, Headers, Method, Status, Rest) of
                {ok, Length, Pending} ->
                    case read_body(Sock, Pending, Length) of
                        {ok, Body} ->
                            {ok, #{status => Status, headers => Headers, body => Body}};
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end
    end.

recv_head(Sock, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        {Pos, 4} ->
            <<Head:Pos/binary, "\r\n\r\n", Rest/binary>> = Acc,
            {Head, Rest};
        nomatch when byte_size(Acc) > 65536 ->
            error({head, too_large});
        nomatch ->
            case gen_tcp:recv(Sock, 0, ?TIMEOUT) of
                {ok, Data} ->
                    recv_head(Sock, <<Acc/binary, Data/binary>>);
                {error, Reason} ->
                    error({head, Reason})
            end
    end.

parse_head(Head) ->
    case binary:split(Head, <<"\r\n">>, [global]) of
        [StatusLine | Lines] ->
            {parse_status(StatusLine), parse_headers(Lines)};
        _ ->
            error({bad_head, Head})
    end.

parse_status(Line) ->
    case binary:split(Line, <<" ">>) of
        [<<"HTTP/", _/binary>>, Rest] ->
            StatusBin = case binary:split(Rest, <<" ">>) of
                [Status, _Reason] ->
                    Status;
                [Status] ->
                    Status
            end,
            binary_to_integer(StatusBin);
        _ ->
            error({bad_status, Line})
    end.

parse_headers(Lines) ->
    [parse_header(Line) || Line <- Lines, Line =/= <<>>].

parse_header(Line) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            {Name, string:trim(Value)};
        _ ->
            error({bad_header, Line})
    end.

chunked(Headers) ->
    lists:any(
        fun({Key, Value}) ->
            string:lowercase(Key) =:= <<"transfer-encoding">> andalso
                string:lowercase(string:trim(Value)) =:= <<"chunked">>
        end,
        Headers
    ).

%% Absent length on 308 or HEAD is an empty body. Do not wait for the
%% peer to close. A 204, and any other 2xx with no body bytes already
%% in hand, is an empty resource. A missing length with a non-empty
%% body is still an error. Do not read further. Do not add a chunk
%% decoder. A present length is read exactly, including zero.
content_length(Sock, Headers, Method, Status, Rest) ->
    case header_values(<<"content-length">>, Headers) of
        [Value] ->
            try binary_to_integer(string:trim(Value)) of
                Length when Length >= 0 ->
                    {ok, Length, Rest};
                Length ->
                    {error, {bad_content_length, Length}}
            catch
                _:_ ->
                    {error, {bad_content_length, Value}}
            end;
        [] when Status =:= 308; Method =:= <<"HEAD">> ->
            {ok, 0, Rest};
        [] ->
            case pending_body(Sock, Rest) of
                {ok, <<>>} when Status >= 200, Status < 300 ->
                    {ok, 0, <<>>};
                {ok, _} ->
                    {error, missing_content_length};
                {error, Reason} ->
                    {error, Reason}
            end;
        Values ->
            {error, {bad_content_length, Values}}
    end.

%% Bytes that arrived with the headers, or that are already buffered.
%% A timeout is an empty body. Do not wait for the peer to close.
pending_body(_Sock, Rest) when byte_size(Rest) > 0 ->
    {ok, Rest};
pending_body(Sock, <<>>) ->
    case gen_tcp:recv(Sock, 0, 0) of
        {ok, Data} ->
            {ok, Data};
        {error, timeout} ->
            {ok, <<>>};
        {error, closed} ->
            {ok, <<>>};
        {error, Reason} ->
            {error, {body, Reason}}
    end.

read_body(_Sock, Acc, Length) when byte_size(Acc) >= Length ->
    <<Body:Length/binary, _Extra/binary>> = Acc,
    {ok, Body};
read_body(Sock, Acc, Length) ->
    Need = Length - byte_size(Acc),
    case gen_tcp:recv(Sock, Need, ?TIMEOUT) of
        {ok, Data} ->
            read_body(Sock, <<Acc/binary, Data/binary>>, Length);
        {error, Reason} ->
            {error, {body, Reason}}
    end.

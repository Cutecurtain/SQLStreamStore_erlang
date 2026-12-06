%%%-------------------------------------------------------------------
%% @doc Test HTTP client. Not server code.
%%
%% Does not follow redirects. Returns the status and the `Location`
%% bytes the server sent. Does not absolutize a relative `Location`.
%%
%% Reads the body from `Content-Length`. A chunked body is an error.
%% `httpc` is not used: it may follow 308 or rewrite `Location`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_client).

-export([get/2, request/5, header/2, follow/5]).

-define(TIMEOUT, 5000).

-spec get(inet:port_number(), binary()) ->
    {ok, non_neg_integer(), [{binary(), binary()}], binary()}.
get(Port, Path) ->
    request(Port, <<"GET">>, Path, [], <<>>).

-spec request(inet:port_number(), binary(), binary(), [{binary(), binary()}], binary()) ->
    {ok, non_neg_integer(), [{binary(), binary()}], binary()}.
request(Port, Method, Path, Headers, Body)
    when is_integer(Port), is_binary(Method), is_binary(Path), is_binary(Body) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1},
        Port,
        [binary, {active, false}, {packet, raw}],
        ?TIMEOUT
    ),
    try
        ok = gen_tcp:send(Sock, format(Method, Path, Headers, Body)),
        read_response(Sock)
    after
        gen_tcp:close(Sock)
    end.

%% Test code. Follows 301, 302, 303, and 308. Does not follow 307.
%% Maximum 50 hops. Relative `Location` resolves against the previous
%% request URI. 301, 302, and 303 become GET and drop the body, except
%% HEAD stays HEAD on 302 and 303, and 301 keeps a non-POST method.
%% 308 keeps the method and the body. Request headers are copied, so
%% `If-None-Match` survives a 308. The last element is the final
%% request target, path and query, with a leading slash.
-spec follow(inet:port_number(), binary(), binary(), [{binary(), binary()}], binary()) ->
    {ok, non_neg_integer(), [{binary(), binary()}], binary(), binary()}.
follow(Port, Method, Path, Headers, Body) ->
    follow(Port, Method, Path, Headers, Body, 0).

follow(Port, Method, Path, Headers, Body, Count) ->
    Target = format_path(Path),
    {ok, Status, RespHeaders, RespBody} = request(Port, Method, Target, Headers, Body),
    case Count < 50 andalso redirect_location(Status, RespHeaders) of
        false ->
            {ok, Status, RespHeaders, RespBody, Target};
        undefined ->
            {ok, Status, RespHeaders, RespBody, Target};
        Location ->
            Next = resolve(Target, Location),
            {Method1, Body1} = next_request(Status, Method, Body),
            follow(Port, Method1, Next, Headers, Body1, Count + 1)
    end.

redirect_location(Status, Headers)
    when Status =:= 301; Status =:= 302; Status =:= 303; Status =:= 308 ->
    case header_optional(<<"location">>, Headers) of
        undefined ->
            undefined;
        Value ->
            case string:trim(Value) of
                <<>> ->
                    undefined;
                Location ->
                    Location
            end
    end;
redirect_location(_Status, _Headers) ->
    undefined.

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

%% RFC 3986 relative resolution against the previous request target.
%% A leading slash is an absolute path. Otherwise the last segment of
%% the base path is replaced, then `.` and `..` are removed.
resolve(BaseTarget, Location) ->
    case binary:match(Location, <<"://">>) of
        nomatch ->
            merge(BaseTarget, Location);
        _ ->
            absolute_target(Location)
    end.

merge(BaseTarget, Location) ->
    {BasePath, BaseQuery} = split_target(BaseTarget),
    {RefPath, RefQuery} = split_target(Location),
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
            BaseQuery;
        undefined ->
            undefined;
        RefQuery ->
            RefQuery
    end,
    case Query of
        undefined ->
            Path;
        _ ->
            <<Path/binary, $?, Query/binary>>
    end.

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

absolute_target(Location) ->
    WithoutScheme = scheme_rest(binary:split(Location, <<"://">>)),
    format_path(absolute_path(binary:split(WithoutScheme, <<"/">>))).

scheme_rest([_Scheme, Rest]) ->
    Rest;
scheme_rest([Rest]) ->
    Rest.

absolute_path([_Host, Rest]) ->
    <<$/, Rest/binary>>;
absolute_path([_Host]) ->
    <<"/">>.

split_target(Target) ->
    case binary:split(Target, <<"?">>) of
        [Path, Query] ->
            {Path, Query};
        [Path] ->
            {Path, undefined}
    end.

header_optional(Name, Headers) ->
    Name1 = string:lowercase(Name),
    case [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1] of
        [Value | _] ->
            Value;
        [] ->
            undefined
    end.

-spec header(binary(), [{binary(), binary()}]) -> binary().
header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    case [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1] of
        [Value | _] ->
            Value;
        [] ->
            error({missing_header, Name, Headers})
    end.

format(Method, Path, Headers, Body) ->
    [
        Method,
        <<" ">>,
        format_path(Path),
        <<" HTTP/1.1\r\n">>,
        header_lines(default_headers(Headers, Body)),
        <<"\r\n">>,
        Body
    ].

format_path(<<$/, _/binary>> = Path) ->
    Path;
format_path(Path) ->
    <<$/, Path/binary>>.

default_headers(Headers, Body) ->
    Base = [{<<"host">>, <<"127.0.0.1">>}, {<<"connection">>, <<"close">>}],
    Accept = case has_header(<<"accept">>, Headers) of
        true ->
            [];
        false ->
            [{<<"accept">>, <<"application/hal+json">>}]
    end,
    Length = case Body of
        <<>> ->
            [];
        _ ->
            [{<<"content-length">>, integer_to_binary(iolist_size(Body))}]
    end,
    Base ++ Accept ++ Headers ++ Length.

has_header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    lists:any(fun({Key, _}) -> string:lowercase(Key) =:= Name1 end, Headers).

header_lines(Headers) ->
    [[Name, <<": ">>, Value, <<"\r\n">>] || {Name, Value} <- Headers].

read_response(Sock) ->
    {Head, Rest} = recv_head(Sock, <<>>),
    {Status, Headers} = parse_head(Head),
    case chunked(Headers) of
        true ->
            error({chunked_body, Headers});
        false ->
            Length = content_length(Headers),
            {ok, Status, Headers, read_body(Sock, Rest, Length)}
    end.

recv_head(Sock, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        {Pos, 4} ->
            <<Head:Pos/binary, "\r\n\r\n", Rest/binary>> = Acc,
            {Head, Rest};
        nomatch ->
            case gen_tcp:recv(Sock, 0, ?TIMEOUT) of
                {ok, Data} ->
                    recv_head(Sock, <<Acc/binary, Data/binary>>);
                {error, Reason} ->
                    error({head, Reason, Acc})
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
    Name = <<"transfer-encoding">>,
    Name1 = string:lowercase(Name),
    lists:any(
        fun({Key, Value}) ->
            string:lowercase(Key) =:= Name1 andalso
                string:lowercase(string:trim(Value)) =:= <<"chunked">>
        end,
        Headers
    ).

content_length(Headers) ->
    Value = header(<<"content-length">>, Headers),
    case binary_to_integer(string:trim(Value)) of
        Length when Length >= 0 ->
            Length;
        Length ->
            error({bad_content_length, Length})
    end.

read_body(_Sock, Acc, Length) when byte_size(Acc) >= Length ->
    <<Body:Length/binary, _Extra/binary>> = Acc,
    Body;
read_body(Sock, Acc, Length) ->
    Need = Length - byte_size(Acc),
    case gen_tcp:recv(Sock, Need, ?TIMEOUT) of
        {ok, Data} ->
            read_body(Sock, <<Acc/binary, Data/binary>>, Length);
        {error, Reason} ->
            error({body, Reason, Acc, Length})
    end.

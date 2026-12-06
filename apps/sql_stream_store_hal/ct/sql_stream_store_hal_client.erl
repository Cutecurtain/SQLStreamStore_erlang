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

-export([get/2, request/5, header/2]).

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

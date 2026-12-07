%%%-------------------------------------------------------------------
%% @doc Prefix stripper. Test code. Not a client and not HAL.
%%
%% Listens on its own port. Removes a one- or two-segment prefix and
%% forwards the remainder to the HAL port. Forwards the path bytes.
%% Does not percent-decode them. A decoded `%252f` becomes `%2f` and
%% the slash id fails. Does not rewrite the body. Does not rewrite
%% `Location`.
%%
%% A request that arrives without the prefix is 404 from this process,
%% not a HAL 404. HAL is not mounted at `/` on this port.
%%
%% Every incoming request-target is recorded as raw bytes, plus the
%% method, before any decode. The count is how a later phase proves a
%% call did not connect.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_stripper).

-behaviour(gen_server).

-export([
    start_link/1,
    start_link/2,
    stop/1,
    port/1,
    prefix/1,
    log/1,
    count/1,
    random_prefix/0,
    prefix_segments/1,
    segment_count/1
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(TIMEOUT, 5000).

-spec start_link(inet:port_number()) -> {ok, pid()} | {error, term()}.
start_link(HalPort) when is_integer(HalPort) ->
    %% Random 1 or 2 segments. The quirk that needs two calls
    %% `start_link/2`. Do not make this always two.
    start_link(HalPort, random_prefix()).

%% `Prefix` is the raw path prefix, no trailing slash. The caller
%% that needs two segments builds it with `prefix_segments/1`.
-spec start_link(inet:port_number(), binary()) -> {ok, pid()} | {error, term()}.
start_link(HalPort, Prefix) when is_integer(HalPort), is_binary(Prefix) ->
    gen_server:start_link(?MODULE, {HalPort, Prefix}, []).

-spec stop(pid()) -> ok.
stop(Pid) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            try gen_server:stop(Pid) of
                ok ->
                    ok;
                {error, _} ->
                    ok
            catch
                _:_ ->
                    ok
            end;
        false ->
            ok
    end.

-spec port(pid()) -> inet:port_number().
port(Pid) ->
    gen_server:call(Pid, port).

-spec prefix(pid()) -> binary().
prefix(Pid) ->
    gen_server:call(Pid, prefix).

-spec log(pid()) -> [{binary(), binary()}].
log(Pid) ->
    gen_server:call(Pid, log).

-spec count(pid()) -> non_neg_integer().
count(Pid) ->
    gen_server:call(Pid, count).

%% `rand:uniform(2)` is 1 or 2, the same range as `Random.Next(1, 3)`.
%% Not always one segment. Not `/`.
-spec random_prefix() -> binary().
random_prefix() ->
    _ = application:ensure_all_started(crypto),
    N = rand:uniform(2),
    Segments = [new_guid() || _ <- lists:seq(1, N)],
    iolist_to_binary([<<"/">>, lists:join(<<"/">>, Segments)]).

%% Fixed segment count. Not the default. The slash-id quirk forces 2.
%% Other suites keep `random_prefix/0`.
-spec prefix_segments(pos_integer()) -> binary().
prefix_segments(N) when is_integer(N), N >= 1 ->
    _ = application:ensure_all_started(crypto),
    Segments = [new_guid() || _ <- lists:seq(1, N)],
    iolist_to_binary([<<"/">>, lists:join(<<"/">>, Segments)]).

-spec segment_count(binary()) -> non_neg_integer().
segment_count(Prefix) when is_binary(Prefix) ->
    length([Segment || Segment <- binary:split(Prefix, <<"/">>, [global]), Segment =/= <<>>]).

new_guid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

init({HalPort, Prefix}) ->
    {ok, Listen} = gen_tcp:listen(0, [
        binary,
        {active, false},
        {packet, raw},
        {reuseaddr, true},
        {ip, {127, 0, 0, 1}},
        {backlog, 64}
    ]),
    {ok, Port} = inet:port(Listen),
    Owner = self(),
    Ctx = #{owner => Owner, hal_port => HalPort, prefix => Prefix},
    _Acceptor = spawn(fun() -> accept_loop(Listen, Ctx) end),
    {ok, #{
        listen => Listen,
        port => Port,
        prefix => Prefix,
        hal_port => HalPort,
        log => []
    }}.

handle_call({log, Method, Target}, _From, #{log := Log} = State) ->
    {reply, ok, State#{log => Log ++ [{Method, Target}]}};
handle_call(log, _From, #{log := Log} = State) ->
    {reply, Log, State};
handle_call(count, _From, #{log := Log} = State) ->
    {reply, length(Log), State};
handle_call(port, _From, #{port := Port} = State) ->
    {reply, Port, State};
handle_call(prefix, _From, #{prefix := Prefix} = State) ->
    {reply, Prefix, State};
handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{listen := Listen}) ->
    _ = gen_tcp:close(Listen),
    ok;
terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

accept_loop(Listen, Ctx) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            spawn(fun() -> handle_conn(Sock, Ctx) end),
            accept_loop(Listen, Ctx);
        {error, closed} ->
            ok;
        %% A client that resets before accept is `econnaborted`. Dying
        %% here stops the listener for the rest of the test. The
        %% notifier and the worker both connect. One reset must not
        %% strand the other.
        {error, _} ->
            accept_loop(Listen, Ctx)
    end.

handle_conn(Sock, Ctx) ->
    try
        handle_one(Sock, Ctx)
    catch
        Class:Reason:Stack ->
            logger:error("stripper ~p:~p ~p", [Class, Reason, Stack]),
            _ = gen_tcp:close(Sock)
    end.

handle_one(Sock, #{owner := Owner, hal_port := HalPort, prefix := Prefix}) ->
    ok = inet:setopts(Sock, [{active, false}, {nodelay, true}]),
    {ok, Method, Target, Headers, Body} = read_request(Sock),
    %% Before any decode. The raw request-target is the proof.
    ok = gen_server:call(Owner, {log, Method, Target}),
    case prefixed(path_of(Target), Prefix) of
        true ->
            forward(Sock, HalPort, Method, strip(Target, Prefix), Headers, Body);
        false ->
            _ = gen_tcp:send(Sock, not_found()),
            gen_tcp:close(Sock)
    end.

prefixed(Path, Prefix) ->
    Size = byte_size(Prefix),
    case Path of
        <<Prefix:Size/binary>> ->
            true;
        <<Prefix:Size/binary, $/, _/binary>> ->
            true;
        _ ->
            false
    end.

%% `/{guid}/streams/stream%252fid` becomes `/streams/stream%252fid`.
%% Query bytes stay as written. Do not call `uri_string:unquote`.
strip(Target, Prefix) ->
    {Path, Query} = split_query(Target),
    Size = byte_size(Prefix),
    Rest = case Path of
        <<Prefix:Size/binary>> ->
            <<"/">>;
        <<Prefix:Size/binary, Rest0/binary>> ->
            Rest0
    end,
    case Query of
        undefined ->
            Rest;
        Q ->
            <<Rest/binary, $?, Q/binary>>
    end.

path_of(Target) ->
    {Path, _Query} = split_query(Target),
    Path.

split_query(Target) ->
    case binary:split(Target, <<"?">>) of
        [Path, Query] ->
            {Path, Query};
        [Path] ->
            {Path, undefined}
    end.

forward(Client, HalPort, Method, Target, Headers, Body) ->
    case gen_tcp:connect({127, 0, 0, 1}, HalPort, [
        binary,
        {active, false},
        {packet, raw},
        {nodelay, true}
    ], ?TIMEOUT) of
        {ok, Hal} ->
            try
                ok = gen_tcp:send(Hal, format_request(Method, Target, Headers, Body)),
                {ok, Status, RespHeaders, RespBody} = read_response(Hal),
                ok = gen_tcp:send(Client, format_response(Status, RespHeaders, RespBody))
            after
                gen_tcp:close(Hal),
                gen_tcp:close(Client)
            end;
        {error, Reason} ->
            _ = gen_tcp:send(Client, error_response(Reason)),
            gen_tcp:close(Client)
    end.

format_request(Method, Target, Headers, Body) ->
    [
        Method,
        <<" ">>,
        Target,
        <<" HTTP/1.1\r\n">>,
        header_lines(forward_headers(Headers, Body)),
        <<"\r\n">>,
        Body
    ].

%% Forward the headers HAL needs. Set `Host` to the HAL host. Do not
%% forward the stripper's host. Do not rewrite the body.
forward_headers(Headers, Body) ->
    Keep = [<<"accept">>, <<"content-type">>, <<"sss-expectedversion">>],
    Selected = [
        {Name, Value}
     || {Name, Value} <- Headers,
        lists:member(string:lowercase(Name), Keep)
    ],
    Length = case Body of
        <<>> ->
            [];
        _ ->
            [{<<"Content-Length">>, integer_to_binary(byte_size(Body))}]
    end,
    [{<<"Host">>, <<"127.0.0.1">>}, {<<"Connection">>, <<"close">>} | Selected] ++ Length.

format_response(Status, Headers, Body) ->
    [
        <<"HTTP/1.1 ">>,
        integer_to_binary(Status),
        <<"\r\n">>,
        header_lines(Headers),
        <<"\r\n">>,
        Body
    ].

header_lines(Headers) ->
    [[Name, <<": ">>, Value, <<"\r\n">>] || {Name, Value} <- Headers].

not_found() ->
    [
        <<"HTTP/1.1 404 Not Found\r\n">>,
        <<"Content-Length: 0\r\n">>,
        <<"Connection: close\r\n">>,
        <<"\r\n">>
    ].

error_response(Reason) ->
    Body = iolist_to_binary(io_lib:format("~p", [Reason])),
    [
        <<"HTTP/1.1 502 Bad Gateway\r\n">>,
        <<"Content-Length: ">>,
        integer_to_binary(byte_size(Body)),
        <<"\r\n">>,
        <<"Connection: close\r\n">>,
        <<"\r\n">>,
        Body
    ].

read_request(Sock) ->
    {Head, Rest} = recv_head(Sock, <<>>),
    case binary:split(Head, <<"\r\n">>, [global]) of
        [RequestLine | Lines] ->
            {Method, Target} = parse_request_line(RequestLine),
            Headers = parse_headers(Lines),
            Length = request_length(Headers),
            {ok, Body} = read_body(Sock, Rest, Length),
            {ok, Method, Target, Headers, Body};
        _ ->
            error(bad_request)
    end.

parse_request_line(Line) ->
    case binary:split(Line, <<" ">>, [global]) of
        [Method, Target, _Version] ->
            {Method, Target};
        _ ->
            error({bad_request_line, Line})
    end.

request_length(Headers) ->
    case header_values(<<"content-length">>, Headers) of
        [Value] ->
            Length = binary_to_integer(string:trim(Value)),
            true = Length >= 0,
            Length;
        [] ->
            0
    end.

read_response(Sock) ->
    {Head, Rest} = recv_head(Sock, <<>>),
    {Status, Headers} = parse_head(Head),
    Length = response_length(Headers),
    {ok, Body} = read_body(Sock, Rest, Length),
    {ok, Status, Headers, Body}.

response_length(Headers) ->
    case header_values(<<"content-length">>, Headers) of
        [Value] ->
            Length = binary_to_integer(string:trim(Value)),
            true = Length >= 0,
            Length;
        [] ->
            %% HAL sets the length. A missing length must not hang.
            0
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

header_values(Name, Headers) ->
    Name1 = string:lowercase(Name),
    [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1].

read_body(_Sock, Acc, Length) when byte_size(Acc) >= Length ->
    <<Body:Length/binary, _Extra/binary>> = Acc,
    {ok, Body};
read_body(Sock, Acc, Length) ->
    Need = Length - byte_size(Acc),
    case gen_tcp:recv(Sock, Need, ?TIMEOUT) of
        {ok, Data} ->
            read_body(Sock, <<Acc/binary, Data/binary>>, Length);
        {error, Reason} ->
            error({body, Reason, Acc, Length})
    end.

%%%-------------------------------------------------------------------
%% @doc Clear-text entry in front of `cowboy_http`.
%%
%% Cowboy 2.12 answers `TRACE` with 501 in the protocol parser, before
%% the handler. `HttpMethod.Trace` is in the netcoreapp2.1 set, and
%% the theory expects 405. This process reads the request, rewrites
%% those five bytes to `TRACX`, and hands the buffer to `cowboy_http`.
%% The handler maps `TRACX` back to `TRACE`. The client still sent
%% `TRACE`. Other methods are unchanged.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_clear).

-behaviour(ranch_protocol).

-export([start_link/3, start_link/4, connection_process/4]).

-define(RECV_TIMEOUT, 5000).

%% Ranch 2.
start_link(Ref, Transport, Opts) ->
    Pid = proc_lib:spawn_link(?MODULE, connection_process, [self(), Ref, Transport, Opts]),
    {ok, Pid}.

%% Ranch 1.
start_link(Ref, _Socket, Transport, Opts) ->
    start_link(Ref, Transport, Opts).

connection_process(Parent, Ref, Transport, Opts) ->
    {ok, Socket} = ranch:handshake(Ref),
    ok = Transport:setopts(Socket, [{active, false}]),
    Data = read_request(Transport, Socket),
    %% Inject what we already consumed. `cowboy_http` matches `{tcp, Socket, Data}`.
    self() ! {element(1, Transport:messages()), Socket, rewrite_trace(Data)},
    _ = case maps:get(connection_type, Opts, supervisor) of
        worker ->
            ok;
        supervisor ->
            process_flag(trap_exit, true)
    end,
    cowboy_http:init(Parent, Ref, Socket, Transport, undefined, Opts).

%% Exact, same length. Lowercase `trace` is not Cowboy's 501 branch.
rewrite_trace(<<"TRACE ", Rest/binary>>) ->
    <<"TRACX ", Rest/binary>>;
rewrite_trace(Data) ->
    Data.

read_request(Transport, Socket) ->
    Head = read_until_headers(Transport, Socket, <<>>),
    read_body(Transport, Socket, Head).

read_until_headers(Transport, Socket, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case Transport:recv(Socket, 0, ?RECV_TIMEOUT) of
                {ok, More} ->
                    read_until_headers(Transport, Socket, <<Acc/binary, More/binary>>);
                {error, Reason} when Acc =:= <<>> ->
                    exit({shutdown, Reason});
                {error, _} ->
                    Acc
            end;
        _ ->
            Acc
    end.

read_body(Transport, Socket, Data) ->
    case binary:split(Data, <<"\r\n\r\n">>) of
        [Head, Body] ->
            case content_length(Head) of
                undefined ->
                    Data;
                Need ->
                    read_rest(Transport, Socket, Data, byte_size(Body), Need)
            end;
        _ ->
            Data
    end.

read_rest(_Transport, _Socket, Data, Have, Need) when Have >= Need ->
    Data;
read_rest(Transport, Socket, Data, Have, Need) ->
    case Transport:recv(Socket, Need - Have, ?RECV_TIMEOUT) of
        {ok, More} ->
            read_rest(Transport, Socket, <<Data/binary, More/binary>>, Have + byte_size(More), Need);
        {error, _} ->
            Data
    end.

content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    content_length_lines(Lines).

content_length_lines([]) ->
    undefined;
content_length_lines([Line | Rest]) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            case string:lowercase(string:trim(Name)) of
                <<"content-length">> ->
                    try binary_to_integer(string:trim(Value)) of
                        N when N >= 0 ->
                            N;
                        _ ->
                            undefined
                    catch
                        _:_ ->
                            undefined
                    end;
                _ ->
                    content_length_lines(Rest)
            end;
        _ ->
            content_length_lines(Rest)
    end.

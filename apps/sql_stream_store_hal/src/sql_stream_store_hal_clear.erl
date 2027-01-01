%%%-------------------------------------------------------------------
%% @doc Clear-text entry in front of `cowboy_http`.
%%
%% Cowboy 2.12 answers `TRACE` with 501 in the protocol parser, before
%% the handler. `HttpMethod.Trace` is in the netcoreapp2.1 set, and
%% the theory expects 405. This process reads the request, rewrites
%% those five bytes to `TRACX`, and hands the buffer to `cowboy_http`.
%% The handler maps `TRACX` back to `TRACE`. The client still sent
%% `TRACE`. Other methods are unchanged.
%%
%% Ranch 1.8 and Ranch 2 protocol. `Transport:messages/0` is a
%% three-tuple on Ranch 1.8 and a four-tuple on Ranch 2. While the
%% request is still on the socket this process answers
%% `{system, From, Request}`. The handoff into `cowboy_http:init/6`
%% is a tail call, so this module is not on the stack after that.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_clear).

-behaviour(ranch_protocol).

-export([start_link/3, start_link/4, connection_process/4]).
-export([system_continue/3, system_terminate/4]).

-define(RECV_TIMEOUT, 5000).

%% Ranch 2.
start_link(Ref, Transport, Opts) ->
    Pid = proc_lib:spawn_link(?MODULE, connection_process, [self(), Ref, Transport, Opts]),
    {ok, Pid}.

%% Ranch 1.8.
start_link(Ref, _Socket, Transport, Opts) ->
    start_link(Ref, Transport, Opts).

connection_process(Parent, Ref, Transport, Opts) ->
    case ranch:handshake(Ref) of
        {ok, Socket} ->
            ok = Transport:setopts(Socket, [{active, false}]),
            {OK, Closed, Error, Passive} = transport_messages(Transport),
            loop(#{
                parent => Parent,
                ref => Ref,
                socket => Socket,
                transport => Transport,
                opts => Opts,
                acc => <<>>,
                phase => headers,
                ok_tag => OK,
                closed_tag => Closed,
                error_tag => Error,
                passive_tag => Passive,
                need => 0,
                have => 0
            });
        {error, Reason} ->
            exit(Reason)
    end.

%% Every branch is a tail call. A system message replaces this frame
%% with `sys`, so the module is not on the stack while suspended.
loop(State0) ->
    case step(State0) of
        {wait, State} ->
            arm(State);
        {handoff, State} ->
            handoff(State);
        {exit, Reason} ->
            exit(Reason)
    end.

arm(#{transport := Transport, socket := Socket} = State) ->
    ok = Transport:setopts(Socket, [{active, once}]),
    wait(State, erlang:monotonic_time(millisecond) + ?RECV_TIMEOUT).

wait(State, Deadline) ->
    #{
        parent := Parent,
        socket := Socket,
        ok_tag := OK,
        closed_tag := Closed,
        error_tag := Error,
        passive_tag := Passive
    } = State,
    receive
        {system, From, Request} ->
            sys:handle_system_msg(Request, From, Parent, ?MODULE, [], {State, Deadline});
        {OK, Socket, Data} ->
            loop(append_data(State, Data));
        {Closed, Socket} ->
            closed(State);
        {Error, Socket, Reason} ->
            sock_error(State, Reason);
        {Passive, Socket} ->
            %% Ranch 2 reports that `{active, once}` has fired. Re-arm.
            arm(State)
    after remaining(Deadline) ->
        timed_out(State)
    end.

system_continue(_Parent, _Debug, {State, Deadline}) ->
    wait(State, Deadline).

system_terminate(Reason, _Parent, _Debug, _Misc) ->
    exit(Reason).

step(#{phase := headers, acc := Acc} = State) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            {wait, State};
        _ ->
            step(State#{phase => body})
    end;
step(#{phase := body, acc := Data} = State) ->
    case binary:split(Data, <<"\r\n\r\n">>) of
        [Head, Body] ->
            case content_length(Head) of
                undefined ->
                    {handoff, State};
                Need ->
                    step(State#{phase => rest, need => Need, have => byte_size(Body)})
            end;
        _ ->
            {handoff, State}
    end;
step(#{phase := rest, have := Have, need := Need} = State) when Have >= Need ->
    {handoff, State};
step(#{phase := rest} = State) ->
    {wait, State}.

append_data(#{phase := rest, acc := Acc, have := Have} = State, Data) ->
    State#{acc => <<Acc/binary, Data/binary>>, have => Have + byte_size(Data)};
append_data(#{acc := Acc} = State, Data) ->
    State#{acc => <<Acc/binary, Data/binary>>}.

closed(#{phase := headers, acc := <<>>}) ->
    exit({shutdown, closed});
closed(State) ->
    handoff(State).

sock_error(#{phase := headers, acc := <<>>}, Reason) ->
    exit({shutdown, Reason});
sock_error(State, _Reason) ->
    handoff(State).

timed_out(#{phase := headers, acc := <<>>}) ->
    exit({shutdown, timeout});
timed_out(State) ->
    handoff(State).

%% Tail call. This module is not on the stack once `cowboy_http` runs.
handoff(#{
    parent := Parent,
    ref := Ref,
    socket := Socket,
    transport := Transport,
    opts := Opts,
    acc := Data
}) ->
    _ = Transport:setopts(Socket, [{active, false}]),
    {OK, _Closed, _Error, _Passive} = transport_messages(Transport),
    self() ! {OK, Socket, rewrite_trace(Data)},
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

remaining(Deadline) ->
    case Deadline - erlang:monotonic_time(millisecond) of
        Left when Left > 0 ->
            Left;
        _ ->
            0
    end.

%% Ranch 1.8 returns `{OK, Closed, Error}`. Ranch 2 adds `Passive`.
transport_messages(Transport) ->
    case Transport:messages() of
        {OK, Closed, Error} ->
            {OK, Closed, Error, undefined};
        {OK, Closed, Error, Passive} ->
            {OK, Closed, Error, Passive}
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

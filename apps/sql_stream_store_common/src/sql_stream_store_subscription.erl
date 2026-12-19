%%%-------------------------------------------------------------------
%% @doc Stream and all-stream subscriptions.
%%
%% Matches `StreamSubscription` and `AllStreamSubscription`. A worker
%% process pulls pages by calling the store, then pushes them to the
%% subscriber. It waits for the polling notifier once a page is at the
%% end and empty. The worker is a separate process so it never calls
%% the store from inside the store's `handle_call`.
%%
%% Stream `dispose/1` notifies `disposed` on the caller, the way
%% `StreamSubscription.Dispose` does. All-stream `dispose/1` only
%% cancels; the worker notifies when it next observes the flag, the
%% way `AllStreamSubscription.Dispose` does.
%%
%% The worker is a supervised `gen_server`. `dispose/1` sends `stop`.
%% The pool is `temporary`, so the exit removes the child and does not
%% restart it. Do not `terminate_child` from the store: the worker may
%% be blocked in a store call queued behind that `handle_call`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_subscription).

-behaviour(gen_server).

-include("sql_stream_store.hrl").

-export([
    start/2,
    start_link/1,
    dispose/1,
    await_started/2,
    last_version/1,
    last_position/1,
    set_max_count_per_read/2
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, handle_continue/2, terminate/2]).

-define(DEFAULT_PAGE_SIZE, 10).

-spec start(stream | all, map()) -> {ok, #stream_subscription{} | #all_stream_subscription{}}.
start(Kind, Opts) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_common),
    Tab = maps:get(tab, Opts),
    {ok, Pid} = supervisor:start_child(sql_stream_store_subscription_sup, [Tab]),
    Name = name(),
    Sub = set_pid(subscription(Kind, Name, Opts), Pid),
    ets:insert(Tab, [
        {sub, Sub},
        {worker, Pid},
        {kind, Kind},
        {dropped, maps:get(dropped, Opts, undefined)},
        {disposed, false},
        {started, false},
        {last_version, undefined},
        {last_position, maps:get(continue_after, Opts, undefined)},
        {page_size, ?DEFAULT_PAGE_SIZE}
    ]),
    gen_server:cast(Pid, {start, Opts#{tab => Tab, sub => Sub, kind => Kind, name => Name}}),
    {ok, Sub}.

-spec start_link(ets:tid()) -> {ok, pid()} | {error, term()}.
start_link(Tab) ->
    gen_server:start_link(?MODULE, Tab, []).

subscription(stream, Name, Opts) ->
    #stream_subscription{
        name = Name,
        stream_id = maps:get(stream_id, Opts),
        max_count_per_read = ?DEFAULT_PAGE_SIZE,
        tab = maps:get(tab, Opts)
    };
subscription(all, Name, Opts) ->
    #all_stream_subscription{
        name = Name,
        last_position = maps:get(continue_after, Opts, undefined),
        max_count_per_read = ?DEFAULT_PAGE_SIZE,
        tab = maps:get(tab, Opts)
    }.

set_pid(#stream_subscription{} = Sub, Pid) ->
    Sub#stream_subscription{pid = Pid};
set_pid(#all_stream_subscription{} = Sub, Pid) ->
    Sub#all_stream_subscription{pid = Pid}.

-spec dispose(#stream_subscription{} | #all_stream_subscription{}) -> ok.
dispose(#stream_subscription{pid = Pid, tab = Tab}) ->
    request_dispose(Pid, Tab, stream);
dispose(#all_stream_subscription{pid = Pid, tab = Tab}) ->
    request_dispose(Pid, Tab, all).

%% Called by the store on dispose as well as by `dispose/1`.
-spec request_dispose(pid(), ets:tid(), stream | all) -> ok.
request_dispose(Pid, Tab, Kind) ->
    try
        ets:insert(Tab, {disposed, true}),
        case Kind of
            stream ->
                notify_once(Tab, disposed, undefined);
            all ->
                ok
        end,
        Pid ! stop,
        ok
    catch
        error:badarg ->
            ok
    end.

-spec await_started(#stream_subscription{} | #all_stream_subscription{}, non_neg_integer()) ->
    ok | {error, term()}.
await_started(Sub, Timeout) ->
    Pid = pid(Sub),
    Ref = monitor(process, Pid),
    Result = case flag(tab(Sub), started, false) of
        true ->
            ok;
        false ->
            await_loop(Sub, Ref, erlang:monotonic_time(millisecond) + Timeout)
    end,
    demonitor(Ref, [flush]),
    Result.

await_loop(Sub, Ref, Deadline) ->
    receive
        {'DOWN', Ref, process, _, Reason} ->
            {error, Reason}
    after 10 ->
        case flag(tab(Sub), started, false) of
            true ->
                ok;
            false ->
                case erlang:monotonic_time(millisecond) >= Deadline of
                    true ->
                        {error, timeout};
                    false ->
                        await_loop(Sub, Ref, Deadline)
                end
        end
    end.

-spec last_version(#stream_subscription{}) -> integer() | undefined.
last_version(#stream_subscription{tab = Tab}) ->
    flag(Tab, last_version, undefined).

-spec last_position(#all_stream_subscription{}) -> integer() | undefined.
last_position(#all_stream_subscription{tab = Tab}) ->
    flag(Tab, last_position, undefined).

-spec set_max_count_per_read(#stream_subscription{} | #all_stream_subscription{}, integer()) -> ok.
set_max_count_per_read(Sub, MaxCount) when is_integer(MaxCount) ->
    Page = case MaxCount =< 0 of
        true ->
            1;
        false ->
            MaxCount
    end,
    try ets:insert(tab(Sub), {page_size, Page}) catch error:badarg -> false end,
    ok.

init(Tab) ->
    {ok, #{phase => waiting, tab => Tab}}.

handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast({start, Args}, #{phase := waiting}) ->
    {noreply, Args#{phase => running}, {continue, boot}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(stop, #{phase := waiting, tab := Tab} = State) ->
    notify_once(Tab, disposed, undefined),
    {stop, normal, State};
handle_info(stop, #{tab := Tab} = State) ->
    notify_once(Tab, disposed, undefined),
    {stop, normal, State};
handle_info(store_appended, #{phase := waiting} = State) ->
    {noreply, State};
handle_info(store_appended, #{phase := paused} = Args) ->
    flush_appended(),
    step(Args);
handle_info(store_appended, Args) ->
    flush_appended(),
    step(Args);
handle_info(_Info, #{phase := paused} = State) ->
    {noreply, State};
handle_info(_Info, State) ->
    {noreply, State}.

handle_continue(boot, Args) ->
    boot(Args);
handle_continue(pull, Args) ->
    step(Args).

terminate(_Reason, _State) ->
    ok.

boot(Args) ->
    Tab = maps:get(tab, Args),
    Notifier = maps:get(notifier, Args),
    Notifier ! {subscribe, self()},
    logger:info(
        "Subscription created ~s continuing after ~p",
        [maps:get(name, Args), maps:get(continue_after, Args)]
    ),
    case init_position(Args) of
        stop ->
            {stop, normal, Args};
        Args1 ->
            ets:insert(Tab, {started, true}),
            step(Args1#{last_caught_up => undefined, phase => running})
    end.

step(Args) ->
    case dropped(Args) of
        true ->
            {stop, normal, Args};
        false ->
            case pull_and_push(Args) of
                stop ->
                    {stop, normal, Args};
                {pause, Args1} ->
                    case flag(maps:get(tab, Args1), disposed, false) of
                        true ->
                            notify_once(maps:get(tab, Args1), disposed, undefined),
                            {stop, normal, Args1};
                        false ->
                            {noreply, Args1#{phase => paused}}
                    end;
                {continue, Args1} ->
                    {noreply, Args1#{phase => running}, {continue, pull}}
            end
    end.

init_position(#{kind := stream, continue_after := undefined} = Args) ->
    Args#{next => 0};
init_position(#{kind := stream, continue_after := ?STREAM_VERSION_END} = Args) ->
    init_stream_end(Args);
init_position(#{kind := stream, continue_after := Version} = Args) when is_integer(Version) ->
    Args#{next => Version + 1};
init_position(#{kind := all, continue_after := ?POSITION_END} = Args) ->
    init_all_end(Args);
init_position(#{kind := all, continue_after := undefined} = Args) ->
    Args#{next => ?POSITION_START};
init_position(#{kind := all, continue_after := Position} = Args) when is_integer(Position) ->
    %% `(continueAfterPosition + 1) ?? Position.Start`.
    Args#{next => Position + 1}.

init_stream_end(#{store := Store, stream_id := StreamId, tab := Tab} = Args) ->
    case sql_stream_store:read_stream_backwards(
        Store,
        StreamId,
        ?STREAM_VERSION_END,
        1,
        true
    ) of
        {ok, #read_stream_page{last_stream_version = Last}} ->
            Next = Last + 1,
            ets:insert(Tab, {last_version, Next}),
            Args#{next => Next};
        {error, disposed} ->
            notify_once(Tab, disposed, undefined),
            stop;
        {error, Reason} ->
            notify_once(Tab, stream_store_error, Reason),
            stop
    end.

%% Empty is head -1, so next is 0. A head of 0 is the message at
%% position 0. Next is head + 1. Do not special-case 0: that replays it.
init_all_end(#{store := Store} = Args) ->
    case sql_stream_store:read_head_position(Store) of
        {ok, Head} ->
            Args#{next => Head + 1};
        {error, disposed} ->
            notify_once(maps:get(tab, Args), disposed, undefined),
            stop;
        {error, Reason} ->
            notify_once(maps:get(tab, Args), stream_store_error, Reason),
            stop
    end.

pull_and_push(Args) ->
    case pull(Args) of
        stop ->
            stop;
        {ok, Page, Args1} ->
            case push(page_messages(Page), Args1) of
                stop ->
                    stop;
                {continue, Args2} ->
                    %% An expired forwards page has no message to advance
                    %% from, so `advance/2` does not move `next`. The store
                    %% already moved next past that page. Use it, or the
                    %% next pull reads the same position with `is_end`
                    %% false and no messages.
                    Args3 = advance_empty_page(Page, Args2),
                    Args4 = notify_caught_up(Page, Args3),
                    case page_end(Page) andalso page_messages(Page) =:= [] of
                        true ->
                            {pause, Args4};
                        false ->
                            {continue, Args4}
                    end
            end
    end.

pull(#{kind := stream, store := Store, stream_id := StreamId, next := Next, prefetch := Prefetch, tab := Tab} = Args) ->
    case sql_stream_store:read_stream_forwards(Store, StreamId, Next, page_size(Tab), Prefetch) of
        {ok, Page} ->
            {ok, Page, Args};
        {error, disposed} ->
            notify_once(Tab, disposed, undefined),
            stop;
        {error, Reason} ->
            logger:error("Error reading stream ~p: ~p", [StreamId, Reason]),
            notify_once(Tab, stream_store_error, Reason),
            stop
    end;
pull(#{kind := all, store := Store, next := Next, prefetch := Prefetch, tab := Tab} = Args) ->
    case sql_stream_store:read_all_forwards(Store, Next, page_size(Tab), Prefetch) of
        {ok, Page} ->
            {ok, Page, Args};
        {error, disposed} ->
            notify_once(Tab, disposed, undefined),
            stop;
        {error, Reason} ->
            logger:error("Error reading all stream: ~p", [Reason]),
            notify_once(Tab, stream_store_error, Reason),
            stop
    end.

push([], Args) ->
    {continue, Args};
push([Message | Rest], Args) ->
    case dropped(Args) of
        true ->
            stop;
        false ->
            Args1 = advance(Message, Args),
            case deliver(Message, Args1) of
                stop ->
                    stop;
                continue ->
                    push(Rest, Args1)
            end
    end.

%% Only an empty non-end page. A delivered message already moved `next`.
%% Do not move backwards, and do not invent a cursor the store did not.
advance_empty_page(
    #read_all_page{messages = [], is_end = false, next_position = Next},
    #{kind := all, next := Current} = Args
) when is_integer(Next), Next > Current ->
    Args#{next => Next};
advance_empty_page(
    #read_stream_page{messages = [], is_end = false, next_stream_version = Next},
    #{kind := stream, next := Current} = Args
) when is_integer(Next), Next > Current ->
    Args#{next => Next};
advance_empty_page(_Page, Args) ->
    Args.

deliver(Message, #{sub := Sub, message_received := Fun, tab := Tab}) ->
    try Fun(Sub, Message) of
        _ ->
            case flag(Tab, disposed, false) of
                true ->
                    notify_once(Tab, disposed, undefined),
                    stop;
                false ->
                    continue
            end
    catch
        Class:Reason:Stack ->
            logger:error(
                "Exception with subscriber receiving message ~p: ~p:~p ~p",
                [Sub, Class, Reason, Stack]
            ),
            notify_once(Tab, subscriber_error, {Class, Reason, Stack}),
            stop
    end.

advance(
    #stream_message{stream_version = Version},
    #{kind := stream, tab := Tab} = Args
) ->
    ets:insert(Tab, {last_version, Version}),
    Args#{next => Version + 1};
advance(
    #stream_message{position = Position},
    #{kind := all, tab := Tab} = Args
) ->
    ets:insert(Tab, {last_position, Position}),
    Args#{next => Position + 1}.

%% Stream notifies on the first page and whenever `is_end` changes.
%% All-stream also notifies on the first end page, and otherwise only
%% when `is_end` changes and the page contained messages.
notify_caught_up(Page, #{kind := Kind, last_caught_up := Last, has_caught_up := Fun} = Args) ->
    IsEnd = page_end(Page),
    Count = length(page_messages(Page)),
    case should_notify(Kind, Last, IsEnd, Count) of
        true ->
            call_caught_up(Fun, IsEnd),
            Args#{last_caught_up => IsEnd};
        false ->
            Args
    end.

should_notify(stream, undefined, _IsEnd, _Count) ->
    true;
should_notify(stream, Last, IsEnd, _Count) ->
    Last =/= IsEnd;
should_notify(all, undefined, true, _Count) ->
    true;
should_notify(all, undefined, false, Count) ->
    Count > 0;
should_notify(all, Last, IsEnd, Count) ->
    Last =/= IsEnd andalso Count > 0.

call_caught_up(undefined, _IsEnd) ->
    ok;
call_caught_up(Fun, IsEnd) ->
    try Fun(IsEnd)
    catch
        Class:Reason:Stack ->
            logger:error("hasCaughtUp failed: ~p:~p ~p", [Class, Reason, Stack])
    end.

flush_appended() ->
    receive
        store_appended ->
            flush_appended()
    after 0 ->
        ok
    end.

dropped(#{tab := Tab}) ->
    case flag(Tab, disposed, true) of
        true ->
            notify_once(Tab, disposed, undefined),
            true;
        false ->
            false
    end.

notify_once(Tab, Reason, Exception) ->
    try ets:insert_new(Tab, {notify_once, true}) of
        true ->
            invoke_dropped(Tab, Reason, Exception);
        false ->
            ok
    catch
        error:badarg ->
            ok
    end.

invoke_dropped(Tab, Reason, Exception) ->
    Sub = flag(Tab, sub, undefined),
    Fun = flag(Tab, dropped, undefined),
    logger:info("Subscription dropped ~p. Reason: ~p", [Sub, Reason]),
    case Fun of
        undefined ->
            ok;
        _ ->
            try Fun(Sub, Reason, Exception)
            catch
                Class:Error:Stack ->
                    logger:error(
                        "Error notifying subscriber that subscription has been dropped: ~p:~p ~p",
                        [Class, Error, Stack]
                    )
            end
    end.

page_messages(#read_stream_page{messages = Messages}) ->
    Messages;
page_messages(#read_all_page{messages = Messages}) ->
    Messages.

page_end(#read_stream_page{is_end = IsEnd}) ->
    IsEnd;
page_end(#read_all_page{is_end = IsEnd}) ->
    IsEnd.

page_size(Tab) ->
    case flag(Tab, page_size, ?DEFAULT_PAGE_SIZE) of
        Size when is_integer(Size), Size > 0 ->
            Size;
        _ ->
            1
    end.

flag(Tab, Key, Default) ->
    try ets:lookup(Tab, Key) of
        [{Key, Value}] ->
            Value;
        [] ->
            Default
    catch
        error:badarg ->
            Default
    end.

pid(#stream_subscription{pid = Pid}) ->
    Pid;
pid(#all_stream_subscription{pid = Pid}) ->
    Pid.

tab(#stream_subscription{tab = Tab}) ->
    Tab;
tab(#all_stream_subscription{tab = Tab}) ->
    Tab.

name() ->
    integer_to_binary(erlang:unique_integer([positive, monotonic])).

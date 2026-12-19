%%%-------------------------------------------------------------------
%% @doc HTTP stream store.
%%
%% The gen_server owns the disposed flag. `checkout` is a short call.
%% The caller opens the socket after that call returns. HTTP inside
%% `gen_server:call` would deadlock a subscription callback that calls
%% the store again.
%%
%% `dispose/1` drops subscriptions and stops the notifier. It does not
%% stop the listener and it does not dispose the remote store. A
%% second dispose is `ok`.
%%
%% Delete, stream reads, all-stream reads, metadata, and list are
%% HTTP. A 404 on a stream read is a page. An all-stream 404 is an
%% error. `read_next` follows `next` or `previous` by direction.
%% Prefetch false loads the message `self` link. Get-metadata and
%% set-metadata GET the stream, follow the 308, then follow
%% `streamStore:metadata`. Set POSTs that page's `self`. A 404 on
%% either GET is not an error. List ids are link titles. The next
%% page uses the body token, not the `next` href.
%%
%% Subscriptions use the common worker and `sql_stream_store_notifier`.
%% The notifier is created on the first subscribe, interval 1000, and
%% polls this client's `read_head_position`. It is not the in-memory
%% push notifier. Starting a subscription only spawns. The worker's
%% later store calls do HTTP after their own checkout.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    start_link/1,
    boot/1,
    disposed_table/0,
    append_to_stream/4,
    delete_stream/3,
    delete_message/3,
    set_stream_metadata/6,
    read_stream_forwards/5,
    read_stream_backwards/5,
    read_all_forwards/4,
    read_all_backwards/4,
    read_head_position/1,
    read_stream_head_position/2,
    read_stream_head_version/2,
    get_stream_metadata/2,
    list_streams/3,
    list_streams/4,
    subscribe_to_stream/7,
    subscribe_to_all/6,
    dispose/1,
    %% Quirk suite only. HAL emits the link when `is_end` is false, so
    %% a normal read cannot hit that branch. Not a store method.
    stream_read_next/5,
    all_read_next/5,
    stream_next/5,
    all_next/5,
    not_found_next/4,
    return_json/1,
    fetch_self_payload/3
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CALL_TIMEOUT, infinity).
-define(HAL_JSON, <<"application/hal+json">>).
-define(JSON, <<"application/json">>).
-define(EXPECTED, <<"SSS-ExpectedVersion">>).
-define(HEAD_POSITION, <<"sss-headposition">>).
-define(DISPOSED, sql_stream_store_http_disposed).

-spec disposed_table() -> atom().
disposed_table() ->
    ?DISPOSED.

-spec start_link(map()) -> {ok, pid()} | {error, badarg | term()}.
start_link(Options) when is_map(Options) ->
    case base_address(Options) of
        {ok, Base} ->
            sql_stream_store_lifecycle:start_linked(
                sql_stream_store_http,
                sql_stream_store_http_store_sup,
                [Options#{base_address => Base}]
            );
        error ->
            {error, badarg}
    end;
start_link(_) ->
    {error, badarg}.

-spec boot(map()) -> {ok, pid()} | {error, term()}.
boot(Options) ->
    gen_server:start_link(?MODULE, Options, []).

%% A missing slash is an argument error before any socket. A missing
%% key is the same error. Do not connect to find out.
base_address(Options) ->
    case maps:find(base_address, Options) of
        {ok, Base} when is_binary(Base) ->
            case ends_with_slash(Base) of
                true ->
                    {ok, Base};
                false ->
                    error
            end;
        _ ->
            error
    end.

ends_with_slash(Bin) when byte_size(Bin) > 0 ->
    Size = byte_size(Bin) - 1,
    case Bin of
        <<_:Size/binary, $/>> ->
            true;
        _ ->
            false
    end;
ends_with_slash(_) ->
    false.

-spec dispose(pid()) -> ok.
dispose(Pid) ->
    sql_stream_store_lifecycle:dispose(?DISPOSED, Pid).

append_to_stream(Pid, StreamId, ExpectedVersion, Messages) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_append(StreamId, ExpectedVersion, Messages) of
                false ->
                    {error, badarg};
                true ->
                    do_append(Ctx, StreamId, ExpectedVersion, Messages)
            end
    end.

delete_stream(Pid, StreamId, ExpectedVersion) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_delete_stream(StreamId, ExpectedVersion) of
                false ->
                    {error, badarg};
                true ->
                    do_delete_stream(Ctx, StreamId, ExpectedVersion)
            end
    end.

delete_message(Pid, StreamId, MessageId) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_delete_message(StreamId, MessageId) of
                false ->
                    {error, badarg};
                true ->
                    do_delete_message(Ctx, StreamId, MessageId)
            end
    end.

set_stream_metadata(Pid, StreamId, Expected, MaxAge, MaxCount, Meta) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case prepare_set(StreamId, Expected, MaxAge, MaxCount, Meta) of
                {error, badarg} ->
                    {error, badarg};
                {ok, Body} ->
                    do_set_metadata(Ctx, StreamId, Expected, Body)
            end
    end.

read_stream_forwards(Pid, StreamId, From, Max, Prefetch) ->
    read_stream(Pid, StreamId, From, Max, Prefetch, forward).

read_stream_backwards(Pid, StreamId, From, Max, Prefetch) ->
    read_stream(Pid, StreamId, From, Max, Prefetch, backward).

read_all_forwards(Pid, From, Max, Prefetch) ->
    read_all(Pid, From, Max, Prefetch, forward).

read_all_backwards(Pid, From, Max, Prefetch) ->
    read_all(Pid, From, Max, Prefetch, backward).

read_head_position(Pid) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            do_head(Ctx)
    end.

%% One backwards read, from `-1`, max 1, prefetch false. A missing
%% stream is `-1` from the 404 page, not an error. Do not build the
%% canonical URL here, and do not call the remote store to fill it.
read_stream_head_position(Pid, StreamId) ->
    case read_stream_backwards(Pid, StreamId, ?STREAM_VERSION_END, 1, false) of
        {ok, #read_stream_page{last_stream_position = Position}} ->
            {ok, Position};
        {error, _} = Error ->
            Error
    end.

read_stream_head_version(Pid, StreamId) ->
    case read_stream_backwards(Pid, StreamId, ?STREAM_VERSION_END, 1, false) of
        {ok, #read_stream_page{last_stream_version = Version}} ->
            {ok, Version};
        {error, _} = Error ->
            Error
    end.

get_stream_metadata(Pid, StreamId) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_get_metadata_id(StreamId) of
                false ->
                    {error, badarg};
                true ->
                    do_get_metadata(Ctx, StreamId)
            end
    end.

%% Anything. Empty `p` and empty `t`. The 4-arity is the pattern form.
list_streams(Pid, Max, Token) ->
    list_streams(Pid, anything, Max, Token).

%% Disposed first, then badarg, then the socket. A positive max is
%% sent as written. Do not cap it at 100.
list_streams(Pid, Pattern, Max, Token) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_list(Pattern, Max, Token) of
                false ->
                    {error, badarg};
                true ->
                    do_list(Pid, Ctx, Pattern, Max, Token)
            end
    end.

%% Disposed is checked inside the call, before the stream-id check.
%% Spawning is a short call. It does not open a socket. The worker
%% talks to a fanout, not the poller. The fanout is registered with
%% the poller before this function returns, so the caller's append is
%% not observed by a poll that has an empty subscriber list.
subscribe_to_stream(Pid, StreamId, After, Recv, Drop, CaughtUp, Prefetch) ->
    open_subscribe(Pid, {subscribe_prepare, stream, StreamId}, {subscribe, stream, #{
        stream_id => StreamId,
        continue_after => After,
        message_received => Recv,
        dropped => Drop,
        has_caught_up => CaughtUp,
        prefetch => Prefetch
    }}).

subscribe_to_all(Pid, After, Recv, Drop, CaughtUp, Prefetch) ->
    open_subscribe(Pid, {subscribe_prepare, all}, {subscribe, all, #{
        continue_after => After,
        message_received => Recv,
        dropped => Drop,
        has_caught_up => CaughtUp,
        prefetch => Prefetch
    }}).

checkout(Pid) ->
    sql_stream_store_lifecycle:call(?DISPOSED, Pid, checkout, ?CALL_TIMEOUT).

init(Options) ->
    {ok, #{
        disposed => false,
        base_address => maps:get(base_address, Options),
        get_utc_now => maps:get(get_utc_now, Options, undefined),
        log_name => maps:get(log_name, Options, undefined),
        subscriptions => [],
        notifier => undefined,
        notifier_real => undefined,
        notifier_ref => undefined
    }}.

handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    %% Keep the list. Each worker's DOWN deletes its ETS table.
    %% Clearing it here would leak tables for the life of this process.
    ok = sql_stream_store_lifecycle:mark(?DISPOSED, self()),
    drop_subscriptions(State),
    State1 = stop_notifier(State#{disposed => true}),
    case live_subscriptions(State1) of
        [] ->
            {stop, normal, ok, State1};
        _ ->
            {reply, ok, State1}
    end;
handle_call(checkout, _From, State) ->
    {reply, {ok, #{base_address => maps:get(base_address, State)}}, State};
%% Empty, whitespace, and a space are rejected before a worker starts.
%% A leading `$` is allowed. The space check is the space character
%% only. Do not start the notifier for a rejected id.
handle_call({subscribe_prepare, stream, StreamId}, _From, State) ->
    case valid_stream_id(StreamId) of
        false ->
            {reply, {error, badarg}, State};
        true ->
            State1 = prepare_notifier(State),
            {reply, prepared(State1), State1}
    end;
handle_call({subscribe_prepare, all}, _From, State) ->
    State1 = prepare_notifier(State),
    {reply, prepared(State1), State1};
handle_call({subscribe, stream, #{stream_id := StreamId} = Spec}, _From, State) ->
    case valid_stream_id(StreamId) of
        false ->
            {reply, {error, badarg}, State};
        true ->
            subscribe(stream, Spec, State)
    end;
handle_call({subscribe, all, Spec}, _From, State) ->
    subscribe(all, Spec, State);
handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'DOWN', Ref, process, Pid, Reason}, State) ->
    State1 = case maps:get(notifier_ref, State, undefined) of
        Ref ->
            logger:warning("Polling notifier exited: ~p", [Reason]),
            Fanout = maps:get(notifier, State, undefined),
            _ = case is_pid(Fanout) andalso is_process_alive(Fanout) of
                true ->
                    Fanout ! stop;
                false ->
                    ok
            end,
            State#{
                notifier => undefined,
                notifier_real => undefined,
                notifier_ref => undefined
            };
        _ ->
            forget_subscription(Pid, State)
    end,
    maybe_stop_disposed(State1);
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    drop_subscriptions(State),
    _ = stop_notifier(State),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% Prepare starts the poller and the fanout. Trace is on before
%% `{subscribe, Fanout}` is sent, so that receive cannot be missed.
%% No HTTP in either call.
open_subscribe(Pid, Prepare, Spawn) ->
    case sql_stream_store_lifecycle:call(?DISPOSED, Pid, Prepare, ?CALL_TIMEOUT) of
        {ok, Real, Fanout} ->
            case erlang:trace(Real, true, ['receive']) of
                1 ->
                    try
                        %% After the trace is on. A poll already inside
                        %% `read_head` captured the old list. It finishes
                        %% before this receive, and the caller has not
                        %% appended yet.
                        Real ! {subscribe, Fanout},
                        spawn_and_wait(Pid, Spawn, Real, Fanout)
                    after
                        erlang:trace(Real, false, ['receive']),
                        erlang:yield(),
                        flush_trace(Real)
                    end;
                _ ->
                    {error, trace_failed}
            end;
        Other ->
            Other
    end.

spawn_and_wait(Pid, Spawn, Real, Fanout) ->
    case sql_stream_store_lifecycle:call(?DISPOSED, Pid, Spawn, ?CALL_TIMEOUT) of
        {ok, Sub, _Fanout} ->
            case await_fanout(Real, Fanout) of
                ok ->
                    erlang:yield(),
                    {ok, Sub};
                {error, Reason} ->
                    _ = sql_stream_store_subscription:dispose(Sub),
                    {error, Reason}
            end;
        Other ->
            Other
    end.

await_fanout(Real, Fanout) ->
    Mon = monitor(process, Fanout),
    try await_fanout_loop(Real, Fanout, Mon) after
        demonitor(Mon, [flush])
    end.

await_fanout_loop(Real, Fanout, Mon) ->
    receive
        {trace, Real, 'receive', {subscribe, Fanout}} ->
            ok;
        {'DOWN', Mon, process, Fanout, Reason} ->
            {error, Reason}
    after 5000 ->
        {error, timeout}
    end.

flush_trace(Real) ->
    receive
        {trace, Real, 'receive', _} ->
            flush_trace(Real)
    after 0 ->
        ok
    end.

prepare_notifier(State) ->
    ensure_notifier(State).

prepared(State) ->
    {ok, maps:get(notifier_real, State), maps:get(notifier, State)}.

%% Spawn only. The worker's store calls queue behind this handle_call
%% and do HTTP after their own checkout. Do not read or poll here.
subscribe(Kind, Spec, State) ->
    try start_subscription(Kind, Spec, State) of
        {Reply, State1} ->
            {reply, Reply, State1}
    catch
        Class:Reason:Stack ->
            {reply, {error, {Class, Reason, Stack}}, State}
    end.

%% The store handle is this client, not the in-memory store behind
%% HAL. The notifier polls `read_head_position` on the wire. Do not
%% start `sql_stream_store_in_memory_notifier`. Page size stays the
%% worker default of 10. Prefetch is the flag the caller passed.
start_subscription(Kind, Spec, State) ->
    State1 = ensure_notifier(State),
    Tab = ets:new(sql_stream_store_subscription, [set, public]),
    {ok, Sub} = sql_stream_store_subscription:start(Kind, Spec#{
        store => sql_stream_store:store(?MODULE, self()),
        notifier => maps:get(notifier, State1),
        tab => Tab
    }),
    Pid = subscription_pid(Sub),
    Ref = monitor(process, Pid),
    Subs = [{Pid, Ref, Tab, Sub} | maps:get(subscriptions, State1)],
    {{ok, Sub, maps:get(notifier, State1)}, State1#{subscriptions => Subs}}.

live_subscriptions(State) ->
    [Item || {Pid, _, _, _} = Item <- maps:get(subscriptions, State, []), is_process_alive(Pid)].

maybe_stop_disposed(#{disposed := true} = State) ->
    case live_subscriptions(State) of
        [] ->
            {stop, normal, State};
        _ ->
            {noreply, State}
    end;
maybe_stop_disposed(State) ->
    {noreply, State}.

drop_subscriptions(#{subscriptions := Subs}) ->
    lists:foreach(fun({_Pid, _Ref, _Tab, Sub}) ->
        sql_stream_store_subscription:dispose(Sub)
    end, Subs);
drop_subscriptions(_) ->
    ok.

forget_subscription(Pid, #{subscriptions := Subs} = State) ->
    case lists:keytake(Pid, 1, Subs) of
        {value, {Pid, _Ref, Tab, _Sub}, Rest} ->
            try ets:delete(Tab) catch error:badarg -> ok end,
            State#{subscriptions => Rest};
        false ->
            State
    end;
forget_subscription(_Pid, State) ->
    State.

ensure_notifier(#{notifier_real := Pid} = State) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            State;
        false ->
            start_notifier(stop_notifier(State))
    end;
ensure_notifier(State) ->
    start_notifier(State).

%% The poller is `sql_stream_store_notifier`. Workers subscribe to the
%% fanout. A subscribe kicks the worker once, so a read that missed an
%% append already in flight reads again. Later head changes are
%% forwarded. The store handle the poller uses is this client.
start_notifier(State) ->
    Store = sql_stream_store:store(?MODULE, self()),
    Real = sql_stream_store_notifier:start(Store, 1000),
    Fanout = fanout_start(Real),
    Ref = monitor(process, Real),
    State#{
        notifier => Fanout,
        notifier_real => Real,
        notifier_ref => Ref
    }.

stop_notifier(#{notifier := Fanout, notifier_ref := Ref} = State) when is_pid(Fanout) ->
    sql_stream_store_notifier:stop(Fanout),
    _ = demonitor(Ref, [flush]),
    State#{notifier => undefined, notifier_real => undefined, notifier_ref => undefined};
stop_notifier(State) ->
    State.

%% The caller subscribes this process to the poller after trace is on.
fanout_start(Real) ->
    sql_stream_store_http_fanout:start(Real).

subscription_pid(#stream_subscription{pid = Pid}) ->
    Pid;
subscription_pid(#all_stream_subscription{pid = Pid}) ->
    Pid.

%% Expected version `< -3` does not open a socket. Empty, whitespace,
%% and an id that contains a space are the same. Messages `undefined`
%% is the same. An empty list is a valid batch.
valid_append(StreamId, Expected, Messages) ->
    is_integer(Expected) andalso
        Expected >= ?EXPECTED_VERSION_NO_STREAM andalso
        valid_stream_id(StreamId) andalso
        valid_messages(Messages).

valid_messages(Messages) when is_list(Messages) ->
    lists:all(fun valid_message/1, Messages);
valid_messages(_) ->
    false.

valid_message(#new_stream_message{
    message_id = Id,
    type = Type,
    json_data = Data
}) when is_binary(Id), is_binary(Type), is_binary(Data) ->
    true;
valid_message(_) ->
    false.

%% Delete stream rejects `< -2`, including `-3`. Append allows `-3`.
%% Do not send the rejected header. HAL would accept `-3` on delete.
valid_delete_stream(StreamId, Expected) ->
    is_integer(Expected) andalso
        Expected >= ?EXPECTED_VERSION_ANY andalso
        valid_stream_id(StreamId).

%% No expected-version header. The id checks match append. A non-binary
%% message id is not a path segment and does not open a socket.
valid_delete_message(StreamId, MessageId) ->
    valid_stream_id(StreamId) andalso is_binary(MessageId).

valid_read_all(From, Max, Prefetch, forward) ->
    is_integer(From) andalso From >= 0 andalso
        is_integer(Max) andalso Max >= 1 andalso
        is_boolean(Prefetch);
valid_read_all(From, Max, Prefetch, backward) ->
    is_integer(From) andalso From >= ?POSITION_END andalso
        is_integer(Max) andalso Max >= 1 andalso
        is_boolean(Prefetch).

%% Space inside the id is rejected. A tab inside the id is not. Empty
%% and whitespace-only are rejected. The space check is the space
%% character only. A leading `$` is a normal id. Do not reject it.
valid_stream_id(Id) when is_binary(Id), Id =/= <<>> ->
    not whitespace_only(Id) andalso binary:match(Id, <<" ">>) =:= nomatch;
valid_stream_id(_) ->
    false.

%% Get-metadata is the string overload. Empty and whitespace-only are
%% rejected. A space inside the id is allowed. Do not use
%% `valid_stream_id/1`. A leading `$` is still a normal id.
valid_get_metadata_id(Id) when is_binary(Id), Id =/= <<>> ->
    not whitespace_only(Id);
valid_get_metadata_id(_) ->
    false.

whitespace_only(<<>>) ->
    true;
whitespace_only(<<C, Rest/binary>>)
    when C =:= $\s; C =:= $\t; C =:= $\n; C =:= $\r; C =:= $\v; C =:= $\f ->
    whitespace_only(Rest);
whitespace_only(_) ->
    false.

valid_read(StreamId, From, Max, Prefetch, forward) ->
    valid_stream_id(StreamId) andalso
        is_integer(From) andalso From >= 0 andalso
        is_integer(Max) andalso Max >= 1 andalso
        is_boolean(Prefetch);
valid_read(StreamId, From, Max, Prefetch, backward) ->
    valid_stream_id(StreamId) andalso
        is_integer(From) andalso From >= ?STREAM_VERSION_END andalso
        is_integer(Max) andalso Max >= 1 andalso
        is_boolean(Prefetch).

read_all(Pid, From, Max, Prefetch, Direction) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_read_all(From, Max, Prefetch, Direction) of
                false ->
                    {error, badarg};
                true ->
                    do_read_all(Pid, Ctx, From, Max, Prefetch, Direction)
            end
    end.

read_stream(Pid, StreamId, From, Max, Prefetch, Direction) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_read(StreamId, From, Max, Prefetch, Direction) of
                false ->
                    {error, badarg};
                true ->
                    do_read_stream(Pid, Ctx, StreamId, From, Max, Prefetch, Direction)
            end
    end.

do_append(#{base_address := Base}, StreamId, Expected, Messages) ->
    Path = <<"streams/", (sql_stream_store_http_encode:encode_stream_id(StreamId))/binary>>,
    Headers = [
        {<<"Accept">>, ?HAL_JSON},
        {<<"Content-Type">>, ?JSON},
        {?EXPECTED, integer_to_binary(Expected)}
    ],
    case sql_stream_store_http_transport:request(Base, <<"POST">>, Path, Headers, append_body(Messages)) of
        {ok, #{status := Status, body := Body}} when Status =:= 200; Status =:= 201 ->
            parse_append(Body);
        {ok, #{status := 409, body := Body}} ->
            logger:warning("append 409 ~p", [Body]),
            {error, wrong_expected_version};
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

%% `jsonData` is raw JSON, not a JSON string. `json:encode` of a binary
%% would quote it. Omit `jsonMetadata` when it is `undefined` or `<<>>`.
%% Do not write `""` as raw JSON. Message id bytes are not lowercased.
append_body(Messages) ->
    iolist_to_binary([
        $[,
        lists:join(<<",">>, [message_object(Message) || Message <- Messages]),
        $]
    ]).

message_object(#new_stream_message{
    message_id = Id,
    type = Type,
    json_data = Data,
    json_metadata = Meta
}) ->
    Parts = meta_part(Meta) ++ [
        [<<"\"messageId\":">>, json:encode(Id)],
        [<<"\"type\":">>, json:encode(Type)],
        [<<"\"jsonData\":">>, Data]
    ],
    iolist_to_binary([<<"{">>, lists:join(<<",">>, Parts), <<"}">>]).

meta_part(undefined) ->
    [];
meta_part(<<>>) ->
    [];
meta_part(Meta) when is_binary(Meta) ->
    [[<<"\"jsonMetadata\":">>, Meta]];
meta_part(_) ->
    [].

%% 2xx is success. A missing stream is whatever the store returns
%% through HAL. 409 is wrong expected version. The detail is logged
%% and is not part of the tuple.
do_delete_stream(#{base_address := Base}, StreamId, Expected) ->
    Headers = [
        {<<"Accept">>, ?HAL_JSON},
        {?EXPECTED, integer_to_binary(Expected)}
    ],
    case sql_stream_store_http_transport:request(Base, <<"DELETE">>, stream_path(StreamId), Headers, <<>>) of
        {ok, #{status := Status}} when Status >= 200, Status < 300 ->
            ok;
        {ok, #{status := 409, body := Body}} ->
            logger:warning("delete stream 409 ~p", [Body]),
            {error, wrong_expected_version};
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

%% `messageId` is appended raw. Dashes are unreserved. Do not
%% percent-encode a dashed guid. Do not lowercase it. No
%% expected-version header. 204, including a missing id, is `ok`.
%% Do not map 204 to not found. A 409 here is a status error.
do_delete_message(#{base_address := Base}, StreamId, MessageId) ->
    Path = <<(stream_path(StreamId))/binary, "/", MessageId/binary>>,
    Headers = [{<<"Accept">>, ?HAL_JSON}],
    case sql_stream_store_http_transport:request(Base, <<"DELETE">>, Path, Headers, <<>>) of
        {ok, #{status := Status}} when Status >= 200, Status < 300 ->
            ok;
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

stream_path(StreamId) ->
    <<"streams/", (sql_stream_store_http_encode:encode_stream_id(StreamId))/binary>>.

%% Expected version `< -3` does not open a socket. `<<"meta">>` is not
%% a JSON object. Parse it here, before either GET. Do not send the
%% text and let HAL 400. `undefined` and `<<>>` omit `metadataJson`.
%% A present value must decode to an object, not a string.
prepare_set(StreamId, Expected, MaxAge, MaxCount, Meta) ->
    case valid_stream_id(StreamId) andalso
        is_integer(Expected) andalso Expected >= ?EXPECTED_VERSION_NO_STREAM andalso
        valid_limit(MaxAge) andalso valid_limit(MaxCount) of
        false ->
            {error, badarg};
        true ->
            case metadata_object(Meta) of
                {ok, Object} ->
                    {ok, set_metadata_body(MaxAge, MaxCount, Object)};
                error ->
                    {error, badarg}
            end
    end.

valid_limit(undefined) ->
    true;
valid_limit(N) when is_integer(N) ->
    true;
valid_limit(_) ->
    false.

metadata_object(undefined) ->
    {ok, omit};
metadata_object(<<>>) ->
    {ok, omit};
metadata_object(Bin) when is_binary(Bin) ->
    case decode_object(Bin) of
        {ok, Object} ->
            {ok, Object};
        error ->
            error
    end;
metadata_object(_) ->
    error.

%% `maxAge` and `maxCount` are always present. `undefined` is JSON
%% `null`. `metadataJson` is a parsed object, not a string. Key order
%% is not significant.
set_metadata_body(MaxAge, MaxCount, omit) ->
    iolist_to_binary([
        <<"{\"maxAge\":">>,
        json_null(MaxAge),
        <<",\"maxCount\":">>,
        json_null(MaxCount),
        <<"}">>
    ]);
set_metadata_body(MaxAge, MaxCount, Object) when is_map(Object) ->
    iolist_to_binary([
        <<"{\"maxAge\":">>,
        json_null(MaxAge),
        <<",\"maxCount\":">>,
        json_null(MaxCount),
        <<",\"metadataJson\":">>,
        json:encode(Object),
        <<"}">>
    ]).

json_null(undefined) ->
    <<"null">>;
json_null(N) when is_integer(N) ->
    integer_to_binary(N).

%% GET `streams/{encoded}` with no query. That 308s. The transport
%% follows it. Then follow `streamStore:metadata`. Do not build
%% `streams/{id}/metadata` to skip the stream GET. A stream status
%% that is not 404 and not success does not continue.
do_get_metadata(#{base_address := Base}, StreamId) ->
    case metadata_page(Base, StreamId) of
        {ok, 200, Body, _Uri} ->
            parse_metadata(StreamId, Body);
        {ok, 404, Body, _Uri} ->
            %% 404 is a result, not an error. A body that does not
            %% parse is still missing metadata. Do not throw.
            case parse_metadata(StreamId, Body) of
                {ok, Meta} ->
                    {ok, Meta};
                {error, bad_response} ->
                    {ok, missing_metadata(StreamId)}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% POST is the metadata resource's `self` href, resolved against the
%% metadata page URI. 200 is success. The body does not carry
%% `metadataStreamVersion`. Do not GET again to invent
%% `current_version`. 409 is wrong expected version, with no detail
%% in the tuple.
do_set_metadata(#{base_address := Base}, StreamId, Expected, Body) ->
    case metadata_page(Base, StreamId) of
        {ok, Status, MetaBody, MetaUri} when Status =:= 200; Status =:= 404 ->
            post_metadata(MetaUri, MetaBody, Expected, Body);
        {error, Reason} ->
            {error, Reason}
    end.

metadata_page(Base, StreamId) ->
    case sql_stream_store_http_transport:request(Base, <<"GET">>, stream_path(StreamId), hal_headers(), <<>>) of
        {ok, #{status := Status, body := Body, uri := PageUri}} when Status =:= 200; Status =:= 404 ->
            follow_metadata(PageUri, Body);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

follow_metadata(PageUri, Body) ->
    case href_of(Body, <<"streamStore:metadata">>) of
        {ok, Href} ->
            case sql_stream_store_http_transport:follow(PageUri, Href, hal_headers()) of
                {ok, #{status := Status, body := MetaBody, uri := MetaUri}} when Status =:= 200; Status =:= 404 ->
                    {ok, Status, MetaBody, MetaUri};
                {ok, #{status := Status, body := MetaBody}} when Status >= 400 ->
                    {error, status_error(Status, MetaBody)};
                {ok, _} ->
                    {error, bad_response};
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

post_metadata(MetaUri, MetaBody, Expected, Body) ->
    case href_of(MetaBody, <<"self">>) of
        {ok, Href} ->
            Headers = [
                {<<"Accept">>, ?HAL_JSON},
                {<<"Content-Type">>, ?JSON},
                {?EXPECTED, integer_to_binary(Expected)}
            ],
            case sql_stream_store_http_transport:request_href(MetaUri, <<"POST">>, Href, Headers, Body) of
                {ok, #{status := 200}} ->
                    {ok, #set_stream_metadata_result{}};
                {ok, #{status := 409, body := Resp}} ->
                    logger:warning("set metadata 409 ~p", [Resp]),
                    {error, wrong_expected_version};
                {ok, #{status := Status, body := Resp}} when Status >= 400 ->
                    {error, status_error(Status, Resp)};
                {ok, _} ->
                    {error, bad_response};
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

href_of(Body, Rel) ->
    case decode_object(Body) of
        {ok, Map} ->
            case maps:find(<<"_links">>, Map) of
                {ok, Links} when is_map(Links) ->
                    case link_href(Links, Rel) of
                        {ok, Href} ->
                            {ok, Href};
                        error ->
                            {error, failed_to_resolve_relationship}
                    end;
                _ ->
                    {error, failed_to_resolve_relationship}
            end;
        error ->
            {error, bad_response}
    end.

parse_metadata(RequestedId, Body) ->
    case decode_object(Body) of
        {ok, Map} ->
            try
                {ok, #stream_metadata{
                    stream_id = message_stream_id(Map, RequestedId),
                    metadata_stream_version = required_int(<<"metadataStreamVersion">>, Map),
                    max_age = optional_int(<<"maxAge">>, Map),
                    max_count = optional_int(<<"maxCount">>, Map),
                    metadata_json = metadata_text(maps:find(<<"metadataJson">>, Map))
                }}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

%% Missing metadata. Version `-1`. Nulls omitted, so the three fields
%% stay `undefined`. The field is not a map and not indented text.
missing_metadata(StreamId) ->
    #stream_metadata{
        stream_id = StreamId,
        metadata_stream_version = ?STREAM_VERSION_END,
        max_age = undefined,
        max_count = undefined,
        metadata_json = undefined
    }.

optional_int(Key, Map) ->
    case maps:find(Key, Map) of
        error ->
            undefined;
        {ok, null} ->
            undefined;
        {ok, N} when is_integer(N) ->
            N;
        {ok, _} ->
            error(bad_response)
    end.

parse_append(Body) ->
    case decode_object(Body) of
        {ok, Map} ->
            case {maps:find(<<"currentVersion">>, Map), maps:find(<<"currentPosition">>, Map)} of
                {{ok, Version}, {ok, Position}} when is_integer(Version), is_integer(Position) ->
                    {ok, #append_result{
                        current_version = Version,
                        current_position = Position
                    }};
                _ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

%% Canonical query, so a well-formed read does not 308. The encoded id
%% is still on the path. Following a 308 is also acceptable. `d`, `p`,
%% and `m` are not percent-encoded. The response `uri` is the page URI
%% links resolve against. It includes the prefix.
do_read_stream(Pid, #{base_address := Base}, StreamId, From, Max, Prefetch, Direction) ->
    Encoded = sql_stream_store_http_encode:encode_stream_id(StreamId),
    Path = iolist_to_binary([
        <<"streams/">>,
        Encoded,
        <<"?">>,
        read_query(Direction, From, Max, Prefetch)
    ]),
    case sql_stream_store_http_transport:request(Base, <<"GET">>, Path, hal_headers(), <<>>) of
        {ok, #{status := 200, body := Body, uri := PageUri}} ->
            parse_stream_page(Pid, StreamId, Direction, Body, Prefetch, PageUri);
        {ok, #{status := 404}} ->
            %% A missing stream is a page, not an error. From-version is
            %% the requested version. Do not parse the body. Do not throw.
            {ok, not_found_page(Pid, StreamId, From, Direction)};
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

read_query(Direction, From, Max, Prefetch) ->
    Base = iolist_to_binary([
        <<"d=">>,
        direction_letter(Direction),
        <<"&p=">>,
        integer_to_binary(From),
        <<"&m=">>,
        integer_to_binary(Max)
    ]),
    case Prefetch of
        true ->
            <<Base/binary, "&e=1">>;
        false ->
            Base
    end.

direction_letter(forward) ->
    <<"f">>;
direction_letter(backward) ->
    <<"b">>.

%% Canonical query, so a well-formed read does not 308. A 404 here is
%% an error. All-stream has no not-found page.
do_read_all(Pid, #{base_address := Base}, From, Max, Prefetch, Direction) ->
    Path = iolist_to_binary([
        <<"stream?">>,
        read_query(Direction, From, Max, Prefetch)
    ]),
    case sql_stream_store_http_transport:request(Base, <<"GET">>, Path, hal_headers(), <<>>) of
        {ok, #{status := 200, body := Body, uri := PageUri}} ->
            parse_all_page(Pid, Direction, Body, Prefetch, PageUri);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

hal_headers() ->
    [{<<"Accept">>, ?HAL_JSON}].

not_found_next(Pid, _StreamId, _From, _Direction) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, _} ->
            {error, not_supported}
    end.

not_found_page(Pid, StreamId, From, Direction) ->
    #read_stream_page{
        stream_id = StreamId,
        status = stream_not_found,
        from_stream_version = From,
        next_stream_version = ?STREAM_VERSION_END,
        last_stream_version = ?STREAM_VERSION_END,
        last_stream_position = ?POSITION_END,
        direction = Direction,
        is_end = true,
        messages = [],
        %% C# throws. There is no next link to follow. Do not invent a
        %% success page, and do not open a socket.
        read_next = {?MODULE, not_found_next, [Pid, StreamId, From, Direction]}
    }.

%% The client already has the stream id. Do not require the body to
%% carry it. Embedded messages are position descending. Reverse a
%% forwards page. Do not reverse a backwards page.
parse_stream_page(Pid, StreamId, Direction, Body, Prefetch, PageUri) ->
    case decode_object(Body) of
        {ok, Map} ->
            try build_page(Pid, StreamId, Direction, Map, Prefetch, PageUri) of
                Page ->
                    {ok, Page}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

build_page(Pid, StreamId, Direction, Map, Prefetch, PageUri) ->
    From = required_int(<<"fromStreamVersion">>, Map),
    Next = required_int(<<"nextStreamVersion">>, Map),
    LastVersion = required_int(<<"lastStreamVersion">>, Map),
    LastPosition = required_int(<<"lastStreamPosition">>, Map),
    IsEnd = required_bool(<<"isEnd">>, Map),
    Links = page_links(Map),
    Raw = embedded_messages(Map),
    Parsed = [parse_message(Pid, StreamId, Message, Prefetch, PageUri) || Message <- Raw],
    Messages = case Direction of
        forward ->
            lists:reverse(Parsed);
        backward ->
            Parsed
    end,
    Fields = #{
        stream_id => StreamId,
        direction => Direction,
        from => From,
        next => Next,
        last_version => LastVersion,
        last_position => LastPosition,
        is_end => IsEnd
    },
    #read_stream_page{
        stream_id = StreamId,
        status = success,
        from_stream_version = From,
        next_stream_version = Next,
        last_stream_version = LastVersion,
        last_stream_position = LastPosition,
        direction = Direction,
        is_end = IsEnd,
        messages = Messages,
        read_next = stream_next_fun(Pid, PageUri, Links, Prefetch, Fields)
    }.

%% Forwards pages are reversed. Backwards pages are not. Embedded
%% messages are position descending. The message's own `streamId` is
%% the id. The page does not have one.
parse_all_page(Pid, Direction, Body, Prefetch, PageUri) ->
    case decode_object(Body) of
        {ok, Map} ->
            try build_all_page(Pid, Direction, Map, Prefetch, PageUri) of
                Page ->
                    {ok, Page}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

build_all_page(Pid, Direction, Map, Prefetch, PageUri) ->
    From = required_int(<<"fromPosition">>, Map),
    Next = required_int(<<"nextPosition">>, Map),
    IsEnd = required_bool(<<"isEnd">>, Map),
    Links = page_links(Map),
    Raw = embedded_messages(Map),
    Parsed = [parse_message(Pid, undefined, Message, Prefetch, PageUri) || Message <- Raw],
    Messages = case Direction of
        forward ->
            lists:reverse(Parsed);
        backward ->
            Parsed
    end,
    Fields = #{
        direction => Direction,
        from => From,
        next => Next,
        is_end => IsEnd
    },
    #read_all_page{
        from_position = From,
        next_position = Next,
        is_end = IsEnd,
        direction = Direction,
        messages = Messages,
        read_next = all_next_fun(Pid, PageUri, Links, Prefetch, Fields)
    }.

%% Arity 0. Closes over the page, the client, prefetch, and the stream
%% id. Checkout is a short call. The GET happens after it returns.
%% Direction picks the rel. Do not follow `previous` on a forwards
%% page, or `next` on a backwards page.
stream_next_fun(Pid, PageUri, Links, Prefetch, Fields) ->
    {?MODULE, stream_next, [Pid, PageUri, Links, Prefetch, Fields]}.

stream_next(Pid, PageUri, Links, Prefetch, Fields) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, _} ->
            stream_read_next(Pid, PageUri, Links, Prefetch, Fields)
    end.

stream_read_next(Pid, PageUri, Links, Prefetch, Fields) ->
    case link_href(Links, direction_rel(maps:get(direction, Fields))) of
        {ok, Href} ->
            follow_stream(Pid, PageUri, Href, Prefetch, Fields);
        error ->
            case maps:get(is_end, Fields) of
                true ->
                    {ok, empty_stream_page(Pid, PageUri, Links, Prefetch, Fields)};
                false ->
                    {error, failed_to_resolve_relationship}
            end
    end.

%% On 200 the body wins. A followed 404 is a not-found page. The
%% from-version is this page's next version, not its last version.
%% C# passes LastStreamVersion and the 404 page lies. Do not copy that.
follow_stream(Pid, PageUri, Href, Prefetch, Fields) ->
    case sql_stream_store_http_transport:follow(PageUri, Href, hal_headers()) of
        {ok, #{status := 200, body := Body, uri := NextUri}} ->
            parse_stream_page(
                Pid,
                maps:get(stream_id, Fields),
                maps:get(direction, Fields),
                Body,
                Prefetch,
                NextUri
            );
        {ok, #{status := 404}} ->
            {ok, not_found_page(
                Pid,
                maps:get(stream_id, Fields),
                maps:get(next, Fields),
                maps:get(direction, Fields)
            )};
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

%% No `next` or `previous`, and the page was already the end. From and
%% last version are the previous last version. Next is the previous
%% next. Last position is copied. Messages are empty. Calling
%% `read_next` again returns another empty page. It does not error.
empty_stream_page(Pid, PageUri, Links, Prefetch, Fields) ->
    LastVersion = maps:get(last_version, Fields),
    #read_stream_page{
        stream_id = maps:get(stream_id, Fields),
        status = success,
        from_stream_version = LastVersion,
        next_stream_version = maps:get(next, Fields),
        last_stream_version = LastVersion,
        last_stream_position = maps:get(last_position, Fields),
        direction = maps:get(direction, Fields),
        is_end = true,
        messages = [],
        read_next = stream_next_fun(Pid, PageUri, Links, Prefetch, Fields)
    }.

all_next_fun(Pid, PageUri, Links, Prefetch, Fields) ->
    {?MODULE, all_next, [Pid, PageUri, Links, Prefetch, Fields]}.

all_next(Pid, PageUri, Links, Prefetch, Fields) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, _} ->
            all_read_next(Pid, PageUri, Links, Prefetch, Fields)
    end.

all_read_next(Pid, PageUri, Links, Prefetch, Fields) ->
    case link_href(Links, direction_rel(maps:get(direction, Fields))) of
        {ok, Href} ->
            follow_all(Pid, PageUri, Href, Prefetch, Fields);
        error ->
            case maps:get(is_end, Fields) of
                true ->
                    {ok, empty_all_page(Pid, PageUri, Links, Prefetch, Fields)};
                false ->
                    {error, failed_to_resolve_relationship}
            end
    end.

%% No 404 page. A 404 on an all-stream follow is a status error.
follow_all(Pid, PageUri, Href, Prefetch, Fields) ->
    case sql_stream_store_http_transport:follow(PageUri, Href, hal_headers()) of
        {ok, #{status := 200, body := Body, uri := NextUri}} ->
            parse_all_page(Pid, maps:get(direction, Fields), Body, Prefetch, NextUri);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

%% All-stream has no last-position field. Copy from and next from the
%% page that was already the end. The stream branch sets from to last
%% because that record has a last. Messages are empty. It does not error.
empty_all_page(Pid, PageUri, Links, Prefetch, Fields) ->
    #read_all_page{
        from_position = maps:get(from, Fields),
        next_position = maps:get(next, Fields),
        is_end = true,
        direction = maps:get(direction, Fields),
        messages = [],
        read_next = all_next_fun(Pid, PageUri, Links, Prefetch, Fields)
    }.

%% `next` on forwards, `previous` on backwards. Full name, ordinal,
%% case-sensitive. `streamStore:message` is not `message`.
direction_rel(forward) ->
    <<"next">>;
direction_rel(backward) ->
    <<"previous">>.

%% A rel whose value is an object is one link. An array is many. The
%% first href wins when the client follows one. Ignore `curies` by
%% not asking for them. Do not expand a curie.
page_links(Map) ->
    case maps:find(<<"_links">>, Map) of
        {ok, Links} when is_map(Links) ->
            Links;
        _ ->
            error(bad_response)
    end.

link_href(Links, Rel) when is_map(Links) ->
    case maps:find(Rel, Links) of
        {ok, Value} ->
            first_href(Value);
        error ->
            error
    end;
link_href(_, _) ->
    error.

first_href(#{<<"href">> := Href}) when is_binary(Href) ->
    {ok, Href};
first_href([Value | _]) ->
    first_href(Value);
first_href(_) ->
    error.

embedded_messages(Map) ->
    case maps:get(<<"_embedded">>, Map, #{}) of
        Emb when is_map(Emb) ->
            case maps:get(<<"streamStore:message">>, Emb, []) of
                List when is_list(List) ->
                    List;
                Obj when is_map(Obj) ->
                    [Obj];
                _ ->
                    error(bad_response)
            end;
        _ ->
            error(bad_response)
    end.

parse_message(Pid, FallbackId, Map, Prefetch, PageUri) when is_map(Map) ->
    JsonMeta = metadata_text(maps:find(<<"metadata">>, Map)),
    {JsonData, GetJson} = json_access(Pid, Map, Prefetch, PageUri),
    #stream_message{
        stream_id = message_stream_id(Map, FallbackId),
        message_id = required_bin(<<"messageId">>, Map),
        stream_version = required_int(<<"streamVersion">>, Map),
        position = required_int(<<"position">>, Map),
        created_utc = parse_utc(required_bin(<<"createdUtc">>, Map)),
        type = required_bin(<<"type">>, Map),
        json_metadata = JsonMeta,
        json_data = JsonData,
        get_json_data = GetJson
    };
parse_message(_Pid, _FallbackId, _Map, _Prefetch, _PageUri) ->
    error(bad_response).

%% Prefetch true fills `json_data` from the embedded object. An omitted
%% payload is `undefined`. Do not fall through to a self GET. Prefetch
%% false leaves `json_data` unset. The fun GETs the message `self`
%% link, resolved against the page URI. That is the message URL, not
%% a second copy of the page URL. A second call GETs it again.
json_access(_Pid, Map, true, _PageUri) ->
    Text = payload_text(maps:find(<<"payload">>, Map)),
    {Text, {?MODULE, return_json, [Text]}};
json_access(Pid, Map, false, PageUri) ->
    {undefined, {?MODULE, fetch_self_payload, [Pid, PageUri, Map]}}.

return_json(Text) ->
    {ok, Text}.

fetch_self_payload(Pid, PageUri, Map) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, _} ->
            case message_self_href(Map) of
                {ok, Href} ->
                    get_self_payload(PageUri, Href);
                error ->
                    {error, failed_to_resolve_relationship}
            end
    end.

message_self_href(Map) ->
    case maps:find(<<"_links">>, Map) of
        {ok, Links} when is_map(Links) ->
            link_href(Links, <<"self">>);
        _ ->
            error
    end.

%% A deleted message is 404. That stays `{ok, undefined}`, including a
%% body with no `payload`. HAL also omits an empty payload on 200. A
%% non-object payload on a 200 body is a decode error, not a string.
%% Any other status `>= 400` is a status error. A HAL error object has
%% no `payload`. Do not treat that as an empty payload. Prefetch true
%% does not call this.
get_self_payload(PageUri, Href) ->
    case sql_stream_store_http_transport:follow(PageUri, Href, hal_headers()) of
        {ok, #{status := Status, body := Body}} when Status =:= 200; Status =:= 404 ->
            payload_from_message(Status, Body);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

payload_from_message(_Status, <<>>) ->
    {ok, undefined};
payload_from_message(Status, Body) ->
    case decode_object(Body) of
        {ok, Map} ->
            case maps:find(<<"payload">>, Map) of
                error ->
                    {ok, undefined};
                {ok, null} ->
                    {ok, undefined};
                {ok, Object} when is_map(Object) ->
                    {ok, iolist_to_binary(json:encode(Object))};
                {ok, _} when Status =:= 200 ->
                    {error, bad_response};
                {ok, _} ->
                    {ok, undefined}
            end;
        error when Status =:= 200 ->
            {error, bad_response};
        error ->
            {ok, undefined}
    end.

%% A stream page already has the id. An all-stream page does not.
%% Prefer the message's `streamId` when the server sent one. An empty
%% id is still an id. Absence falls back to the caller's id.
message_stream_id(Map, Fallback) ->
    case maps:find(<<"streamId">>, Map) of
        {ok, Id} when is_binary(Id) ->
            Id;
        _ ->
            Fallback
    end.

%% Prefetch true only. `payload` is an object. Re-encode compact. An
%% omitted key is `undefined`. A non-object is a decode error. Do not
%% call this when the caller asked for prefetch false.
payload_text(error) ->
    undefined;
payload_text({ok, Object}) when is_map(Object) ->
    iolist_to_binary(json:encode(Object));
payload_text(_) ->
    error(bad_response).

metadata_text(error) ->
    undefined;
metadata_text({ok, null}) ->
    undefined;
metadata_text({ok, Object}) when is_map(Object) ->
    iolist_to_binary(json:encode(Object));
metadata_text(_) ->
    error(bad_response).

required_int(Key, Map) ->
    case maps:find(Key, Map) of
        {ok, N} when is_integer(N) ->
            N;
        _ ->
            error(bad_response)
    end.

required_bool(Key, Map) ->
    case maps:find(Key, Map) of
        {ok, Bool} when is_boolean(Bool) ->
            Bool;
        _ ->
            error(bad_response)
    end.

required_bin(Key, Map) ->
    case maps:find(Key, Map) of
        {ok, Bin} when is_binary(Bin) ->
            Bin;
        _ ->
            error(bad_response)
    end.

%% `Z` suffix. Optional fraction, up to six digits. No `+00:00`. A
%% missing fraction is zero microseconds. A crash here fails the read.
parse_utc(Bin) when is_binary(Bin) ->
    case Bin of
        <<Y:4/binary, "-", Mo:2/binary, "-", D:2/binary, "T",
          H:2/binary, ":", Mi:2/binary, ":", S:2/binary, Rest/binary>> ->
            Seconds = gregorian_seconds(Y, Mo, D, H, Mi, S),
            Seconds * 1000000 + fraction_micros(Rest);
        _ ->
            error(bad_timestamp)
    end.

gregorian_seconds(Y, Mo, D, H, Mi, S) ->
    DateTime = {
        {binary_to_integer(Y), binary_to_integer(Mo), binary_to_integer(D)},
        {binary_to_integer(H), binary_to_integer(Mi), binary_to_integer(S)}
    },
    calendar:datetime_to_gregorian_seconds(DateTime) -
        calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}).

fraction_micros(<<"Z">>) ->
    0;
fraction_micros(<<$., Rest/binary>>) ->
    case take_digits(Rest, <<>>) of
        {Digits, <<"Z">>} when byte_size(Digits) >= 1, byte_size(Digits) =< 6 ->
            digits_to_micros(Digits);
        _ ->
            error(bad_timestamp)
    end;
fraction_micros(_) ->
    error(bad_timestamp).

take_digits(<<C, Rest/binary>>, Acc) when C >= $0, C =< $9 ->
    take_digits(Rest, <<Acc/binary, C>>);
take_digits(Rest, Acc) ->
    {Acc, Rest}.

digits_to_micros(Digits) ->
    Width = 6 - byte_size(Digits),
    binary_to_integer(<<Digits/binary, (binary:copy(<<"0">>, Width))/binary>>).

%% No query. Follow the 308. Keep HEAD. Do not build the canonical
%% URL here. `SSS-HeadPosition` is one value. Missing, empty, repeated,
%% or junk is an error, not `-1`. Do not scan the body.
do_head(#{base_address := Base}) ->
    Headers = [{<<"Accept">>, ?HAL_JSON}],
    case sql_stream_store_http_transport:request(Base, <<"HEAD">>, <<"stream">>, Headers, <<>>) of
        {ok, #{status := Status, headers := RespHeaders}} when Status >= 200, Status < 300 ->
            parse_head_position(RespHeaders);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

parse_head_position(Headers) ->
    case header_values(?HEAD_POSITION, Headers) of
        [Value] ->
            parse_head_value(string:trim(Value));
        _ ->
            {error, bad_response}
    end.

parse_head_value(<<>>) ->
    {error, bad_response};
parse_head_value(Value) ->
    try binary_to_integer(Value) of
        N ->
            {ok, N}
    catch
        _:_ ->
            {error, bad_response}
    end.

header_values(Name, Headers) ->
    Name1 = string:lowercase(Name),
    [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1].

%% Max must be `> 0`. Do not cap a positive max at 100. An empty
%% token is valid and is not absent. An unrecognized pattern does
%% not open a socket.
valid_list(Pattern, Max, Token) ->
    valid_list_pattern(Pattern) andalso
        is_integer(Max) andalso Max > 0 andalso
        valid_list_token(Token).

valid_list_pattern(anything) ->
    true;
valid_list_pattern({starts_with, Value}) when is_binary(Value) ->
    true;
valid_list_pattern({ends_with, Value}) when is_binary(Value) ->
    true;
valid_list_pattern(_) ->
    false.

valid_list_token(undefined) ->
    true;
valid_list_token(Token) when is_binary(Token) ->
    true;
valid_list_token(_) ->
    false.

%% Anything is `p=` and `t=` empty. Starts-with is `t=s`. Ends-with
%% is `t=e`. `&c=` is present only when the token is not `undefined`.
%% `<<>>` is present and empty. `p` and `c` use the unreserved set.
%% A slash is `%2f`, once. Do not use stream-id encoding. Do not
%% encode `t` or `m`. A max of 10 and a max of 100 are sent as written.
do_list(Pid, #{base_address := Base}, Pattern, Max, Token) ->
    case sql_stream_store_http_transport:request(
        Base, <<"GET">>, list_path(Pattern, Max, Token), hal_headers(), <<>>
    ) of
        {ok, #{status := 200, body := Body}} ->
            parse_list(Pid, Pattern, Max, Body);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
    end.

list_path(Pattern, Max, Token) ->
    {Value, Type} = pattern_parts(Pattern),
    Base = iolist_to_binary([
        <<"streams?p=">>,
        sql_stream_store_http_encode:percent_encode(Value),
        <<"&t=">>,
        Type,
        <<"&m=">>,
        integer_to_binary(Max)
    ]),
    case Token of
        undefined ->
            Base;
        Bin when is_binary(Bin) ->
            Encoded = sql_stream_store_http_encode:percent_encode(Bin),
            <<Base/binary, "&c=", Encoded/binary>>
    end.

pattern_parts(anything) ->
    {<<>>, <<>>};
pattern_parts({starts_with, Value}) ->
    {Value, <<"s">>};
pattern_parts({ends_with, Value}) ->
    {Value, <<"e">>}.

%% Ids are the `title` of each embedded `streamStore:feed` resource's
%% `streamStore:feed` link. Document order. Do not sort. Do not read
%% the href. A one-link rel is an object. Two or more is an array.
%% Ignore `curies`. The relation is the full name, not `feed`.
%% Continuation is the body token. Omitted is `undefined`. A present
%% empty string is `<<>>`. The next fun closes over that token, the
%% pattern, and the max. It takes no arguments. Do not follow `next`.
parse_list(Pid, Pattern, Max, Body) ->
    case decode_object(Body) of
        {ok, Map} ->
            try
                Token = list_token(Map),
                Ids = list_ids(Map),
                {ok, #list_streams_page{
                    stream_ids = Ids,
                    continuation_token = Token,
                    next = list_next_fun(Pid, Pattern, Max, Token)
                }}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

%% Arity 0. Checkout is a short call inside `list_streams`. The GET
%% happens after that call returns. Follow the body token. Do not
%% restart from the first page when the token is present. Do not
%% follow the `next` href.
list_next_fun(Pid, Pattern, Max, Token) ->
    {?MODULE, list_streams, [Pid, Pattern, Max, Token]}.

list_token(Map) ->
    case maps:find(<<"continuationToken">>, Map) of
        error ->
            undefined;
        {ok, null} ->
            undefined;
        {ok, Token} when is_binary(Token) ->
            Token;
        {ok, _} ->
            error(bad_response)
    end.

list_ids(Map) ->
    lists:flatmap(fun feed_titles/1, embedded_feeds(Map)).

embedded_feeds(Map) ->
    case maps:get(<<"_embedded">>, Map, #{}) of
        Emb when is_map(Emb) ->
            case maps:find(<<"streamStore:feed">>, Emb) of
                error ->
                    [];
                {ok, Value} ->
                    link_values(Value)
            end;
        _ ->
            error(bad_response)
    end.

feed_titles(Resource) when is_map(Resource) ->
    case maps:get(<<"_links">>, Resource, #{}) of
        Links when is_map(Links) ->
            case maps:find(<<"streamStore:feed">>, Links) of
                error ->
                    [];
                {ok, Value} ->
                    [link_title(Link) || Link <- link_values(Value)]
            end;
        _ ->
            error(bad_response)
    end;
feed_titles(_) ->
    error(bad_response).

%% A rel whose value is an object is one link. An array is many.
link_values(Value) when is_map(Value) ->
    [Value];
link_values(Value) when is_list(Value) ->
    Value;
link_values(_) ->
    error(bad_response).

%% The title is the raw id, including a slash. Do not decode the href.
%% A missing title is not an id. Do not insert `undefined`.
link_title(#{<<"title">> := Title}) when is_binary(Title) ->
    Title;
link_title(_) ->
    error(bad_response).

decode_object(Body) ->
    try json:decode(Body) of
        Map when is_map(Map) ->
            {ok, Map};
        _ ->
            error
    catch
        _:_ ->
            error
    end.

%% 409 is wrong expected version, with no detail in the tuple. Any
%% other status `>= 400` carries `type` when the body is an object
%% with a string `type`. Do not put `detail` in the tuple.
status_error(Status, Body) ->
    case error_type(Body) of
        {ok, Type} ->
            {http_status, Status, Type};
        error ->
            {http_status, Status}
    end.

error_type(Body) ->
    case decode_object(Body) of
        {ok, #{<<"type">> := Type}} when is_binary(Type) ->
            {ok, Type};
        _ ->
            error
    end.

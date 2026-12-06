%%%-------------------------------------------------------------------
%% @doc In-memory stream store. Phase 0: instance, append, read stream.
%%
%% One process owns the state. Nested work is a function call on that
%% state, never a `gen_server` call back into this process.
%%
%% There is no schema, no file, no connection, and no notifier. The
%% constructor inserts one root node at the head of the all-stream.
%% That node is not in the stream dictionary and not in the id list.
%% Reads do not return it. It does not consume a position.
%%
%% The clock fun is called when the root is built and on each append.
%% It is not snapshotted. `dispose/1` leaves the process up so a later
%% call returns `{error, disposed}`. A dead pid, and a second dispose,
%% return `ok`.
%%
%% Callbacks this phase does not implement return `{error, not_implemented}`
%% while the store is live. After dispose they return `{error, disposed}`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    start/1,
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
    dispose/1
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CALL_TIMEOUT, infinity).
-define(ROOT_STREAM_ID, <<"<in-memory-root-message>">>).

-spec start(#{get_utc_now := fun(() -> integer())}) -> {ok, pid()} | {error, term()}.
start(Settings) ->
    gen_server:start_link(?MODULE, Settings, []).

append_to_stream(Pid, StreamId, ExpectedVersion, Messages) ->
    call(Pid, {append, StreamId, ExpectedVersion, Messages}).

delete_stream(Pid, _StreamId, _ExpectedVersion) ->
    call(Pid, not_implemented).

delete_message(Pid, _StreamId, _MessageId) ->
    call(Pid, not_implemented).

set_stream_metadata(Pid, _StreamId, _Expected, _MaxAge, _MaxCount, _Meta) ->
    call(Pid, not_implemented).

read_stream_forwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream_forwards, StreamId, FromVersion, MaxCount, Prefetch}).

read_stream_backwards(Pid, _StreamId, _FromVersion, _MaxCount, _Prefetch) ->
    call(Pid, not_implemented).

read_all_forwards(Pid, _From, _MaxCount, _Prefetch) ->
    call(Pid, not_implemented).

read_all_backwards(Pid, _From, _MaxCount, _Prefetch) ->
    call(Pid, not_implemented).

read_head_position(Pid) ->
    call(Pid, not_implemented).

read_stream_head_position(Pid, _StreamId) ->
    call(Pid, not_implemented).

read_stream_head_version(Pid, _StreamId) ->
    call(Pid, not_implemented).

get_stream_metadata(Pid, _StreamId) ->
    call(Pid, not_implemented).

list_streams(Pid, _MaxCount, _Token) ->
    call(Pid, not_implemented).

list_streams(Pid, _Pattern, _MaxCount, _Token) ->
    call(Pid, not_implemented).

subscribe_to_stream(Pid, _StreamId, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    call(Pid, not_implemented).

subscribe_to_all(Pid, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    call(Pid, not_implemented).

%% Dead pid is `ok`. Do not require the process to still be alive.
-spec dispose(pid()) -> ok.
dispose(Pid) ->
    case is_pid(Pid) andalso is_process_alive(Pid) of
        true ->
            try gen_server:call(Pid, dispose, ?CALL_TIMEOUT) of
                ok ->
                    ok
            catch
                exit:{noproc, _} ->
                    ok
            end;
        false ->
            ok
    end.

call(Pid, Request) ->
    gen_server:call(Pid, Request, ?CALL_TIMEOUT).

init(#{get_utc_now := GetUtcNow}) when is_function(GetUtcNow, 0) ->
    case application:ensure_all_started(crypto) of
        {ok, _} ->
            {ok, new_state(GetUtcNow)};
        {error, Reason} ->
            {stop, Reason}
    end.

%% Dispose stays reachable after the flag is set. Every other call,
%% including read-all, is `{error, disposed}`. No 3000 ms wait.
handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    {reply, ok, dispose_state(State)};
handle_call(Request, _From, State) ->
    try dispatch(Request, State) of
        {Reply, State1} ->
            {reply, Reply, State1}
    catch
        Class:Reason:Stack ->
            {reply, {error, {Class, Reason, Stack}}, State}
    end.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    drop_subscriptions(State),
    ok.

code_change(_Old, State, _Extra) ->
    {ok, State}.

%% The root is first. Later messages are added after the last node.
%% `next_position` starts at 0. The root does not take one.
new_state(GetUtcNow) ->
    #{
        disposed => false,
        get_utc_now => GetUtcNow,
        all_stream => [root_message(GetUtcNow)],
        streams => #{},
        stream_ids => [],
        next_position => 0,
        subscriptions => []
    }.

root_message(GetUtcNow) ->
    #stream_message{
        stream_id = ?ROOT_STREAM_ID,
        message_id = new_uuid(),
        stream_version = ?STREAM_VERSION_END,
        position = ?POSITION_END,
        created_utc = GetUtcNow(),
        type = undefined,
        json_data = undefined,
        json_metadata = undefined
    }.

dispose_state(State) ->
    drop_subscriptions(State),
    State#{
        disposed => true,
        all_stream => [],
        streams => #{},
        stream_ids => [],
        subscriptions => []
    }.

%% No subscriber is started in this phase. The list is empty.
%% Do not start `sql_stream_store_notifier`.
drop_subscriptions(#{subscriptions := Subs}) ->
    lists:foreach(fun drop_subscription/1, Subs);
drop_subscriptions(_) ->
    ok.

drop_subscription({_Pid, _Ref, _Tab, Sub}) ->
    sql_stream_store_subscription:dispose(Sub);
drop_subscription(_) ->
    ok.

dispatch({append, StreamId, Expected, Messages}, State) ->
    append_stream(State, StreamId, Expected, Messages);
dispatch({read_stream_forwards, StreamId, From, MaxCount, Prefetch}, State) ->
    {{ok, read_forwards(State, StreamId, From, MaxCount, Prefetch)}, State};
dispatch(_Request, State) ->
    {{error, not_implemented}, State}.

%% No-stream or any, and the stream is missing: create it, append, add
%% the id once. The idempotency matrix is a later phase. Do not hash
%% the stream id. Do not signal subscribers. Do not purge.
append_stream(State, StreamId, Expected, Messages)
  when Expected =:= ?EXPECTED_VERSION_NO_STREAM;
       Expected =:= ?EXPECTED_VERSION_ANY ->
    case maps:is_key(StreamId, maps:get(streams, State)) of
        false ->
            create_and_append(State, StreamId, Messages);
        true ->
            {{error, not_implemented}, State}
    end;
append_stream(State, _StreamId, _Expected, _Messages) ->
    {{error, not_implemented}, State}.

create_and_append(State, StreamId, Messages) ->
    Stream0 = #{
        current_version => ?STREAM_VERSION_END,
        current_position => ?POSITION_END,
        messages => []
    },
    {Stream, All, NextPos} = append_messages(
        Stream0,
        maps:get(all_stream, State),
        maps:get(next_position, State),
        StreamId,
        Messages,
        maps:get(get_utc_now, State)
    ),
    State1 = State#{
        streams => maps:put(StreamId, Stream, maps:get(streams, State)),
        stream_ids => maps:get(stream_ids, State) ++ [StreamId],
        all_stream => All,
        next_position => NextPos
    },
    Reply = {ok, #append_result{
        current_version = maps:get(current_version, Stream),
        current_position = maps:get(current_position, Stream)
    }},
    {Reply, State1}.

append_messages(Stream, All, NextPos, _StreamId, [], _Clock) ->
    {Stream, All, NextPos};
append_messages(Stream, All, NextPos, StreamId, [Message | Rest], Clock) ->
    %% CurrentVersion starts at -1 and increments first. The position
    %% counter is taken, then incremented. The root did not consume one.
    Version = maps:get(current_version, Stream) + 1,
    Position = NextPos,
    Stored = store_message(StreamId, Message, Version, Position, Clock()),
    Stream1 = Stream#{
        current_version => Version,
        current_position => Position,
        messages => maps:get(messages, Stream) ++ [Stored]
    },
    append_messages(Stream1, All ++ [Stored], NextPos + 1, StreamId, Rest, Clock).

%% Store the message id the caller sent. Do not parse it.
store_message(StreamId, #new_stream_message{
    message_id = MessageId,
    type = Type,
    json_data = JsonData,
    json_metadata = JsonMetadata
}, Version, Position, Created) ->
    #stream_message{
        stream_id = StreamId,
        message_id = MessageId,
        stream_version = Version,
        position = Position,
        created_utc = Created,
        type = Type,
        json_data = JsonData,
        json_metadata = JsonMetadata
    }.

%% Missing stream is not an empty page. Select by StreamVersion, not
%% by list index. A full forwards/backwards page is a later phase.
read_forwards(State, StreamId, FromVersion, MaxCount, Prefetch) ->
    case maps:get(StreamId, maps:get(streams, State), undefined) of
        undefined ->
            not_found_page(StreamId, FromVersion);
        Stream ->
            found_page(StreamId, FromVersion, MaxCount, Prefetch, Stream)
    end.

not_found_page(StreamId, FromVersion) ->
    #read_stream_page{
        stream_id = StreamId,
        status = stream_not_found,
        from_stream_version = FromVersion,
        next_stream_version = ?STREAM_VERSION_END,
        last_stream_version = ?STREAM_VERSION_END,
        last_stream_position = ?POSITION_END,
        direction = forward,
        is_end = true,
        messages = []
    }.

found_page(StreamId, FromVersion, MaxCount, Prefetch, Stream) ->
    Matching = messages_from(maps:get(messages, Stream), FromVersion),
    Taken = lists:sublist(Matching, MaxCount),
    #read_stream_page{
        stream_id = StreamId,
        status = success,
        from_stream_version = FromVersion,
        next_stream_version = next_version(Taken),
        last_stream_version = maps:get(current_version, Stream),
        last_stream_position = maps:get(current_position, Stream),
        direction = forward,
        is_end = length(Taken) =:= length(Matching),
        messages = [to_message(Message, Prefetch) || Message <- Taken]
    }.

%% Skip older versions. Do not treat FromVersion as an index.
messages_from([#stream_message{stream_version = Version} = Message | Rest], FromVersion)
  when Version >= FromVersion ->
    [Message | messages_from(Rest, FromVersion)];
messages_from([#stream_message{} | Rest], FromVersion) ->
    messages_from(Rest, FromVersion);
messages_from([], _FromVersion) ->
    [].

next_version([]) ->
    ?STREAM_VERSION_END;
next_version(Messages) ->
    (lists:last(Messages))#stream_message.stream_version + 1.

to_message(Message, true) ->
    Message#stream_message{get_json_data = undefined};
to_message(Message, false) ->
    Data = Message#stream_message.json_data,
    Message#stream_message{
        json_data = undefined,
        get_json_data = fun() -> {ok, Data} end
    }.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

%%%-------------------------------------------------------------------
%% @doc In-memory stream store. Append, read, head, delete stream, and
%% delete message.
%%
%% One process owns the state. Nested append, read, and delete are
%% function calls on that state, never a `gen_server` call back into
%% this process. `read_next` and `get_json_data` run in the caller's
%% process, after `handle_call` has returned. Those may call back.
%%
%% Read-all does not wait on a hole and does not renumber. Stream head
%% position and version are `CurrentPosition` and `CurrentVersion`.
%% A message delete does not move those. A stream delete removes the
%% stream, so a later head read of that id is the missing-stream `-1`.
%%
%% Stream ids are the original strings. They are not hashed. A public
%% append, delete stream, or delete message rejects a leading `$`.
%% Set-metadata and get-metadata reject a leading `$` unless the id is
%% exactly `$deleted`. Internal append, and the internal delete of
%% `$$` ++ id, do not apply that guard.
%%
%% Expected-version idempotency matches by `StreamVersion`, not by
%% list index. Any and no-stream still walk the list. Read stream
%% selects by `StreamVersion` as well. A stream delete compares a
%% non-any expected version with `CurrentVersion`, not with the last
%% remaining message, and an empty stream does not throw. There is no
%% notifier and no deletion-tracking flag. A real append's signal is a
%% no-op. An idempotent append does not signal.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    start/1,
    append_to_stream/4,
    %% Test-only. Creates a `$` stream. A normal id is still rejected.
    append_dollar_stream/4,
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
-define(NOT_FOUND_NEXT, <<"Cannot read next page of non-exisitent stream">>).

-spec start(#{get_utc_now := fun(() -> integer())}) -> {ok, pid()} | {error, term()}.
start(Settings) ->
    gen_server:start_link(?MODULE, Settings, []).

append_to_stream(Pid, StreamId, ExpectedVersion, Messages) ->
    call(Pid, {append, StreamId, ExpectedVersion, Messages}).

delete_stream(Pid, StreamId, ExpectedVersion) ->
    call(Pid, {delete_stream, StreamId, ExpectedVersion}).

delete_message(Pid, StreamId, MessageId) ->
    call(Pid, {delete_message, StreamId, MessageId}).

%% Test-only entry. The public `$` guard rejects `$$` ++ id, and this
%% phase does not implement set-metadata. The two-`$deleted` case uses
%% this to create that metadata stream. A normal stream id is rejected
%% here as well, so it cannot bypass the public guard.
append_dollar_stream(Pid, StreamId, Expected, Messages) ->
    call(Pid, {append_dollar, StreamId, Expected, Messages}).

set_stream_metadata(Pid, StreamId, Expected, MaxAge, MaxCount, Meta) ->
    call(Pid, {set_stream_metadata, StreamId, Expected, MaxAge, MaxCount, Meta}).

read_stream_forwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream_forwards, StreamId, FromVersion, MaxCount, Prefetch}).

read_stream_backwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream_backwards, StreamId, FromVersion, MaxCount, Prefetch}).

read_all_forwards(Pid, From, MaxCount, Prefetch) ->
    call(Pid, {read_all_forwards, From, MaxCount, Prefetch}).

read_all_backwards(Pid, From, MaxCount, Prefetch) ->
    call(Pid, {read_all_backwards, From, MaxCount, Prefetch}).

read_head_position(Pid) ->
    call(Pid, read_head_position).

read_stream_head_position(Pid, StreamId) ->
    call(Pid, {read_stream_head_position, StreamId}).

read_stream_head_version(Pid, StreamId) ->
    call(Pid, {read_stream_head_version, StreamId}).

get_stream_metadata(Pid, StreamId) ->
    call(Pid, {get_stream_metadata, StreamId}).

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

%% Dispose stays reachable after the flag is set. Every other call
%% is `{error, disposed}`. No 3000 ms wait.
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

new_stream() ->
    #{
        current_version => ?STREAM_VERSION_END,
        current_position => ?POSITION_END,
        messages => [],
        messages_by_id => #{}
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
    append_public(State, StreamId, Expected, Messages);
dispatch({append_dollar, StreamId, Expected, Messages}, State) ->
    append_dollar(State, StreamId, Expected, Messages);
dispatch({delete_stream, StreamId, Expected}, State) ->
    delete_public(State, StreamId, Expected);
dispatch({delete_message, StreamId, MessageId}, State) ->
    delete_message_public(State, StreamId, MessageId);
dispatch({set_stream_metadata, StreamId, _Expected, _MaxAge, _MaxCount, _Meta}, State) ->
    guarded_metadata(StreamId, fun(_Id) -> {{error, not_implemented}, State} end, State);
dispatch({get_stream_metadata, StreamId}, State) ->
    guarded_metadata(StreamId, fun(_Id) -> {{error, not_implemented}, State} end, State);
dispatch({read_stream_forwards, StreamId, From, MaxCount, Prefetch}, State) ->
    {{ok, read_direction(State, StreamId, From, MaxCount, Prefetch, forward)}, State};
dispatch({read_stream_backwards, StreamId, From, MaxCount, Prefetch}, State) ->
    {{ok, read_direction(State, StreamId, From, MaxCount, Prefetch, backward)}, State};
dispatch(read_head_position, State) ->
    {{ok, head_position(State)}, State};
dispatch({read_stream_head_position, StreamId}, State) ->
    {{ok, stream_head_position(State, StreamId)}, State};
dispatch({read_stream_head_version, StreamId}, State) ->
    {{ok, stream_head_version(State, StreamId)}, State};
dispatch({read_all_forwards, From, MaxCount, Prefetch}, State) ->
    {{ok, read_all_forwards_page(State, From, MaxCount, Prefetch)}, State};
dispatch({read_all_backwards, From, MaxCount, Prefetch}, State) ->
    {{ok, read_all_backwards_page(State, From, MaxCount, Prefetch)}, State};
dispatch({get_json_data, StreamId, MessageId}, State) ->
    {{ok, lookup_json(State, StreamId, MessageId)}, State};
dispatch(_Request, State) ->
    {{error, not_implemented}, State}.

%% ---------------------------------------------------------------------------
%% Append
%%
%% The `$` guard and the empty-list shortcut run before the internal
%% append. Zero messages and an expected version >= 0 return the
%% caller's version and the all-stream head. They do not create the
%% stream, check the version, or signal.
%% ---------------------------------------------------------------------------

append_public(State, StreamId, Expected, Messages) ->
    guarded_public(StreamId, fun(Id) ->
        append_after_guard(State, Id, Expected, Messages)
    end, State).

%% `$` only. `append_internal` has no guard. A user id stays on the
%% public path, which rejects it if it starts with `$` and otherwise
%% checks expected version.
append_dollar(State, <<$$, _/binary>> = StreamId, Expected, Messages) ->
    append_internal(State, StreamId, Expected, Messages);
append_dollar(State, _StreamId, _Expected, _Messages) ->
    {{error, {badarg, stream_id}}, State}.

append_after_guard(State, _StreamId, Expected, []) when Expected >= 0 ->
    {{ok, #append_result{
        current_version = Expected,
        current_position = head_position(State)
    }}, State};
append_after_guard(State, StreamId, Expected, Messages) ->
    append_internal(State, StreamId, Expected, Messages).

%% No `$` check. `$$` ++ id and `$deleted` can call this later.
append_internal(State, StreamId, Expected, Messages)
  when Expected =:= ?EXPECTED_VERSION_NO_STREAM;
       Expected =:= ?EXPECTED_VERSION_ANY ->
    case maps:find(StreamId, streams(State)) of
        {ok, Stream} ->
            append_existing(State, StreamId, Stream, Expected, Messages);
        error ->
            append_created(State, StreamId, Expected, Messages)
    end;
append_internal(State, StreamId, Expected, Messages) ->
    case maps:find(StreamId, streams(State)) of
        {ok, Stream} ->
            append_existing(State, StreamId, Stream, Expected, Messages);
        error ->
            wrong_version(State)
    end.

append_created(State, StreamId, Expected, Messages) ->
    Stream = new_stream(),
    case classify(Stream, Expected, Messages) of
        wrong_expected_version ->
            wrong_version(State);
        append ->
            apply_append(State, StreamId, Stream, Messages, true);
        idempotent ->
            %% C# still inserts the new stream when AppendToStream
            %% writes nothing. An empty new stream does not take this
            %% branch; keep it so a match cannot drop the id.
            {append_ok(Stream), put_stream(State, StreamId, Stream, true)}
    end.

append_existing(State, StreamId, Stream, Expected, Messages) ->
    case classify(Stream, Expected, Messages) of
        wrong_expected_version ->
            wrong_version(State);
        idempotent ->
            {append_ok(Stream), State};
        append ->
            apply_append(State, StreamId, Stream, Messages, false)
    end.

%% Any and no-stream walk the list. A numeric expected version, and
%% empty-stream, match `StreamVersion`. Do not use that number as an
%% index: after a hole the C# loop misses a message that is still stored.
classify(Stream, ?EXPECTED_VERSION_ANY, Messages) ->
    classify_any(Stream, Messages);
classify(Stream, ?EXPECTED_VERSION_NO_STREAM, Messages) ->
    classify_no_stream(Stream, Messages);
classify(Stream, Expected, Messages) ->
    classify_expected(Stream, Expected, Messages).

classify_any(_Stream, []) ->
    append;
classify_any(Stream, [#new_stream_message{message_id = FirstId} | Rest] = Messages) ->
    case maps:find(FirstId, by_id(Stream)) of
        error ->
            %% First id is new. Append the batch. Do not pre-check
            %% later ids. A later duplicate is not wrong expected version.
            append;
        {ok, Item} ->
            Stored = stored(Stream),
            Index = index_of(Stored, Item),
            case Index + length(Messages) > length(Stored) of
                true ->
                    wrong_expected_version;
                false ->
                    case tail_matches(Stored, Index + 1, Rest) of
                        true ->
                            idempotent;
                        false ->
                            wrong_expected_version
                    end
            end
    end.

classify_no_stream(Stream, Messages) ->
    Stored = stored(Stream),
    case Stored of
        [] ->
            append;
        _ ->
            case length(Messages) > length(Stored) of
                true ->
                    wrong_expected_version;
                false ->
                    case prefix_matches(Stored, Messages) of
                        true ->
                            idempotent;
                        false ->
                            wrong_expected_version
                    end
            end
    end.

classify_expected(Stream, Expected, Messages) ->
    Current = current_version(Stream),
    if
        Expected > Current ->
            wrong_expected_version;
        Expected < Current ->
            classify_below(Stream, Expected, Messages, Current);
        true ->
            classify_equal(Stream, Messages)
    end.

classify_below(Stream, Expected, Messages, Current) when Current >= 0 ->
    case versions_match(stored(Stream), Expected, Messages) of
        true ->
            idempotent;
        false ->
            wrong_expected_version
    end;
classify_below(Stream, _Expected, Messages, _Current) ->
    classify_equal(Stream, Messages).

classify_equal(Stream, Messages) ->
    case ids_present(by_id(Stream), Messages) of
        true ->
            wrong_expected_version;
        false ->
            append
    end.

%% `expected + i + 1` is a stream version. A missing version is a
%% mismatch. Do not read `messages[expected + i + 1]`.
versions_match(_Stored, _Expected, []) ->
    true;
versions_match(Stored, Expected, [#new_stream_message{message_id = Id} | Rest]) ->
    Version = Expected + 1,
    case find_version(Stored, Version) of
        #stream_message{message_id = Id} ->
            versions_match(Stored, Version, Rest);
        _ ->
            false
    end.

find_version([#stream_message{stream_version = Version} = Message | _], Version) ->
    Message;
find_version([_ | Rest], Version) ->
    find_version(Rest, Version);
find_version([], _Version) ->
    undefined.

index_of(Messages, #stream_message{message_id = Id}) ->
    index_of(Messages, Id, 0).

index_of([#stream_message{message_id = Id} | _], Id, Index) ->
    Index;
index_of([_ | Rest], Id, Index) ->
    index_of(Rest, Id, Index + 1).

tail_matches(_Stored, _Index, []) ->
    true;
tail_matches(Stored, Index, [#new_stream_message{message_id = Id} | Rest]) ->
    case lists:nth(Index + 1, Stored) of
        #stream_message{message_id = Id} ->
            tail_matches(Stored, Index + 1, Rest);
        _ ->
            false
    end.

prefix_matches(_Stored, []) ->
    true;
prefix_matches([#stream_message{message_id = Id} | Stored], [#new_stream_message{message_id = Id} | New]) ->
    prefix_matches(Stored, New);
prefix_matches(_Stored, _New) ->
    false.

ids_present(ById, Messages) ->
    lists:any(
        fun(#new_stream_message{message_id = Id}) -> maps:is_key(Id, ById) end,
        Messages
    ).

apply_append(State, StreamId, Stream, Messages, Created) ->
    {Stream1, State1} = append_events(State, StreamId, Stream, Messages),
    %% Reached AppendEvents, including an empty batch. Idempotent
    %% matches return before this. The signal is a no-op: there is no
    %% subscriber, and sql_stream_store_notifier is not started.
    signal_appended(State1),
    {append_ok(Stream1), put_stream(State1, StreamId, Stream1, Created)}.

append_events(State, StreamId, Stream, Messages) ->
    Clock = maps:get(get_utc_now, State),
    lists:foldl(
        fun(Message, {StreamAcc, StateAcc}) ->
            append_one(StreamId, Message, Clock(), StreamAcc, StateAcc)
        end,
        {Stream, State},
        Messages
    ).

%% Version and position are assigned before the insert. CurrentVersion
%% starts at -1 and increments first, so the first message is version 0.
%% The position counter is taken, then incremented. The root did not
%% consume one. The message is then added to the stream list, the id
%% map, and after the last all-stream node. The root stays first.
append_one(StreamId, #new_stream_message{message_id = MessageId} = Message, Created, Stream, State) ->
    ById = by_id(Stream),
    case maps:is_key(MessageId, ById) of
        true ->
            %% C# dictionary Add throws. Do not map that onto
            %% wrong_expected_version. The suite does not hit it.
            error({duplicate_message_id, MessageId});
        false ->
            Version = current_version(Stream) + 1,
            Position = maps:get(next_position, State),
            Stored = store_message(StreamId, Message, Version, Position, Created),
            Stream1 = Stream#{
                current_version => Version,
                current_position => Position,
                messages => stored(Stream) ++ [Stored],
                messages_by_id => ById#{MessageId => Stored}
            },
            State1 = State#{
                all_stream => maps:get(all_stream, State) ++ [Stored],
                next_position => Position + 1
            },
            {Stream1, State1}
    end.

%% Store the message id the caller sent. Do not parse it. Do not
%% rewrite case.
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

put_stream(State, StreamId, Stream, true) ->
    State#{
        streams => maps:put(StreamId, Stream, streams(State)),
        stream_ids => maps:get(stream_ids, State) ++ [StreamId]
    };
put_stream(State, StreamId, Stream, false) ->
    State#{streams => maps:put(StreamId, Stream, streams(State))}.

append_ok(Stream) ->
    {ok, #append_result{
        current_version = current_version(Stream),
        current_position = current_position(Stream)
    }}.

wrong_version(State) ->
    {{error, wrong_expected_version}, State}.

%% AppendEvents always signals, including an empty batch. Nothing is
%% listening. Do not start the notifier to make this real.
signal_appended(_State) ->
    ok.

%% ---------------------------------------------------------------------------
%% Delete stream
%%
%% Public ids that start with `$` are rejected. The metadata id
%% `$$` ++ id is deleted by `delete_one`, which has no `$` guard.
%% That call is nested. A `gen_server:call` from here deadlocks.
%%
%% Missing stream and expected version >= 0: `{error,
%% wrong_expected_version}`. Do not append `$deleted`. Do not delete
%% the metadata stream. The C# throw aborts before that second delete.
%% Return the atom. Do not throw out of `handle_call`.
%%
%% Missing stream and any, no-stream, or empty-stream: no `$deleted`
%% for that id. Then still delete `$$` ++ id with expected version any.
%% A missing metadata stream is the same no-op.
%%
%% Present stream and expected version is not any: compare with
%% `CurrentVersion`, not with the last remaining message's
%% `StreamVersion`. They differ after the last message was deleted.
%% A mismatch does not delete the metadata stream.
%%
%% An empty message list is not a crash. `CurrentVersion` is `-1`.
%% Expected version `-1` matches. Any other non-any expected version
%% is wrong expected version. Do not call `lists:last/1`.
%%
%% A delete that proceeds removes the stream, nulls its id-list slot,
%% and removes its messages from the all-stream. It does not decrement
%% version or position, fill holes, or renumber. Then it appends one
%% `$stream-deleted` message to `$deleted` via `append_internal`.
%% ---------------------------------------------------------------------------

delete_public(State, StreamId, Expected) ->
    guarded_public(StreamId, fun(Id) ->
        delete_user_then_metadata(State, Id, Expected)
    end, State).

delete_user_then_metadata(State, StreamId, Expected) ->
    case delete_one(State, StreamId, Expected) of
        {error, wrong_expected_version} ->
            {{error, wrong_expected_version}, State};
        {ok, State1} ->
            {ok, delete_metadata(State1, StreamId)}
    end.

%% Internal. Expected version any. Does not cascade to `$$` ++ this id.
delete_metadata(State, StreamId) ->
    MetaId = <<"$$", StreamId/binary>>,
    {ok, State1} = delete_one(State, MetaId, ?EXPECTED_VERSION_ANY),
    State1.

delete_one(State, StreamId, Expected) ->
    case maps:find(StreamId, streams(State)) of
        error ->
            missing_stream(State, Expected);
        {ok, Stream} ->
            present_stream(State, StreamId, Stream, Expected)
    end.

missing_stream(_State, Expected) when Expected >= 0 ->
    {error, wrong_expected_version};
missing_stream(State, _Expected) ->
    {ok, State}.

present_stream(State, StreamId, Stream, Expected) ->
    case version_ok(Stream, Expected) of
        true ->
            {ok, remove_and_track(State, StreamId, Stream)};
        false ->
            {error, wrong_expected_version}
    end.

%% Any skips the compare. Every other expected version, including
%% empty-stream, is `CurrentVersion`. Do not read the message list.
version_ok(_Stream, ?EXPECTED_VERSION_ANY) ->
    true;
version_ok(Stream, Expected) ->
    current_version(Stream) =:= Expected.

remove_and_track(State, StreamId, Stream) ->
    State1 = State#{
        streams => maps:remove(StreamId, streams(State)),
        stream_ids => null_stream_id(maps:get(stream_ids, State), StreamId),
        all_stream => remove_messages(maps:get(all_stream, State), stored(Stream))
    },
    %% The stream map is gone, so its message list and id map are gone
    %% with it. CurrentVersion is not decremented: the slot is removed.
    append_stream_deleted(State1, StreamId).

append_stream_deleted(State, StreamId) ->
    Message = #new_stream_message{
        message_id = new_uuid(),
        type = ?STREAM_DELETED_TYPE,
        json_data = stream_deleted_json(StreamId),
        json_metadata = undefined
    },
    {{ok, _}, State1} = append_internal(State, ?DELETED_STREAM_ID, ?EXPECTED_VERSION_ANY, [Message]),
    State1.

%% ---------------------------------------------------------------------------
%% Delete message
%%
%% A public id that starts with `$` is rejected. A miss, stream or
%% message id, returns without appending. The head does not move.
%% A hit removes the message from the stream list, the id map, and the
%% all-stream. `CurrentVersion` and `CurrentPosition` stay. Later
%% versions are not rewritten. Then one `$message-deleted` message is
%% appended to `$deleted` via `append_internal`.
%% ---------------------------------------------------------------------------

delete_message_public(State, StreamId, MessageId) ->
    guarded_public(StreamId, fun(Id) ->
        delete_message_after_guard(State, Id, MessageId)
    end, State).

delete_message_after_guard(State, StreamId, MessageId) ->
    case maps:find(StreamId, streams(State)) of
        error ->
            {ok, State};
        {ok, Stream} ->
            case maps:find(MessageId, by_id(Stream)) of
                error ->
                    {ok, State};
                {ok, Stored} ->
                    {ok, delete_message_hit(State, StreamId, Stream, Stored)}
            end
    end.

delete_message_hit(State, StreamId, Stream, Stored) ->
    MessageId = Stored#stream_message.message_id,
    Stream1 = Stream#{
        messages => [Message || Message <- stored(Stream), Message =/= Stored],
        messages_by_id => maps:remove(MessageId, by_id(Stream))
    },
    State1 = State#{
        streams => maps:put(StreamId, Stream1, streams(State)),
        all_stream => [Message || Message <- maps:get(all_stream, State), Message =/= Stored]
    },
    append_message_deleted(State1, StreamId, MessageId).

append_message_deleted(State, StreamId, MessageId) ->
    Message = #new_stream_message{
        message_id = new_uuid(),
        type = ?MESSAGE_DELETED_TYPE,
        json_data = message_deleted_json(StreamId, MessageId),
        json_metadata = undefined
    },
    {{ok, _}, State1} = append_internal(State, ?DELETED_STREAM_ID, ?EXPECTED_VERSION_ANY, [Message]),
    State1.

%% No spaces. Key order is `StreamId`, then `MessageId`. The stream id
%% and the message id are the strings the caller stored. Do not hash
%% the stream id. Do not parse the message id and reformat it.
stream_deleted_json(StreamId) ->
    <<"{\"StreamId\":", (json_string(StreamId))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (json_string(StreamId))/binary,
      ",\"MessageId\":", (json_string(MessageId))/binary, "}">>.

json_string(Bin) when is_binary(Bin) ->
    Escaped = binary:replace(Bin, <<"\\">>, <<"\\\\">>, [global]),
    Escaped2 = binary:replace(Escaped, <<"\"">>, <<"\\\"">>, [global]),
    <<"\"", Escaped2/binary, "\"">>.

%% C# nulls the id-list slot. It does not compact the list. `undefined`
%% is that null. List-streams is not implemented here.
null_stream_id([StreamId | Rest], StreamId) ->
    [undefined | Rest];
null_stream_id([Other | Rest], StreamId) ->
    [Other | null_stream_id(Rest, StreamId)];
null_stream_id([], _StreamId) ->
    [].

remove_messages(All, Drop) ->
    [Message || Message <- All, not lists:member(Message, Drop)].

%% ---------------------------------------------------------------------------
%% Read stream
%%
%% `start` is a stream version, not a list index. After a hole the
%% list is compacted and the stored versions are not rewritten. A
%% forwards read still returns a message whose version is past the hole.
%%
%% Forwards last version is CurrentVersion. Backwards last version is
%% the last remaining message's version, or -1. Those disagree after
%% a delete of the last message. Keep that disagreement.
%% ---------------------------------------------------------------------------

read_direction(State, StreamId, From, MaxCount, Prefetch, Direction) ->
    case maps:find(StreamId, streams(State)) of
        error ->
            not_found_page(StreamId, From, Direction);
        {ok, Stream} ->
            success_page(self(), StreamId, Stream, From, MaxCount, Prefetch, Direction)
    end.

not_found_page(StreamId, From, Direction) ->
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
        %% C# throws. Do not return another not-found page.
        read_next = fun() -> error({invalid_operation, ?NOT_FOUND_NEXT}) end
    }.

success_page(Pid, StreamId, Stream, From, MaxCount, Prefetch, forward) ->
    Matching = [
        Message
     || #stream_message{stream_version = Version} = Message <- stored(Stream),
        Version >= From
    ],
    Taken = lists:sublist(Matching, MaxCount),
    LastVersion = current_version(Stream),
    Next = next_forward(LastVersion, Taken),
    page(Pid, StreamId, Stream, From, Next, LastVersion, forward, length(Taken) =:= length(Matching), Taken, MaxCount, Prefetch);
success_page(Pid, StreamId, Stream, From, MaxCount, Prefetch, backward) ->
    Stored = stored(Stream),
    Taken = take_backwards(Stored, From, MaxCount),
    LastVersion = last_remaining_version(Stored),
    Next = next_backward(Taken),
    page(Pid, StreamId, Stream, From, Next, LastVersion, backward, Next < 0, Taken, MaxCount, Prefetch).

page(Pid, StreamId, Stream, From, Next, LastVersion, Direction, IsEnd, Taken, MaxCount, Prefetch) ->
    #read_stream_page{
        stream_id = StreamId,
        status = success,
        from_stream_version = From,
        next_stream_version = Next,
        last_stream_version = LastVersion,
        last_stream_position = current_position(Stream),
        direction = Direction,
        is_end = IsEnd,
        messages = [to_message(Pid, StreamId, Message, Prefetch) || Message <- Taken],
        read_next = next_fun(Pid, StreamId, Next, MaxCount, Prefetch, Direction)
    }.

%% Empty stream: last version is -1, so next is 0. An empty page of a
%% non-empty stream is last version + 1. Otherwise the last returned
%% message's version + 1. Do not use -1 for every empty page.
next_forward(-1, _Taken) ->
    0;
next_forward(LastVersion, []) ->
    LastVersion + 1;
next_forward(_LastVersion, Taken) ->
    (lists:last(Taken))#stream_message.stream_version + 1.

%% End starts at the highest version. A number starts at the greatest
%% version less than or equal to it. None is an empty page. Then walk
%% down. Do not use the from-version as an index.
take_backwards(Stored, ?STREAM_VERSION_END, MaxCount) ->
    lists:sublist(lists:reverse(Stored), MaxCount);
take_backwards(Stored, From, MaxCount) ->
    Eligible = [
        Message
     || #stream_message{stream_version = Version} = Message <- Stored,
        Version =< From
    ],
    lists:sublist(lists:reverse(Eligible), MaxCount).

last_remaining_version([]) ->
    ?STREAM_VERSION_END;
last_remaining_version(Stored) ->
    (lists:last(Stored))#stream_message.stream_version.

next_backward([]) ->
    ?STREAM_VERSION_END;
next_backward(Taken) ->
    (lists:last(Taken))#stream_message.stream_version - 1.

next_fun(Pid, StreamId, Next, MaxCount, Prefetch, forward) ->
    fun() ->
        sql_stream_store:read_stream_forwards(
            sql_stream_store:store(?MODULE, Pid),
            StreamId,
            Next,
            MaxCount,
            Prefetch
        )
    end;
next_fun(Pid, StreamId, Next, MaxCount, Prefetch, backward) ->
    fun() ->
        sql_stream_store:read_stream_backwards(
            sql_stream_store:store(?MODULE, Pid),
            StreamId,
            Next,
            MaxCount,
            Prefetch
        )
    end.

%% Prefetch true leaves the JSON on the message. Prefetch false stores
%% a fun. The fun is not called here. Calling it from `handle_call`
%% deadlocks. A missing stream is `undefined`. A missing message id
%% is `<<>>`.
to_message(_Pid, _StreamId, Message, true) ->
    Message#stream_message{get_json_data = undefined};
to_message(Pid, StreamId, Message, false) ->
    MessageId = Message#stream_message.message_id,
    Message#stream_message{
        json_data = undefined,
        get_json_data = fun() ->
            gen_server:call(Pid, {get_json_data, StreamId, MessageId}, ?CALL_TIMEOUT)
        end
    }.

lookup_json(State, StreamId, MessageId) ->
    case maps:find(StreamId, streams(State)) of
        error ->
            undefined;
        {ok, Stream} ->
            case maps:find(MessageId, by_id(Stream)) of
                {ok, #stream_message{json_data = Data}} ->
                    Data;
                error ->
                    <<>>
            end
    end.

%% ---------------------------------------------------------------------------
%% Head position is the last all-stream node, or -1 when that list is
%% empty. Only the root remains means -1. An empty append does not add
%% a node, so the all-stream head stays -1.
%%
%% Stream head position is that stream's CurrentPosition. Stream head
%% version is CurrentVersion. No stream, and an empty stream, are -1.
%% These are not the last remaining message. A later delete of the
%% tail must not move them, and must not be unified with the all-stream
%% head.
%% ---------------------------------------------------------------------------

head_position(#{all_stream := []}) ->
    ?POSITION_END;
head_position(#{all_stream := All}) ->
    (lists:last(All))#stream_message.position.

stream_head_position(State, StreamId) ->
    case maps:find(StreamId, streams(State)) of
        {ok, Stream} ->
            current_position(Stream);
        error ->
            ?POSITION_END
    end.

stream_head_version(State, StreamId) ->
    case maps:find(StreamId, streams(State)) of
        {ok, Stream} ->
            current_version(Stream);
        error ->
            ?STREAM_VERSION_END
    end.

%% ---------------------------------------------------------------------------
%% Read all. No position conversion. No gap wait.
%%
%% The C# argument is named exclusive. The walk includes the first node
%% whose position is greater than or equal to it. Do not skip that
%% message. The root is not a result, even when `from` is -1.
%%
%% Forwards, only the root: empty page, from 0, next 0, before the
%% walk. A read from 5 of an empty store still returns 0 and 0. Do not
%% return the requested position. Otherwise walk while position < from.
%% Past the end: empty page, from and next are the requested position.
%% Then take up to maxCount. From-position is the first returned
%% message, or 0 when that page is empty. Next is the following node's
%% position, or the last returned position + 1 when there is none.
%% Is-end is no following node.
%%
%% Backwards, only the root: the same empty page, before End is
%% converted. Otherwise End becomes the last real position. A number
%% starts at the greatest position less than or equal to it. Do not
%% start at the next newer message when `from` is a hole. No message
%% at or before `from` is an empty page, from 0, next 0. `from` past
%% the head is an empty page of the requested position. Do not start
%% at the head.
%%
%% Is-end is reaching the root, or an empty page. Next is 0 at the
%% end, otherwise the next older real message. Not -1. Position 0 is
%% not the only end: after it is deleted, the end is still 0.
%%
%% A hole is a delete. Return the page. Do not wait 3000 ms. Do not
%% fill the hole. Do not renumber. Do not filter max-age. `read_next`
%% is not called here. The caller runs it after this call returns.
%% ---------------------------------------------------------------------------

read_all_forwards_page(State, From, MaxCount, Prefetch) ->
    Pid = self(),
    case real_messages(State) of
        [] ->
            empty_all_page(Pid, ?POSITION_START, ?POSITION_START, forward, MaxCount, Prefetch);
        Real ->
            read_all_forwards_from(Pid, Real, From, MaxCount, Prefetch)
    end.

read_all_forwards_from(Pid, Real, From, MaxCount, Prefetch) ->
    case drop_before(Real, From) of
        [] ->
            empty_all_page(Pid, From, From, forward, MaxCount, Prefetch);
        Remaining ->
            forwards_page(Pid, Remaining, MaxCount, Prefetch)
    end.

forwards_page(Pid, Remaining, MaxCount, Prefetch) ->
    Taken = lists:sublist(Remaining, MaxCount),
    case Taken of
        [] ->
            Following = hd(Remaining),
            all_page(
                Pid,
                ?POSITION_START,
                Following#stream_message.position,
                false,
                forward,
                MaxCount,
                Prefetch,
                []
            );
        _ ->
            Rest = lists:nthtail(length(Taken), Remaining),
            FromPos = (hd(Taken))#stream_message.position,
            {Next, IsEnd} = forwards_next(Taken, Rest),
            all_page(Pid, FromPos, Next, IsEnd, forward, MaxCount, Prefetch, Taken)
    end.

forwards_next(Taken, []) ->
    {(lists:last(Taken))#stream_message.position + 1, true};
forwards_next(_Taken, [Following | _]) ->
    {Following#stream_message.position, false}.

read_all_backwards_page(State, From, MaxCount, Prefetch) ->
    Pid = self(),
    case real_messages(State) of
        [] ->
            %% Before End is converted. An empty store read from -1 is
            %% still from 0, next 0.
            empty_all_page(Pid, ?POSITION_START, ?POSITION_START, backward, MaxCount, Prefetch);
        Real ->
            read_all_backwards_from(Pid, Real, From, MaxCount, Prefetch)
    end.

read_all_backwards_from(Pid, Real, ?POSITION_END, MaxCount, Prefetch) ->
    Head = (lists:last(Real))#stream_message.position,
    backwards_from_start(Pid, Real, Head, MaxCount, Prefetch);
read_all_backwards_from(Pid, Real, From, MaxCount, Prefetch) ->
    Head = (lists:last(Real))#stream_message.position,
    case From > Head of
        true ->
            %% Past the head. Do not start at the last real message.
            empty_all_page(Pid, From, From, backward, MaxCount, Prefetch);
        false ->
            backwards_from_start(Pid, Real, From, MaxCount, Prefetch)
    end.

%% `Start` is a real position, or a number at or before the head.
%% The page starts at the greatest position less than or equal to it.
%% A hole stays a hole: do not jump forward to the next newer message.
backwards_from_start(Pid, Real, Start, MaxCount, Prefetch) ->
    Eligible = [
        Message
     || #stream_message{position = Position} = Message <- Real,
        Position =< Start
    ],
    %% Oldest first. Reverse so the walk starts at the newest <= Start.
    Reversed = lists:reverse(Eligible),
    Taken = lists:sublist(Reversed, MaxCount),
    case Taken of
        [] ->
            empty_all_page(Pid, ?POSITION_START, ?POSITION_START, backward, MaxCount, Prefetch);
        _ ->
            FromPos = (hd(Taken))#stream_message.position,
            {Next, IsEnd} = backwards_next(Taken, Reversed),
            all_page(Pid, FromPos, Next, IsEnd, backward, MaxCount, Prefetch, Taken)
    end.

%% Reached the root: no older real message. Next is 0, not the root's
%% -1, and not only when the included position is 0.
backwards_next(Taken, Reversed) ->
    case lists:nthtail(length(Taken), Reversed) of
        [] ->
            {?POSITION_START, true};
        [Older | _] ->
            {Older#stream_message.position, false}
    end.

drop_before(Messages, From) ->
    lists:dropwhile(
        fun(#stream_message{position = Position}) -> Position < From end,
        Messages
    ).

%% Position >= 0 drops the root. A real message never has position -1.
%% Do not filter by the root stream id: a caller can append that string.
real_messages(#{all_stream := All}) ->
    [Message || #stream_message{position = Position} = Message <- All, Position >= 0].

empty_all_page(Pid, From, Next, Direction, MaxCount, Prefetch) ->
    all_page(Pid, From, Next, true, Direction, MaxCount, Prefetch, []).

all_page(Pid, From, Next, IsEnd, Direction, MaxCount, Prefetch, Messages) ->
    #read_all_page{
        from_position = From,
        next_position = Next,
        is_end = IsEnd,
        direction = Direction,
        messages = [
            to_message(Pid, Message#stream_message.stream_id, Message, Prefetch)
         || Message <- Messages
        ],
        read_next = all_next(Pid, Next, MaxCount, Prefetch, Direction)
    }.

all_next(Pid, Next, MaxCount, Prefetch, forward) ->
    fun() ->
        sql_stream_store:read_all_forwards(
            sql_stream_store:store(?MODULE, Pid),
            Next,
            MaxCount,
            Prefetch
        )
    end;
all_next(Pid, Next, MaxCount, Prefetch, backward) ->
    fun() ->
        sql_stream_store:read_all_backwards(
            sql_stream_store:store(?MODULE, Pid),
            Next,
            MaxCount,
            Prefetch
        )
    end.

%% ---------------------------------------------------------------------------
%% Guards. Public append, delete stream, and delete message reject a
%% leading `$`. Metadata allows exactly `$deleted`. Internal append
%% does not call these.
%% ---------------------------------------------------------------------------

guarded_public(StreamId, Fun, State) ->
    case reject_public_id(StreamId) of
        ok ->
            Fun(StreamId);
        {error, Reason} ->
            {{error, Reason}, State}
    end.

guarded_metadata(StreamId, Fun, State) ->
    case reject_metadata_id(StreamId) of
        ok ->
            Fun(StreamId);
        {error, Reason} ->
            {{error, Reason}, State}
    end.

reject_public_id(<<$$, _/binary>>) ->
    {error, {badarg, stream_id}};
reject_public_id(Id) when is_binary(Id) ->
    ok;
reject_public_id(_) ->
    {error, {badarg, stream_id}}.

reject_metadata_id(?DELETED_STREAM_ID) ->
    ok;
reject_metadata_id(StreamId) ->
    reject_public_id(StreamId).

streams(#{streams := Streams}) ->
    Streams.

stored(#{messages := Messages}) ->
    Messages.

by_id(#{messages_by_id := ById}) ->
    ById.

current_version(#{current_version := Version}) ->
    Version.

current_position(#{current_position := Position}) ->
    Position.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

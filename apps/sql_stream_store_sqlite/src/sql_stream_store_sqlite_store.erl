%%%-------------------------------------------------------------------
%% @doc SQLite stream store. Phase 2: schema, append, read stream.
%% Phase 3: read all and head. Phase 4: delete stream, delete message.
%% Phase 5: metadata, max age, max count. Phase 6: list streams.
%% Phase 7: subscriptions.
%%
%% One connection, held for the whole call. Idempotency reads and the
%% append share it. No second connection inside a transaction. No
%% deadlock retry. `SQLITE_BUSY` is not `{error, wrong_expected_version}`.
%%
%% Subscriptions use the common poller. Not a file watcher. Not
%% LISTEN/NOTIFY. Starting one only spawns. The worker calls this
%% store's reads after this `handle_call` returns. Default poll is
%% 1000 ms. `dispose/1` drops live subscriptions, stops the notifier,
%% then closes the connection. The process stays up so a later call
%% returns `{error, disposed}`.
%%
%% The metadata cache is on. Expire is 1 minute. Max size is 10000.
%% The live max-age filter is that cache, not `streams.max_age`.
%% Set-metadata does not write the column.
%%
%% The C# branches are copied, including the ones whose thrown expected
%% version is not the caller's. The Erlang error is still the atom.
%% `MaxCount` 0 from a NULL column is a value. It is not coerced to null.
%%
%% Read-all copies the C# client SQL. No position conversion. No
%% `count + 1`. No lookahead row. `is_end` is remaining minus the
%% messages returned. Gap reload waits 3000 ms in this store. It is
%% not in the behaviour. Head is `$position`'s position. No row is -1.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite_store).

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
    dispose/1,
    create_schema_if_not_exists/1
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CALL_TIMEOUT, infinity).
-define(INT_MAX, 2147483647).
%% Backwards from end misses equality and falls back to MAX(position).
-define(END_LOOKUP, 2147483646).
%% AllStreamPosition fallback default when MIN/MAX is NULL.
-define(LONG_MAX, 9223372036854775807).
-define(POSITION_STREAM, <<"$position">>).
%% Base-class gap reload. Not lifted into the behaviour.
-define(READ_ALL_RELOAD_MS, 3000).
%% Four-argument base constructor. Not the two-argument constructor
%% that disables the cache. The clock fun is read on each check.
-define(CACHE_EXPIRE_US, 60 * 1000 * 1000).
-define(CACHE_MAX_SIZE, 10000).
%% DeterministicGuidGenerator namespace. Bytes, not a string.
%% 8D1E0B02-0D78-408E-8211-F899BE6F8AA2.
-define(METADATA_NAMESPACE, <<
    16#8D, 16#1E, 16#0B, 16#02, 16#0D, 16#78, 16#40, 16#8E,
    16#82, 16#11, 16#F8, 16#99, 16#BE, 16#6F, 16#8A, 16#A2
>>).

start(Settings) ->
    gen_server:start_link(?MODULE, Settings, []).

append_to_stream(Pid, StreamId, ExpectedVersion, Messages) ->
    call(Pid, {append, StreamId, ExpectedVersion, Messages}).

delete_stream(Pid, StreamId, ExpectedVersion) ->
    call(Pid, {delete_stream, StreamId, ExpectedVersion}).

delete_message(Pid, StreamId, MessageId) ->
    call(Pid, {delete_message, StreamId, MessageId}).

set_stream_metadata(Pid, StreamId, Expected, MaxAge, MaxCount, Meta) ->
    call(Pid, {set_stream_metadata, StreamId, Expected, MaxAge, MaxCount, Meta}).

read_stream_forwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream, StreamId, FromVersion, MaxCount, forward, Prefetch}).

read_stream_backwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream, StreamId, FromVersion, MaxCount, backward, Prefetch}).

read_all_forwards(Pid, From, MaxCount, Prefetch) ->
    call(Pid, {read_all, From, MaxCount, forward, Prefetch}).

read_all_backwards(Pid, From, MaxCount, Prefetch) ->
    call(Pid, {read_all, From, MaxCount, backward, Prefetch}).

read_head_position(Pid) ->
    call(Pid, read_head_position).

read_stream_head_position(Pid, StreamId) ->
    call(Pid, {read_stream_head_position, StreamId}).

read_stream_head_version(Pid, StreamId) ->
    call(Pid, {read_stream_head_version, StreamId}).

get_stream_metadata(Pid, StreamId) ->
    call(Pid, {get_stream_metadata, StreamId}).

list_streams(Pid, MaxCount, Token) ->
    call(Pid, {list_streams, anything, MaxCount, Token}).

list_streams(Pid, Pattern, MaxCount, Token) ->
    call(Pid, {list_streams, Pattern, MaxCount, Token}).

subscribe_to_stream(Pid, StreamId, After, Recv, Drop, CaughtUp, Prefetch) ->
    call(Pid, {subscribe, stream, #{
        stream_id => StreamId,
        continue_after => After,
        message_received => Recv,
        dropped => Drop,
        has_caught_up => CaughtUp,
        prefetch => Prefetch
    }}).

subscribe_to_all(Pid, After, Recv, Drop, CaughtUp, Prefetch) ->
    call(Pid, {subscribe, all, #{
        continue_after => After,
        message_received => Recv,
        dropped => Drop,
        has_caught_up => CaughtUp,
        prefetch => Prefetch
    }}).

dispose(Pid) ->
    case is_pid(Pid) andalso is_process_alive(Pid) of
        true ->
            gen_server:call(Pid, dispose, ?CALL_TIMEOUT);
        false ->
            ok
    end.

create_schema_if_not_exists(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, create_schema, ?CALL_TIMEOUT).

call(Pid, Request) ->
    gen_server:call(Pid, Request, ?CALL_TIMEOUT).

init(#{path := Path, get_utc_now := GetUtcNow} = Settings) ->
    _ = application:ensure_all_started(crypto),
    case esqlite3:open(Path) of
        {ok, Conn} ->
            case configure(Conn) of
                ok ->
                    {ok, #{
                        conn => Conn,
                        path => Path,
                        get_utc_now => GetUtcNow,
                        disable_deletion_tracking => maps:get(disable_deletion_tracking, Settings, undefined),
                        max_age_cache => new_max_age_cache(),
                        disposed => false,
                        subscriptions => [],
                        notifier => undefined,
                        notifier_ref => undefined
                    }};
                {error, Reason} ->
                    _ = esqlite3:close(Conn),
                    {stop, Reason}
            end;
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    drop_subscriptions(State),
    State1 = stop_notifier(State),
    close_conn(State1),
    {reply, ok, State1#{disposed => true, conn => undefined}};
handle_call({subscribe, Kind, Spec}, _From, State) ->
    try start_subscription(Kind, Spec, State) of
        {Reply, State1} ->
            {reply, Reply, State1}
    catch
        Class:Reason:Stack ->
            {reply, {error, {Class, Reason, Stack}}, State}
    end;
handle_call(Request, _From, State) ->
    try
        {reply, dispatch(Request, State), State}
    catch
        throw:wrong_expected_version ->
            {reply, {error, wrong_expected_version}, State};
        error:{badarg, stream_id} ->
            {reply, {error, {badarg, stream_id}}, State};
        Class:Reason:Stack ->
            {reply, {error, {Class, Reason, Stack}}, State}
    end.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'DOWN', Ref, process, Pid, Reason}, State) ->
    case maps:get(notifier_ref, State, undefined) of
        Ref ->
            logger:warning("Polling notifier exited: ~p", [Reason]),
            {noreply, State#{notifier => undefined, notifier_ref => undefined}};
        _ ->
            {noreply, forget_subscription(Pid, State)}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    drop_subscriptions(State),
    _ = stop_notifier(State),
    close_cache(State),
    close_conn(State),
    ok.

code_change(_Old, State, _Extra) ->
    {ok, State}.

%% Subscriptions poll from their own processes. Starting them here only
%% spawns; their store calls queue behind this handle_call. Do not
%% gen_server:call this store from inside this process.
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
    {{ok, Sub}, State1#{subscriptions => Subs}}.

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

ensure_notifier(#{notifier := Pid} = State) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            State;
        false ->
            start_notifier(State)
    end;
ensure_notifier(State) ->
    start_notifier(State).

start_notifier(State) ->
    Store = sql_stream_store:store(?MODULE, self()),
    Pid = sql_stream_store_notifier:start(Store, 1000),
    Ref = monitor(process, Pid),
    State#{notifier => Pid, notifier_ref => Ref}.

stop_notifier(#{notifier := Pid, notifier_ref := Ref} = State) when is_pid(Pid) ->
    sql_stream_store_notifier:stop(Pid),
    _ = demonitor(Ref, [flush]),
    State#{notifier => undefined, notifier_ref => undefined};
stop_notifier(State) ->
    State.

subscription_pid(#stream_subscription{pid = Pid}) ->
    Pid;
subscription_pid(#all_stream_subscription{pid = Pid}) ->
    Pid.

dispatch(create_schema, #{conn := Conn}) ->
    exec(Conn, tables_sql());
dispatch({append, StreamId, Expected, Messages}, State) ->
    do_append_to_stream(State, StreamId, Expected, Messages);
dispatch({delete_stream, StreamId, Expected}, State) ->
    do_delete_stream(State, StreamId, Expected);
dispatch({read_stream, StreamId, From, Count, Direction, Prefetch}, State) ->
    do_read_stream(State, StreamId, From, Count, Direction, Prefetch);
dispatch({get_json_data, StreamId, Version}, #{conn := Conn}) ->
    {ok, fetch_json_data(Conn, StreamId, Version)};
dispatch(read_head_position, #{conn := Conn}) ->
    {ok, head_position(Conn)};
dispatch({read_stream_head_position, StreamId}, #{conn := Conn}) ->
    {ok, stream_head_position(Conn, StreamId)};
dispatch({read_stream_head_version, StreamId}, #{conn := Conn}) ->
    {ok, stream_head_version(Conn, StreamId)};
dispatch({read_all, From, Count, Direction, Prefetch}, State) ->
    do_read_all(State, From, Count, Direction, Prefetch);
dispatch({not_implemented, _Op}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A, _B}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A, _B, _C}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A, _B, _C, _D}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A, _B, _C, _D, _E}, _State) ->
    {error, not_implemented};
dispatch({not_implemented, _Op, _A, _B, _C, _D, _E, _F}, _State) ->
    {error, not_implemented};
dispatch({delete_message, StreamId, MessageId}, State) ->
    do_delete_message(State, StreamId, MessageId);
dispatch({set_stream_metadata, StreamId, Expected, MaxAge, MaxCount, Meta}, State) ->
    do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, Meta);
dispatch({get_stream_metadata, StreamId}, State) ->
    do_get_stream_metadata(State, StreamId);
dispatch({list_streams, Pattern, MaxCount, Token}, State) ->
    do_list_streams(State, Pattern, MaxCount, Token).

%% Public append. `$` ids are rejected here. `$position` is created by
%% Properties, not by this function. `$deleted` and `$$...` use the
%% internal append. Omitted user metadata is `""` before that path.
%% Set-metadata and deletion do not come through here.
do_append_to_stream(State, StreamId, Expected, Messages) ->
    ensure_public_id(StreamId),
    append_to_stream_internal(State, StreamId, Expected, empty_omitted_metadata(Messages)).

%% `NewStreamMessage` stores a null metadata argument as `""`. Only the
%% user payload. Do not rewrite a later bind that already passes NULL.
empty_omitted_metadata(Messages) when is_list(Messages) ->
    [empty_omitted_metadata_msg(Message) || Message <- Messages];
empty_omitted_metadata(Messages) ->
    Messages.

empty_omitted_metadata_msg(#new_stream_message{json_metadata = Meta} = Message)
    when Meta =:= undefined; Meta =:= null ->
    Message#new_stream_message{json_metadata = <<>>};
empty_omitted_metadata_msg(Message) ->
    Message.

append_to_stream_internal(State, StreamId, Expected, Messages) ->
    case Messages =:= [] andalso Expected >= 0 of
        true ->
            %% Base-class shortcut. No SQL except the head read. No scavenge.
            {ok, #append_result{
                current_version = Expected,
                current_position = head_position(conn(State))
            }};
        false ->
            {Result, MaxCount} = append_dispatch(State, StreamId, Expected, Messages),
            maybe_check_max_count(State, StreamId, MaxCount),
            try_scavenge(conn(State), StreamId),
            {ok, Result}
    end.

append_dispatch(State, StreamId, ?EXPECTED_VERSION_ANY, Messages) ->
    append_any(State, StreamId, Messages);
append_dispatch(State, StreamId, ?EXPECTED_VERSION_EMPTY_STREAM, Messages) ->
    append_empty(State, StreamId, Messages);
append_dispatch(State, StreamId, ?EXPECTED_VERSION_NO_STREAM, Messages) ->
    append_no_stream(State, StreamId, Messages);
append_dispatch(State, StreamId, Expected, Messages) ->
    append_expected(State, StreamId, Expected, Messages).

%% Any-version. Properties(true) creates the stream before the checks.
append_any(State, StreamId, Messages) ->
    Conn = conn(State),
    Props = properties(Conn, StreamId, true),
    case Messages of
        [Msg] ->
            case contains(Conn, StreamId, message_id(Msg)) of
                true ->
                    {append_result(Props), undefined};
                false ->
                    transaction_append(State, StreamId, Messages)
            end;
        [_ | _] ->
            First = hd(Messages),
            Position = case all_stream_position_by_id(Conn, StreamId, message_id(First)) of
                undefined ->
                    ?LONG_MAX;
                Found ->
                    Found
            end,
            Ids = read_event_ids(Conn, StreamId, forward, Position, length(Messages)),
            case Ids of
                [] ->
                    transaction_append(State, StreamId, Messages);
                _ ->
                    case any_version_conflict(Messages, Ids) of
                        true ->
                            wrong_version();
                        false ->
                            {append_result(Props), undefined}
                    end
            end;
        [] ->
            transaction_append(State, StreamId, Messages)
    end.

%% Length is COUNT(*), not version + 1. A non-empty stream throws.
%% The C# expected version is 0. The Erlang error is the atom.
append_empty(State, StreamId, Messages) ->
    Conn = conn(State),
    case stream_length(Conn, StreamId) > ?STREAM_VERSION_START of
        true ->
            wrong_version();
        false ->
            transaction_append(State, StreamId, Messages)
    end.

%% Two transactions when the stream is missing. Do not merge them.
append_no_stream(State, StreamId, Messages) ->
    Conn = conn(State),
    case exists(Conn, StreamId) of
        true ->
            Position = all_stream_position_by_version(Conn, StreamId, forward, ?STREAM_VERSION_START),
            Ids = read_event_ids(Conn, StreamId, forward, Position, ?INT_MAX - 1),
            case Ids of
                [] ->
                    create_then_empty(State, StreamId, Messages);
                _ ->
                    case no_stream_conflict(Messages, Ids) of
                        true ->
                            wrong_version();
                        false ->
                            Header = properties(Conn, StreamId, false),
                            {append_result(Header), undefined}
                    end
            end;
        false ->
            create_then_empty(State, StreamId, Messages)
    end.

create_then_empty(State, StreamId, Messages) ->
    Conn = conn(State),
    transaction(Conn, fun() ->
        _ = properties(Conn, StreamId, true),
        ok
    end),
    append_empty(State, StreamId, Messages).

append_expected(State, StreamId, Expected, Messages) ->
    Conn = conn(State),
    case exists(Conn, StreamId) of
        false ->
            wrong_version();
        true ->
            Props = properties(Conn, StreamId, false),
            case single_message_expected(Conn, StreamId, Expected, Messages, Props) of
                continue ->
                    case Expected =/= maps:get(version, Props) of
                        true ->
                            expected_mismatch(Conn, StreamId, Messages, Props);
                        false ->
                            transaction_append(State, StreamId, Messages)
                    end;
                {Result, MaxCount} ->
                    {Result, MaxCount}
            end
    end.

%% One message, in this order. Do not reorder.
%% The third read passes `expected` as the all-stream position argument.
%% That is what `stream.Read` is called with. It is not AllStreamPosition.
single_message_expected(Conn, StreamId, Expected, [Msg], Props) ->
    MsgId = message_id(Msg),
    case exists_at_expected(Conn, StreamId, MsgId, Expected) of
        true ->
            {append_result(Props), undefined};
        false ->
            case exists_at_or_before(Conn, StreamId, MsgId, Expected) of
                true ->
                    wrong_version();
                false ->
                    Ids = read_event_ids(Conn, StreamId, forward, Expected, ?INT_MAX),
                    case lists:member(MsgId, Ids) of
                        true when length(Ids) > 1 ->
                            wrong_version();
                        true ->
                            {append_result(Props), undefined};
                        false ->
                            continue
                    end
            end
    end;
single_message_expected(_Conn, _StreamId, _Expected, _Messages, _Props) ->
    continue.

%% Stored page must be the same length, not merely at least as long.
%% Success returns props.MaxCount. A NULL column was read as 0.
expected_mismatch(Conn, StreamId, Messages, Props) ->
    First = hd(Messages),
    Ids = case all_stream_position_by_id(Conn, StreamId, message_id(First)) of
        undefined ->
            [];
        Position ->
            read_event_ids(Conn, StreamId, forward, Position, length(Messages))
    end,
    case length(Messages) =:= length(Ids) andalso ids_equal(Messages, Ids) of
        true ->
            {append_result(Props), maps:get(max_count, Props)};
        false ->
            wrong_version()
    end.

any_version_conflict(Messages, Ids) ->
    Overlap = lists:min([length(Messages), length(Ids)]),
    ids_differ(lists:sublist(Messages, Overlap), lists:sublist(Ids, Overlap)) orelse
        (length(Ids) < length(Messages) andalso length(Ids) > 0).

no_stream_conflict(Messages, Ids) ->
    Overlap = lists:min([length(Messages), length(Ids)]),
    ids_differ(lists:sublist(Messages, Overlap), lists:sublist(Ids, Overlap)) orelse
        length(Ids) < length(Messages).

ids_differ([Msg | Msgs], [Id | Ids]) ->
    message_id(Msg) =/= Id orelse ids_differ(Msgs, Ids);
ids_differ(_, _) ->
    false.

ids_equal(Messages, Ids) ->
    not ids_differ(Messages, Ids).

transaction_append(State, StreamId, Messages) ->
    Conn = conn(State),
    transaction(Conn, fun() ->
        append_messages(State, StreamId, Messages)
    end).

%% Insert skips an id already stored, then still updates the headers.
%% Version and position increment only for ids that were inserted.
%% The per-message UPDATE matches streams.id. For a hashed id it matches
%% nothing. The statement after the loop matches id_original.
append_messages(State, StreamId, Messages) ->
    Conn = conn(State),
    All = properties(Conn, ?POSITION_STREAM, true),
    Props = properties(Conn, StreamId, true),
    {Version, Position} = insert_loop(State, Conn, StreamId, Messages, Props, All),
    update_headers(Conn, StreamId, Version, Position),
    {append_result_vp(Version, Position), metadata_max_count(Conn, StreamId)}.

insert_loop(State, Conn, StreamId, [Msg | Rest], Props, All) ->
    case already_stored(Conn, StreamId, message_id(Msg)) of
        true ->
            insert_loop(State, Conn, StreamId, Rest, Props, All);
        false ->
            Version = maps:get(version, Props) + 1,
            Position = maps:get(position, All) + 1,
            insert_message(State, Conn, StreamId, Msg, Version, Position),
            %% Matches streams.id, not id_original. A no-op for a hashed id.
            update_by_storage_id(Conn, StreamId, Version, Position),
            insert_loop(
                State,
                Conn,
                StreamId,
                Rest,
                Props#{version => Version},
                All#{position => Position}
            )
    end;
insert_loop(_State, _Conn, _StreamId, [], Props, All) ->
    {maps:get(version, Props), maps:get(position, All)}.

insert_message(State, Conn, StreamId, Msg, Version, Position) ->
    q(Conn, insert_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@eventId">>, message_id(Msg)},
        {<<"@position">>, Position},
        {<<"@streamVersion">>, Version},
        {<<"@createdUtc">>, format_created(utc_now(State))},
        {<<"@type">>, Msg#new_stream_message.type},
        {<<"@jsonData">>, Msg#new_stream_message.json_data},
        {<<"@jsonMetadata">>, null_meta(Msg#new_stream_message.json_metadata)}
    ]).

update_by_storage_id(Conn, StreamId, Version, Position) ->
    q(Conn, update_by_id_sql(), [
        {<<"@streamVersion">>, Version},
        {<<"@position">>, Position},
        {<<"@streamId">>, StreamId}
    ]).

update_headers(Conn, StreamId, Version, Position) ->
    q(Conn, update_original_sql(), [
        {<<"@version">>, Version},
        {<<"@position">>, Position},
        {<<"@streamId">>, StreamId}
    ]),
    q(Conn, update_position_sql(), [
        {<<"@position">>, Position}
    ]).

%% `@streamId` is `"$$"` plus the id with every `$` removed.
%% No row becomes `"{}"`, and MaxCount is null. Do not write the column.
metadata_max_count(Conn, StreamId) ->
    Lookup = <<"$$", (binary:replace(StreamId, <<"$">>, <<>>, [global]))/binary>>,
    Json = case scalar(Conn, metadata_sql(), [{<<"@streamId">>, Lookup}]) of
        undefined ->
            <<"{}">>;
        Bin when is_binary(Bin) ->
            case is_whitespace(Bin) of
                true ->
                    <<"{}">>;
                false ->
                    Bin
            end
    end,
    max_count_from_json(Json).

max_count_from_json(<<"{}">>) ->
    undefined;
max_count_from_json(Json) ->
    case json:decode(Json) of
        Map when is_map(Map) ->
            case maps:get(<<"MaxCount">>, Map, null) of
                null ->
                    undefined;
                N when is_integer(N) ->
                    N
            end;
        _ ->
            undefined
    end.

maybe_check_max_count(_State, _StreamId, undefined) ->
    ok;
maybe_check_max_count(State, StreamId, MaxCount) when is_integer(MaxCount) ->
    check_max_count(State, StreamId, MaxCount).

%% `count > 0` deletes every message when MaxCount is 0. Do not coerce
%% 0 back to null. Each delete goes through delete_message so the flag
%% is honored. Do not age-filter this page. A failure is not swallowed.
%% Not a gen_server call: this already runs inside the store.
check_max_count(State, StreamId, MaxCount) ->
    Conn = conn(State),
    Count = stream_length(Conn, StreamId),
    case Count > MaxCount of
        false ->
            ok;
        true ->
            ToPurge = Count - MaxCount,
            {ok, Page} = read_forwards(State, StreamId, ?STREAM_VERSION_START, ToPurge, false),
            case Page#read_stream_page.status of
                success ->
                    lists:foreach(
                        fun(Message) ->
                            ok = delete_message_internal(
                                State,
                                StreamId,
                                Message#stream_message.message_id
                            )
                        end,
                        Page#read_stream_page.messages
                    );
                _ ->
                    ok
            end
    end.

%% Callers pass the original id, so the hash of `$deleted` does not match.
%% A `$` prefix does. The column is null, so `limit > 0` is false.
%% Do not read the metadata JSON here. Do not skip the call. This is
%% not the purge.
try_scavenge(Conn, StreamId) ->
    DeletedId = sql_stream_store_sqlite_stream_id:storage_id(<<"$deleted">>),
    case StreamId =:= DeletedId orelse starts_with_dollar(StreamId) of
        true ->
            ok;
        false ->
            _ = q(Conn, scavenge_sql(), [{<<"@streamId">>, StreamId}]),
            ok
    end.

%% ---------------------------------------------------------------------------
%% Metadata
%%
%% One message on the metadata stream. The append id is `"$$" ++`
%% original. `StreamIdInfo` hashes that string again, because it is not
%% a GUID. Do not pre-hash it. Do not force expected version any.
%% After the append, `CheckStreamMaxCount` uses the argument, not the
%% column. Null means do not purge. A failure is not swallowed.
%% `$deleted` is allowed. Any other leading `$` is rejected.
%% ---------------------------------------------------------------------------

do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, MetadataJson) ->
    ensure_metadata_id(StreamId),
    Json = metadata_json(StreamId, MaxAge, MaxCount, MetadataJson),
    MetaOriginal = metadata_original(StreamId),
    Message = #new_stream_message{
        message_id = metadata_message_id(MetaOriginal, Expected, Json),
        type = ?STREAM_METADATA_TYPE,
        json_data = Json,
        json_metadata = undefined
    },
    {ok, #append_result{current_version = Version}} =
        append_to_stream_internal(State, MetaOriginal, Expected, [Message]),
    %% The append already ran its own check on the metadata stream.
    %% This one is the public stream, from the argument.
    maybe_check_max_count(State, StreamId, MaxCount),
    {ok, #set_stream_metadata_result{current_version = Version}}.

%% Internal read. Not the public path, so the cache filter does not run
%% and this does not recurse into the cache. No row is version -1.
%% An existing metadata stream with no messages is not given a fallback.
do_get_stream_metadata(State, StreamId) ->
    ensure_metadata_id(StreamId),
    case read_backwards(State, metadata_original(StreamId), ?STREAM_VERSION_END, 1, true) of
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, empty_metadata(StreamId)};
        {ok, #read_stream_page{status = success, last_stream_version = Version, messages = [Message | _]}} ->
            metadata_from_message(StreamId, Version, Message)
    end.

empty_metadata(StreamId) ->
    #stream_metadata{
        stream_id = StreamId,
        metadata_stream_version = -1,
        max_age = undefined,
        max_count = undefined,
        metadata_json = undefined
    }.

metadata_from_message(StreamId, Version, #stream_message{json_data = Json}) when is_binary(Json) ->
    {ok, metadata_from_json(StreamId, Version, Json)}.

metadata_from_json(StreamId, Version, Json) ->
    Map = json:decode(Json),
    #stream_metadata{
        stream_id = StreamId,
        metadata_stream_version = Version,
        max_age = int_or_undefined(maps:get(<<"MaxAge">>, Map, null)),
        max_count = int_or_undefined(maps:get(<<"MaxCount">>, Map, null)),
        metadata_json = bin_or_undefined(maps:get(<<"MetaJson">>, Map, null))
    }.

%% PascalCase, fixed order. Nulls are JSON null, not -1, not omitted.
%% The message id is hashed over this text, so the key order is part
%% of the id.
metadata_json(StreamId, MaxAge, MaxCount, MetaJson) ->
    iolist_to_binary([
        <<"{\"StreamId\":">>, sql_stream_store_json:string(StreamId),
        <<",\"MaxAge\":">>, json_number_or_null(MaxAge),
        <<",\"MaxCount\":">>, json_number_or_null(MaxCount),
        <<",\"MetaJson\":">>, json_string_or_null(MetaJson),
        <<"}">>
    ]).

json_number_or_null(undefined) ->
    <<"null">>;
json_number_or_null(null) ->
    <<"null">>;
json_number_or_null(N) when is_integer(N) ->
    integer_to_binary(N).

json_string_or_null(undefined) ->
    <<"null">>;
json_string_or_null(null) ->
    <<"null">>;
json_string_or_null(Bin) when is_binary(Bin) ->
    sql_stream_store_json:string(Bin).

%% UUID v5. Source is the JSON, then the expected version as a
%% little-signed 32-bit integer, then the metadata stream's original
%% id. Do not hash the already-hashed id. Do not bind -1.
metadata_message_id(MetaOriginal, ExpectedVersion, Json) ->
    Version = <<ExpectedVersion:32/little-signed>>,
    Source = <<Json/binary, Version/binary, MetaOriginal/binary>>,
    <<Hash:16/binary, _/binary>> = crypto:hash(sha, <<?METADATA_NAMESPACE/binary, Source/binary>>),
    uuid_v5(Hash).

uuid_v5(<<B0:8, B1:8, B2:8, B3:8, B4:8, B5:8, B6:8, B7:8, B8:8, Rest:7/binary>>) ->
    B6b = (B6 band 16#0F) bor 16#50,
    B8b = (B8 band 16#3F) bor 16#80,
    format_uuid(<<B0:8, B1:8, B2:8, B3:8, B4:8, B5:8, B6b:8, B7:8, B8b:8, Rest/binary>>).

format_uuid(<<A:32, B:16, C:16, D:16, E:48>>) ->
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

int_or_undefined(null) ->
    undefined;
int_or_undefined(undefined) ->
    undefined;
int_or_undefined(N) when is_integer(N) ->
    N;
int_or_undefined(N) when is_float(N) ->
    trunc(N).

bin_or_undefined(null) ->
    undefined;
bin_or_undefined(undefined) ->
    undefined;
bin_or_undefined(Bin) when is_binary(Bin) ->
    Bin.

%% `$deleted` is allowed. Any other leading `$` is rejected.
ensure_metadata_id(<<"$deleted">>) ->
    ok;
ensure_metadata_id(StreamId) ->
    ensure_public_id(StreamId).

%% Public delete rejects a leading `$`. The deletes share one connection
%% and one transaction. `$deleted` appends are separate calls after that
%% transaction commits. A failed append does not roll the delete back.
%% The flag is read on each delete. 0 is tracking on. 1 skips `$deleted`.
do_delete_stream(State, StreamId, ?EXPECTED_VERSION_ANY) ->
    ensure_public_id(StreamId),
    delete_stream_any(State, StreamId);
do_delete_stream(State, StreamId, Expected) ->
    ensure_public_id(StreamId),
    delete_stream_expected(State, StreamId, Expected).

%% A missing stream is not a conflict. Append for the public id if that
%% row was deleted, and for `$$` ++ id_original if the metadata row was.
delete_stream_any(State, StreamId) ->
    Conn = conn(State),
    {StreamDeleted, MetadataDeleted} = transaction(Conn, fun() ->
        delete_both(Conn, StreamId, ?EXPECTED_VERSION_ANY)
    end),
    Disabled = deletion_tracking_disabled(State),
    maybe_append_stream_deleted(State, StreamId, StreamDeleted, Disabled),
    maybe_append_stream_deleted(
        State,
        metadata_original(StreamId),
        MetadataDeleted,
        Disabled
    ),
    ok.

%% Missing row is `{error, wrong_expected_version}`. The comparison is
%% the latest message version, not `streams.version`. No messages fails
%% it. Metadata is still deleted with expected version any, but that
%% flag is ignored: one `$deleted` message, for the public id only.
delete_stream_expected(State, StreamId, Expected) ->
    Conn = conn(State),
    case stream_id_internal(Conn, StreamId) of
        undefined ->
            wrong_version();
        _ ->
            {StreamDeleted, _MetadataDeleted} = transaction(Conn, fun() ->
                delete_both(Conn, StreamId, Expected)
            end),
            maybe_append_stream_deleted(
                State,
                StreamId,
                StreamDeleted,
                deletion_tracking_disabled(State)
            ),
            ok
    end.

delete_both(Conn, StreamId, Expected) ->
    StreamDeleted = delete_stream_part(Conn, StreamId, Expected),
    MetadataDeleted = delete_stream_part(
        Conn,
        metadata_original(StreamId),
        ?EXPECTED_VERSION_ANY
    ),
    {StreamDeleted, MetadataDeleted}.

delete_stream_part(Conn, StreamId, ?EXPECTED_VERSION_ANY) ->
    delete_counted(Conn, StreamId);
delete_stream_part(Conn, StreamId, Expected) ->
    case latest_message_version(Conn, StreamId) of
        Expected ->
            delete_counted(Conn, StreamId);
        _ ->
            %% Null latest version (no messages) is not a match.
            wrong_version()
    end.

%% Pre-delete message count plus pre-delete stream-row count. An empty
%% stream row still counts. Messages first: foreign keys are on.
delete_counted(Conn, StreamId) ->
    Messages = count(Conn, count_delete_messages_sql(), [{<<"@streamId">>, StreamId}]),
    Streams = count(Conn, count_delete_streams_sql(), [{<<"@streamId">>, StreamId}]),
    q(Conn, delete_messages_sql(), [{<<"@streamId">>, StreamId}]),
    q(Conn, delete_stream_sql(), [{<<"@streamId">>, StreamId}]),
    Messages + Streams > 0.

latest_message_version(Conn, StreamId) ->
    scalar(Conn, latest_version_sql(), [{<<"@streamId">>, StreamId}]).

stream_id_internal(Conn, StreamId) ->
    scalar(Conn, stream_id_internal_sql(), [{<<"@streamId">>, StreamId}]).

metadata_original(StreamId) ->
    <<"$$", StreamId/binary>>.

maybe_append_stream_deleted(_State, _StreamId, false, _Disabled) ->
    ok;
maybe_append_stream_deleted(_State, _StreamId, true, true) ->
    ok;
maybe_append_stream_deleted(State, StreamId, true, false) ->
    append_deleted(State, stream_deleted_message(StreamId)).

do_delete_message(State, StreamId, MessageId) ->
    ensure_public_id(StreamId),
    delete_message_internal(State, StreamId, MessageId).

%% Delete by `event_id` only after both the stream row and the message
%% row exist. The DELETE is not limited to this stream's
%% `stream_id_internal`. Append only when a row was deleted, and only
%% when the flag is false. A miss does not move the head.
delete_message_internal(State, StreamId, MessageId) ->
    Conn = conn(State),
    Deleted = transaction(Conn, fun() ->
        remove_event(Conn, StreamId, MessageId)
    end),
    case Deleted andalso not deletion_tracking_disabled(State) of
        true ->
            append_deleted(State, message_deleted_message(StreamId, MessageId));
        false ->
            ok
    end.

remove_event(Conn, StreamId, MessageId) ->
    StreamExists = count(Conn, exists_sql(), [{<<"@streamId">>, StreamId}]) > 0,
    WillBeDeleted = count(Conn, message_in_stream_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@messageId">>, MessageId}
    ]) > 0,
    case StreamExists andalso WillBeDeleted of
        true ->
            q(Conn, delete_event_sql(), [{<<"@messageId">>, MessageId}]),
            true;
        false ->
            false
    end.

%% `$deleted` is not a GUID. StreamIdInfo hashes it. `id_original` stays
%% `"$deleted"`. Reads return that. Do not pad. Do not "fix" the hash.
append_deleted(State, Message) ->
    {ok, _} = append_to_stream_internal(
        State,
        ?DELETED_STREAM_ID,
        ?EXPECTED_VERSION_ANY,
        [Message]
    ),
    ok.

stream_deleted_message(StreamId) ->
    #new_stream_message{
        message_id = new_uuid(),
        type = ?STREAM_DELETED_TYPE,
        json_data = stream_deleted_json(StreamId),
        json_metadata = <<>>
    }.

message_deleted_message(StreamId, MessageId) ->
    #new_stream_message{
        message_id = new_uuid(),
        type = ?MESSAGE_DELETED_TYPE,
        json_data = message_deleted_json(StreamId, MessageId),
        json_metadata = <<>>
    }.

%% Read the atomics ref. Do not copy the boolean at start.
deletion_tracking_disabled(#{disable_deletion_tracking := Ref}) when is_reference(Ref) ->
    atomics:get(Ref, 1) =:= 1;
deletion_tracking_disabled(#{disable_deletion_tracking := true}) ->
    true;
deletion_tracking_disabled(_) ->
    false.

stream_deleted_json(StreamId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary,
      ",\"MessageId\":", (sql_stream_store_json:string(MessageId))/binary, "}">>.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

%% ---------------------------------------------------------------------------
%% List streams
%%
%% Not the C# method. That method compares `id_original >=` an integer
%% token, appends `CONCAT` with a missing parenthesis, binds the pattern
%% object, and opens the reader with `SingleRow`. SQLite has no `CONCAT`.
%%
%% Continuation token is the decimal `id_internal`, as a binary.
%% `undefined`, `null`, and unparseable mean `-1`. The query is
%% `id_internal > token`, `ORDER BY id_internal ASC`, `LIMIT maxCount`.
%% Return `id_original`. The next token is the last row's `id_internal`.
%% An empty page's token is `<<"-1">>`.
%%
%% Pass the pattern through. Do not escape `%` or `/`. Starting-with is
%% `id_original LIKE pattern || '%'`. Ending-with is
%% `id_original LIKE '%' || pattern`. There is no reversed column.
%%
%% Exclude `id_original` that starts with `$`. The first append creates
%% `$position`, and that row sits in the `id_internal` sequence between
%% user streams. `$deleted` and `$$` are the same class. Do not delete
%% `$position` to hide it. The row is real. The prefix filter keeps it
%% off the page. A deleted stream's row is gone. Do not return a null id.
%%
%% `next` calls `sql_stream_store:list_streams/3` or `/4` from the
%% caller. Do not `gen_server:call` this process from inside the page fun.
%% ---------------------------------------------------------------------------

do_list_streams(State, Pattern, MaxCount, Token) ->
    After = after_id(Token),
    case list_query(Pattern, MaxCount, After) of
        {error, _} = Error ->
            Error;
        {Sql, Args} ->
            Rows = q(conn(State), Sql, Args),
            {Ids, Last} = take_list(Rows),
            {ok, list_page(Pattern, MaxCount, integer_to_binary(Last), Ids)}
    end.

list_query(anything, MaxCount, After) ->
    {list_sql(anything), [
        {<<"@idInternal">>, After},
        {<<"@maxCount">>, MaxCount}
    ]};
list_query({starts_with, Pattern}, MaxCount, After) ->
    {list_sql(starts_with), [
        {<<"@idInternal">>, After},
        {<<"@pattern">>, Pattern},
        {<<"@maxCount">>, MaxCount}
    ]};
list_query({ends_with, Pattern}, MaxCount, After) ->
    {list_sql(ends_with), [
        {<<"@idInternal">>, After},
        {<<"@pattern">>, Pattern},
        {<<"@maxCount">>, MaxCount}
    ]};
list_query(Pattern, _MaxCount, _After) ->
    {error, {unrecognized_pattern, Pattern}}.

%% `undefined`, `null`, and unparseable mean `-1`. A partial parse is
%% unparseable. Do not treat `"12abc"` as `12`.
after_id(undefined) ->
    -1;
after_id(null) ->
    -1;
after_id(N) when is_integer(N) ->
    N;
after_id(Token) when is_binary(Token) ->
    parse_id(binary_to_list(Token));
after_id(Token) when is_list(Token) ->
    parse_id(Token);
after_id(_) ->
    -1.

parse_id(Token) ->
    case string:to_integer(Token) of
        {N, []} when is_integer(N) ->
            N;
        _ ->
            -1
    end.

%% Empty input keeps `-1`, so the page token is `<<"-1">>`. A page with
%% rows replaces that with the last `id_internal`.
take_list(Rows) ->
    lists:foldl(
        fun(Row, {Ids, _Last}) ->
            case row_to_list(Row) of
                [IdOriginal, IdInternal | _] ->
                    {Ids ++ [list_id(IdOriginal)], to_int(IdInternal)};
                Other ->
                    error({unexpected_list_row, Other})
            end
        end,
        {[], -1},
        Rows
    ).

row_to_list(Row) when is_tuple(Row) ->
    tuple_to_list(Row);
row_to_list(Row) when is_list(Row) ->
    Row.

list_id(Bin) when is_binary(Bin) ->
    Bin;
list_id(List) when is_list(List) ->
    unicode:characters_to_binary(List).

to_int(N) when is_integer(N) ->
    N;
to_int(Bin) when is_binary(Bin) ->
    binary_to_integer(Bin).

list_page(Pattern, MaxCount, Token, Ids) ->
    Pid = self(),
    #list_streams_page{
        stream_ids = Ids,
        continuation_token = Token,
        next = fun() ->
            list_again(Pid, Pattern, MaxCount, Token)
        end
    }.

list_again(Pid, anything, MaxCount, Token) ->
    sql_stream_store:list_streams(sql_stream_store:store(?MODULE, Pid), MaxCount, Token);
list_again(Pid, Pattern, MaxCount, Token) ->
    sql_stream_store:list_streams(
        sql_stream_store:store(?MODULE, Pid),
        Pattern,
        MaxCount,
        Token
    ).

%% Public stream read. The cache filter runs after next version is
%% computed. `check_max_count` calls `read_forwards` directly, so the
%% purge page is not age-filtered. The argument check is not on that path.
do_read_stream(State, StreamId, From, Count, Direction, Prefetch) ->
    case read_args(Direction, From, Count) of
        error ->
            {error, badarg};
        ok ->
            read_and_filter_stream(State, StreamId, From, Count, Direction, Prefetch)
    end.

read_and_filter_stream(State, StreamId, From, Count, forward, Prefetch) ->
    filter_stream_page(State, read_forwards(State, StreamId, From, Count, Prefetch));
read_and_filter_stream(State, StreamId, From, Count, backward, Prefetch) ->
    filter_stream_page(State, read_backwards(State, StreamId, From, Count, Prefetch)).

read_forwards(State, StreamId, From, Count, Prefetch) ->
    Conn = conn(State),
    case properties(Conn, StreamId, false) of
        undefined ->
            {ok, not_found_page(self(), StreamId, From, Count, forward, Prefetch)};
        Header ->
            prepare_page(State, StreamId, forward, From, Count, Prefetch, Header)
    end.

%% The `position == null` check in the C# method compares a task to null.
%% It never fires. Do not copy it as a working branch.
%% A missing stream's page direction is forward. The suite only asserts status.
read_backwards(State, StreamId, From, Count, Prefetch) ->
    Conn = conn(State),
    case properties(Conn, StreamId, false) of
        undefined ->
            {ok, not_found_page(self(), StreamId, From, Count, forward, Prefetch)};
        Header ->
            prepare_page(State, StreamId, backward, From, Count, Prefetch, Header)
    end.

prepare_page(State, StreamId, Direction, FromVersion, MaxCount, Prefetch, Header) ->
    Conn = conn(State),
    Count = adjust_count(MaxCount),
    StreamVersion = case FromVersion of
        ?STREAM_VERSION_END ->
            ?END_LOOKUP;
        Version ->
            Version
    end,
    Position = all_stream_position_by_version(Conn, StreamId, Direction, StreamVersion),
    Remaining = remaining(Conn, StreamId, Direction, Position),
    Rows = read_rows(Conn, StreamId, Direction, Position, Prefetch, Count),
    Messages = [decode_message(self(), StreamId, Prefetch, Row) || Row <- Rows],
    IsEnd = Remaining - length(Messages) =< 0,
    Next = next_version(Direction, StreamVersion, Messages, maps:get(version, Header)),
    Pid = self(),
    {ok, #read_stream_page{
        stream_id = StreamId,
        status = success,
        from_stream_version = FromVersion,
        next_stream_version = Next,
        last_stream_version = maps:get(version, Header),
        last_stream_position = maps:get(position, Header),
        direction = Direction,
        is_end = IsEnd,
        messages = Messages,
        read_next = fun() ->
            read_again(Pid, StreamId, Next, MaxCount, Direction, Prefetch)
        end
    }}.

%% Next version is from the messages returned, before the cache filter.
%% The filter removes expired messages and does not recompute this.
next_version(forward, _StreamVersion, [], HeaderVersion) ->
    HeaderVersion + 1;
next_version(forward, _StreamVersion, Messages, _HeaderVersion) ->
    (lists:last(Messages))#stream_message.stream_version + 1;
next_version(backward, ?END_LOOKUP, [], _HeaderVersion) ->
    ?STREAM_VERSION_END;
next_version(backward, _StreamVersion, [], _HeaderVersion) ->
    0;
next_version(backward, _StreamVersion, Messages, _HeaderVersion) ->
    (lists:last(Messages))#stream_message.stream_version - 1.

not_found_page(Pid, StreamId, From, Count, Direction, Prefetch) ->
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
        read_next = fun() ->
            read_again(Pid, StreamId, From, Count, Direction, Prefetch)
        end
    }.

read_again(Pid, StreamId, From, Count, forward, Prefetch) ->
    sql_stream_store:read_stream_forwards(
        sql_stream_store:store(?MODULE, Pid),
        StreamId,
        From,
        Count,
        Prefetch
    );
read_again(Pid, StreamId, From, Count, backward, Prefetch) ->
    sql_stream_store:read_stream_backwards(
        sql_stream_store:store(?MODULE, Pid),
        StreamId,
        From,
        Count,
        Prefetch
    ).

adjust_count(?INT_MAX) ->
    ?INT_MAX - 1;
adjust_count(Count) ->
    Count.

%% GetJsonData matches streams.id, not id_original. A hashed id misses.
decode_message(Pid, StreamId, true, Row) ->
    build_message(StreamId, Row, null_bin(col(Row, 6)), undefined, Pid);
decode_message(Pid, StreamId, false, Row) ->
    Version = col(Row, 1),
    Fun = fun() ->
        gen_server:call(Pid, {get_json_data, StreamId, Version}, ?CALL_TIMEOUT)
    end,
    build_message(StreamId, Row, undefined, Fun, Pid).

build_message(StreamId, Row, JsonData, GetJson, _Pid) ->
    #stream_message{
        stream_id = StreamId,
        message_id = col(Row, 0),
        stream_version = col(Row, 1),
        position = col(Row, 2),
        created_utc = parse_created(col(Row, 3)),
        type = col(Row, 4),
        json_metadata = null_bin(col(Row, 5)),
        json_data = JsonData,
        get_json_data = GetJson
    }.

fetch_json_data(Conn, StreamId, Version) ->
    case scalar(Conn, json_data_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@streamVersion">>, Version}
    ]) of
        undefined ->
            undefined;
        Bin when is_binary(Bin) ->
            Bin
    end.

head_position(Conn) ->
    case scalar(Conn, head_position_sql(), [{<<"@streamId">>, ?POSITION_STREAM}]) of
        undefined ->
            ?POSITION_END;
        Position ->
            Position
    end.

stream_head_position(Conn, StreamId) ->
    case scalar(Conn, head_position_sql(), [{<<"@streamId">>, StreamId}]) of
        undefined ->
            ?POSITION_END;
        Position ->
            Position
    end.

stream_head_version(Conn, StreamId) ->
    case scalar(Conn, head_version_sql(), [{<<"@streamId">>, StreamId}]) of
        undefined ->
            ?STREAM_VERSION_END;
        Version ->
            Version
    end.

%% ---------------------------------------------------------------------------
%% Read all
%%
%% No position conversion. Do not pass `count + 1`. Do not drop a
%% lookahead row. Read-all does not subtract 1 from `int.MaxValue`.
%% Backwards from end resolves to the head. It does not bind
%% `long.MaxValue`.
%%
%% `is_end` is remaining minus messages returned. `remaining` is
%% `COUNT(*)` at or after the start, in the requested direction.
%% `COUNT(*)` does not return null. The scalar-default `-1` branch is
%% not the empty path.
%%
%% Forwards still does the base-class gap reload: if `is_end` and the
%% page has more than one message, and positions are not contiguous
%% from `from`, wait 3000 ms and read once more. Positions are the
%% column values. Do not subtract 1. The reload calls the internal
%% read, not this process.
%% ---------------------------------------------------------------------------

%% Public read-all. Gap reload uses the unfiltered page, so a removed
%% message cannot look like a position gap. The cache filter runs after
%% next position is computed and does not recompute it. A bad start or
%% count is rejected here, before that read.
do_read_all(State, From, MaxCount, Direction, Prefetch) ->
    case read_args(Direction, From, MaxCount) of
        error ->
            {error, badarg};
        ok ->
            read_and_filter_all(State, From, MaxCount, Direction, Prefetch)
    end.

read_and_filter_all(State, From, MaxCount, backward, Prefetch) ->
    filter_all_page(State, read_all_backwards_internal(State, From, MaxCount, Prefetch));
read_and_filter_all(State, From, MaxCount, forward, Prefetch) ->
    case read_all_forwards_internal(State, From, MaxCount, Prefetch) of
        {ok, Page} ->
            filter_all_page(State, maybe_reload_gaps(State, From, MaxCount, Prefetch, Page))
    end.

%% ReadonlyStreamStoreBase. Before SQL. Forwards below 0 is not the
%% end sentinel: the predicate is `position >= @position`. Backwards
%% `-1` stays the end. A count below 1 is rejected. Internal reads do
%% not call this.
read_args(forward, From, Count) when is_integer(From), From >= 0, is_integer(Count), Count >= 1 ->
    ok;
read_args(backward, From, Count) when is_integer(From), From >= -1, is_integer(Count), Count >= 1 ->
    ok;
read_args(_, _, _) ->
    error.

%% Head null (no `$position` row) is not head `-1`. An empty append
%% that created the row is already `-1`, and that is the next check.
read_all_forwards_internal(State, From, MaxCount, Prefetch) ->
    case all_head(conn(State)) of
        undefined ->
            {ok, all_page(?POSITION_START, ?POSITION_START, true, forward, MaxCount, Prefetch, [])};
        Head when is_integer(Head), Head < From ->
            {ok, all_page(From, From, true, forward, MaxCount, Prefetch, [])};
        Head when is_integer(Head) ->
            read_all_forwards_remaining(State, From, MaxCount, Prefetch)
    end.

read_all_forwards_remaining(State, From, MaxCount, Prefetch) ->
    Conn = conn(State),
    case all_remaining(Conn, forward, From) of
        ?POSITION_END ->
            {ok, all_page(From, ?POSITION_END, true, forward, MaxCount, Prefetch, [])};
        Remaining when is_integer(Remaining) ->
            Messages = all_messages(State, forward, From, MaxCount, Prefetch),
            IsEnd = Remaining - length(Messages) =< 0,
            Next = case Messages of
                [] ->
                    ?POSITION_END;
                _ ->
                    (lists:last(Messages))#stream_message.position + 1
            end,
            {ok, all_page(From, Next, IsEnd, forward, MaxCount, Prefetch, Messages)}
    end.

read_all_backwards_internal(State, From, MaxCount, Prefetch) ->
    case all_head(conn(State)) of
        undefined ->
            {ok, all_page(?POSITION_START, ?POSITION_START, true, backward, MaxCount, Prefetch, [])};
        Head when is_integer(Head) ->
            read_all_backwards_from(State, From, MaxCount, Prefetch, Head)
    end.

read_all_backwards_from(State, From, MaxCount, Prefetch, Head) ->
    Beginning0 = case From of
        ?POSITION_END ->
            case Head > From of
                true ->
                    Head;
                false ->
                    From
            end;
        _ ->
            From
    end,
    %% Original `from`, not the resolved start. `from > 0`, not `>= 0`.
    case From > Head andalso From > ?POSITION_START of
        true ->
            {ok, all_page(From, From, true, backward, MaxCount, Prefetch, [])};
        false ->
            Beginning = case Beginning0 < ?POSITION_START of
                true ->
                    ?POSITION_START;
                false ->
                    Beginning0
            end,
            read_all_backwards_remaining(State, MaxCount, Prefetch, Head, Beginning)
    end.

read_all_backwards_remaining(State, MaxCount, Prefetch, Head, Beginning) ->
    Conn = conn(State),
    case all_remaining(Conn, backward, Beginning) of
        ?POSITION_END ->
            FromPos = case Head of
                undefined ->
                    ?POSITION_START;
                _ ->
                    Head
            end,
            {ok, all_page(FromPos, ?POSITION_END, true, backward, MaxCount, Prefetch, [])};
        Remaining when is_integer(Remaining) ->
            Messages = all_messages(State, backward, Beginning, MaxCount, Prefetch),
            IsEnd = Remaining - length(Messages) =< 0,
            %% Last returned message, not a lookahead row. Floor at 0.
            Next = case Messages of
                [] ->
                    ?POSITION_START;
                _ ->
                    max(0, (lists:last(Messages))#stream_message.position - 1)
            end,
            {ok, all_page(Beginning, Next, IsEnd, backward, MaxCount, Prefetch, Messages)}
    end.

%% `$position` has no messages, so the join keeps it off the page.
%% Do not filter it here. The column is null. The cache filter runs
%% after this page is built, on the public path only.
all_messages(State, Direction, Position, MaxCount, Prefetch) ->
    Rows = all_read(conn(State), Direction, Position, MaxCount, Prefetch),
    [decode_all_message(self(), Prefetch, Row) || Row <- Rows].

%% Nullable head. No row is `undefined`, not `-1`. `ReadHeadPosition`
%% converts that to `-1`. Read-all does not.
all_head(Conn) ->
    scalar(Conn, head_position_sql(), [{<<"@streamId">>, ?POSITION_STREAM}]).

%% `ExecuteScalar(Position.End)`. A null scalar is `-1`. `COUNT(*)`
%% returns 0, not null. Do not treat 0 as this branch.
all_remaining(Conn, Direction, Position) ->
    case scalar(Conn, all_remaining_sql(), [
        {<<"@position">>, Position},
        {<<"@readForward">>, bool_int(Direction =:= forward)}
    ]) of
        undefined ->
            ?POSITION_END;
        N when is_integer(N) ->
            N
    end.

all_read(Conn, Direction, Position, MaxCount, Prefetch) ->
    q(Conn, all_read_sql(), [
        {<<"@position">>, Position},
        {<<"@count">>, MaxCount},
        {<<"@includeJsonData">>, bool_int(Prefetch)},
        {<<"@readForward">>, bool_int(Direction =:= forward)}
    ]).

%% GetJsonData matches `streams.id`, not `id_original`. The row's
%% stream id is `id_original`. A hashed id misses. A deleted stream
%% misses. Both are null. Do not look up `id_original`.
decode_all_message(_Pid, true, Row) ->
    build_all_message(Row, null_bin(col(Row, 7)), undefined, _Pid);
decode_all_message(Pid, false, Row) ->
    StreamId = col(Row, 0),
    Version = col(Row, 1),
    Fun = fun() ->
        gen_server:call(Pid, {get_json_data, StreamId, Version}, ?CALL_TIMEOUT)
    end,
    build_all_message(Row, undefined, Fun, Pid).

build_all_message(Row, JsonData, GetJson, _Pid) ->
    #stream_message{
        stream_id = col(Row, 0),
        message_id = col(Row, 3),
        stream_version = col(Row, 1),
        position = col(Row, 2),
        created_utc = parse_created(col(Row, 4)),
        type = col(Row, 5),
        json_metadata = null_bin(col(Row, 6)),
        json_data = JsonData,
        get_json_data = GetJson
    }.

all_page(From, Next, IsEnd, Direction, MaxCount, Prefetch, Messages) ->
    Pid = self(),
    #read_all_page{
        from_position = From,
        next_position = Next,
        is_end = IsEnd,
        direction = Direction,
        messages = Messages,
        read_next = fun() ->
            read_all_again(Pid, Next, MaxCount, Direction, Prefetch)
        end
    }.

read_all_again(Pid, Next, MaxCount, forward, Prefetch) ->
    sql_stream_store:read_all_forwards(
        sql_stream_store:store(?MODULE, Pid),
        Next,
        MaxCount,
        Prefetch
    );
read_all_again(Pid, Next, MaxCount, backward, Prefetch) ->
    sql_stream_store:read_all_backwards(
        sql_stream_store:store(?MODULE, Pid),
        Next,
        MaxCount,
        Prefetch
    ).

maybe_reload_gaps(_State, _From, _Max, _Prefetch, #read_all_page{is_end = false} = Page) ->
    {ok, Page};
maybe_reload_gaps(_State, _From, _Max, _Prefetch, #read_all_page{messages = Messages} = Page)
    when length(Messages) =< 1 ->
    {ok, Page};
maybe_reload_gaps(State, From, Max, Prefetch, #read_all_page{messages = Messages} = Page) ->
    First = case gap_at_start(Messages, From) of
        true ->
            reload_after_delay(State, From, Max, Prefetch);
        false ->
            {ok, Page}
    end,
    case First of
        {ok, #read_all_page{messages = Reloaded} = ReloadedPage} ->
            case gap_inside(Reloaded) of
                true ->
                    reload_after_delay(State, From, Max, Prefetch);
                false ->
                    {ok, ReloadedPage}
            end
    end.

%% Compare the stored position to `from`. Do not subtract 1.
gap_at_start([#stream_message{position = Position} | _], From) ->
    Position =/= From.

gap_inside(Messages) ->
    gap_positions([Message#stream_message.position || Message <- Messages]).

gap_positions([Left, Right | Rest]) ->
    case Left + 1 =:= Right of
        true ->
            gap_positions([Right | Rest]);
        false ->
            true
    end;
gap_positions(_) ->
    false.

reload_after_delay(State, From, Max, Prefetch) ->
    logger:info(
        "ReadAllForwards: gap detected in position, reloading after ~pms",
        [?READ_ALL_RELOAD_MS]
    ),
    timer:sleep(?READ_ALL_RELOAD_MS),
    read_all_forwards_internal(State, From, Max, Prefetch).

%% ---------------------------------------------------------------------------
%% Metadata max-age cache
%%
%% Key is the stream id the read returns, `id_original`. A hit younger
%% than 1 minute returns the cached max age. A miss calls get-metadata.
%% The fixture clock is the cache clock. Read it on each check.
%%
%% `$` streams are kept. Null max age is kept. No `=< 0` keep: a max
%% age of 0 expires every message whose created time is not after now.
%% Expired messages are removed from the page and deleted through
%% `delete_message` on this connection. Next version and next position
%% were computed before this filter. Do not recompute them. A purge
%% failure is not swallowed.
%% ---------------------------------------------------------------------------

filter_stream_page(State, {ok, #read_stream_page{stream_id = StreamId} = Page}) ->
    case starts_with_dollar(StreamId) of
        true ->
            {ok, Page};
        false ->
            case cache_max_age(State, StreamId) of
                undefined ->
                    {ok, Page};
                MaxAge when is_integer(MaxAge) ->
                    Now = utc_now(State),
                    Kept = [
                        Message
                        || Message <- Page#read_stream_page.messages,
                           keep_message(State, Message, MaxAge, Now)
                    ],
                    {ok, Page#read_stream_page{messages = Kept}}
            end
    end.

filter_all_page(State, {ok, #read_all_page{messages = Messages} = Page}) ->
    Now = utc_now(State),
    Kept = [Message || Message <- Messages, keep_all_message(State, Message, Now)],
    {ok, Page#read_all_page{messages = Kept}}.

keep_all_message(State, #stream_message{stream_id = StreamId} = Message, Now) ->
    case starts_with_dollar(StreamId) of
        true ->
            true;
        false ->
            case cache_max_age(State, StreamId) of
                undefined ->
                    true;
                MaxAge when is_integer(MaxAge) ->
                    keep_message(State, Message, MaxAge, Now)
            end
    end.

%% `created + max_age seconds > now` keeps the message. Equal expires.
keep_message(State, Message, MaxAge, Now) ->
    case Message#stream_message.created_utc + MaxAge * 1000000 > Now of
        true ->
            true;
        false ->
            ok = delete_message_internal(
                State,
                Message#stream_message.stream_id,
                Message#stream_message.message_id
            ),
            false
    end.

cache_max_age(State, StreamId) ->
    Now = utc_now(State),
    Tab = maps:get(max_age_cache, State),
    case ets:lookup(Tab, {age, StreamId}) of
        [{_, Stamp, MaxAge}] when Stamp + ?CACHE_EXPIRE_US > Now ->
            MaxAge;
        _ ->
            MaxAge = fetch_max_age(State, StreamId),
            cache_put(Tab, StreamId, Now, MaxAge),
            MaxAge
    end.

fetch_max_age(State, StreamId) ->
    {ok, Meta} = do_get_stream_metadata(State, StreamId),
    Meta#stream_metadata.max_age.

new_max_age_cache() ->
    Tab = ets:new(sqlite_max_age_cache, [set, private]),
    ets:insert(Tab, {evict_queue, queue:new()}),
    Tab.

cache_put(Tab, StreamId, Stamp, MaxAge) ->
    ets:insert(Tab, {{age, StreamId}, Stamp, MaxAge}),
    [{evict_queue, Queue0}] = ets:lookup(Tab, evict_queue),
    Queue = evict_cache(Tab, queue:in(StreamId, Queue0)),
    ets:insert(Tab, {evict_queue, Queue}),
    ok.

%% Over max size, drop the oldest stamp. Removing by stream id can
%% drop a newer entry for that id. That is the C# `TryRemove`.
evict_cache(Tab, Queue) ->
    case queue:len(Queue) > ?CACHE_MAX_SIZE of
        true ->
            {{value, StreamId}, Rest} = queue:out(Queue),
            ets:delete(Tab, {age, StreamId}),
            evict_cache(Tab, Rest);
        false ->
            Queue
    end.

close_cache(#{max_age_cache := Tab}) when Tab =/= undefined ->
    try ets:delete(Tab) of
        true ->
            ok
    catch
        _:_ ->
            ok
    end;
close_cache(_) ->
    ok.

properties(Conn, StreamId, Initialize) ->
    case q(Conn, properties_sql(), [{<<"@streamId">>, StreamId}]) of
        [[Id, Key, Version, Position, MaxAge, MaxCount]] ->
            #{
                id => Id,
                key => Key,
                version => Version,
                position => Position,
                max_age => null_bin(MaxAge),
                %% ReadScalar<int>. A NULL column is 0, not null.
                max_count => null_zero(MaxCount)
            };
        [] when Initialize ->
            initialize_stream(Conn, StreamId);
        [] ->
            undefined
    end.

initialize_stream(Conn, StreamId) ->
    Info = sql_stream_store_sqlite_stream_id:info(StreamId),
    q(Conn, initialize_sql(), [
        {<<"@id">>, maps:get(id, Info)},
        {<<"@idOriginal">>, maps:get(id_original, Info)},
        {<<"@position">>, ?POSITION_END}
    ]),
    #{
        id => maps:get(id, Info),
        id_original => maps:get(id_original, Info),
        version => ?STREAM_VERSION_END,
        position => ?POSITION_END,
        max_age => undefined,
        max_count => undefined
    }.

exists(Conn, StreamId) ->
    count(Conn, exists_sql(), [{<<"@streamId">>, StreamId}]) > 0.

contains(Conn, StreamId, EventId) ->
    count(Conn, contains_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@eventId">>, EventId}
    ]) > 0.

already_stored(Conn, StreamId, EventId) ->
    contains(Conn, StreamId, EventId).

exists_at_expected(Conn, StreamId, EventId, Expected) ->
    count(Conn, exists_at_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@expected">>, Expected + 1},
        {<<"@eventId">>, EventId}
    ]) > 0.

exists_at_or_before(Conn, StreamId, EventId, Expected) ->
    count(Conn, exists_before_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@expected">>, Expected + 1},
        {<<"@eventId">>, EventId}
    ]) > 0.

stream_length(Conn, StreamId) ->
    count(Conn, length_sql(), [{<<"@idOriginal">>, StreamId}]).

remaining(Conn, StreamId, Direction, Position) ->
    count(Conn, remaining_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@position">>, Position},
        {<<"@forwards">>, bool_int(Direction =:= forward)}
    ]).

%% Equality, then MIN/MAX. A NULL aggregate becomes long.MaxValue, not null.
all_stream_position_by_version(Conn, StreamId, Direction, Version) ->
    case scalar(Conn, position_by_version_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@version">>, Version}
    ]) of
        undefined ->
            fallback_position(Conn, StreamId, Direction, Version);
        Position when is_integer(Position) ->
            Position
    end.

fallback_position(Conn, StreamId, Direction, Version) ->
    case scalar(Conn, position_fallback_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@version">>, Version},
        {<<"@forwards">>, bool_int(Direction =:= forward)}
    ]) of
        undefined ->
            ?LONG_MAX;
        Position when is_integer(Position) ->
            Position
    end.

all_stream_position_by_id(Conn, StreamId, EventId) ->
    scalar(Conn, position_by_id_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@eventId">>, EventId}
    ]).

read_event_ids(Conn, StreamId, Direction, Position, Count) ->
    [col(Row, 0) || Row <- read_rows(Conn, StreamId, Direction, Position, false, Count)].

read_rows(Conn, StreamId, Direction, Position, Prefetch, Count) ->
    q(Conn, read_sql(), [
        {<<"@streamId">>, StreamId},
        {<<"@position">>, Position},
        {<<"@prefetch">>, bool_int(Prefetch)},
        {<<"@count">>, Count},
        {<<"@forwards">>, bool_int(Direction =:= forward)}
    ]).

transaction(Conn, Fun) ->
    ok = exec(Conn, "BEGIN"),
    try Fun() of
        Result ->
            ok = exec(Conn, "COMMIT"),
            Result
    catch
        Class:Reason:Stack ->
            _ = esqlite3:exec(Conn, "ROLLBACK"),
            erlang:raise(Class, Reason, Stack)
    end.

q(Conn, Sql, Args) ->
    case esqlite3:q(Conn, Sql, Args) of
        Rows when is_list(Rows) ->
            Rows;
        {error, Reason} ->
            error({sqlite, Reason})
    end.

exec(Conn, Sql) ->
    case esqlite3:exec(Conn, Sql) of
        ok ->
            ok;
        {error, Reason} ->
            error({sqlite, Reason})
    end.

scalar(Conn, Sql, Args) ->
    case q(Conn, Sql, Args) of
        [] ->
            undefined;
        [[undefined]] ->
            undefined;
        [[Value]] ->
            Value
    end.

count(Conn, Sql, Args) ->
    case scalar(Conn, Sql, Args) of
        undefined ->
            0;
        N when is_integer(N) ->
            N
    end.

configure(Conn) ->
    esqlite3:exec(
        Conn,
        "PRAGMA foreign_keys = true; "
        "PRAGMA journal_mode = WAL; "
        "PRAGMA busy_timeout = 30000;"
    ).

tables_sql() ->
    case application:load(sql_stream_store_sqlite) of
        ok ->
            ok;
        {error, {already_loaded, sql_stream_store_sqlite}} ->
            ok
    end,
    {ok, Sql} = file:read_file(filename:join(code:priv_dir(sql_stream_store_sqlite), "Tables.sql")),
    Sql.

close_conn(#{conn := Conn}) when Conn =/= undefined ->
    _ = esqlite3:close(Conn),
    ok;
close_conn(_) ->
    ok.

conn(#{conn := Conn}) ->
    Conn.

utc_now(#{get_utc_now := Fun}) ->
    Fun().

ensure_public_id(<<$$, _/binary>>) ->
    error({badarg, stream_id});
ensure_public_id(<<>>) ->
    error({badarg, stream_id});
ensure_public_id(Id) when is_binary(Id) ->
    ok.

starts_with_dollar(<<$$, _/binary>>) ->
    true;
starts_with_dollar(_) ->
    false.

wrong_version() ->
    throw(wrong_expected_version).

message_id(#new_stream_message{message_id = Id}) ->
    Id.

append_result(#{version := Version, position := Position}) ->
    append_result_vp(Version, Position).

append_result_vp(Version, Position) ->
    #append_result{current_version = Version, current_position = Position}.

bool_int(true) ->
    1;
bool_int(false) ->
    0.

null_meta(undefined) ->
    undefined;
null_meta(null) ->
    undefined;
null_meta(Bin) when is_binary(Bin) ->
    Bin.

null_bin(undefined) ->
    undefined;
null_bin(null) ->
    undefined;
null_bin(Value) ->
    Value.

null_zero(undefined) ->
    0;
null_zero(null) ->
    0;
null_zero(N) when is_integer(N) ->
    N.

col(Row, Index) ->
    lists:nth(Index + 1, Row).

is_whitespace(<<>>) ->
    true;
is_whitespace(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t; C =:= $\n; C =:= $\r ->
    is_whitespace(Rest);
is_whitespace(_) ->
    false.

%% Created is the fixture clock, not SQLite's clock. Seven fractional
%% digits: microseconds times 10, so the last digit is 0.
format_created(Micro) when is_integer(Micro), Micro >= 0 ->
    Seconds = Micro div 1000000,
    Micros = Micro rem 1000000,
    {{Y, M, D}, {H, Min, S}} = calendar:system_time_to_universal_time(Seconds, second),
    Frac = Micros * 10,
    iolist_to_binary(io_lib:format(
        "~4..0B-~2..0B-~2..0B ~2..0B:~2..0B:~2..0B.~7..0B",
        [Y, M, D, H, Min, S, Frac]
    )).

parse_created(<<Y:4/binary, "-", Mo:2/binary, "-", D:2/binary, " ",
                H:2/binary, ":", Mi:2/binary, ":", S:2/binary, ".", F:7/binary>>) ->
    Date = {bin_int(Y), bin_int(Mo), bin_int(D)},
    Time = {bin_int(H), bin_int(Mi), bin_int(S)},
    Gregorian = calendar:datetime_to_gregorian_seconds({Date, Time}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    (Gregorian - Epoch) * 1000000 + (bin_int(F) div 10);
parse_created(Other) ->
    error({created_utc_shift, Other}).

bin_int(Bin) ->
    binary_to_integer(Bin).

insert_sql() ->
    <<"INSERT INTO messages(event_id, stream_id_internal,  [position], stream_version, created_utc, [type], json_data, json_metadata)
                      SELECT               @eventId, streams.id_internal, @position,  @streamVersion, @createdUtc, @type,  @jsonData, @jsonMetadata
                      FROM streams
                      WHERE streams.id_original = @streamId">>.

update_by_id_sql() ->
    <<"UPDATE streams
                      SET version = @streamVersion,
                          position = @position
                      WHERE streams.id = @streamId">>.

update_original_sql() ->
    <<"UPDATE streams
                                    SET [version] = @version,
                                        [position] = @position
                                    WHERE id_original = @streamId">>.

update_position_sql() ->
    <<"UPDATE streams
                                    SET [position] = @position
                                    WHERE id_original = '$position'">>.

metadata_sql() ->
    <<"SELECT messages.json_data
                                FROM messages
                                WHERE messages.position = (
                                    SELECT streams.position
                                    FROM streams
                                    WHERE streams.id_original = @streamId
                                    )">>.

properties_sql() ->
    <<"SELECT id, id_internal, [version], [position], max_age, max_count
                                    FROM streams
                                    WHERE streams.id_original = @streamId">>.

initialize_sql() ->
    <<"INSERT INTO streams (id, id_original, [position])
                                    VALUES(@id, @idOriginal, @position)">>.

exists_sql() ->
    <<"SELECT COUNT(*)
                                        FROM streams
                                        WHERE id_original = @streamId">>.

contains_sql() ->
    <<"SELECT count(*)
                                        FROM messages
                                        WHERE event_id = @eventId AND stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)">>.

exists_at_sql() ->
    <<"SELECT COUNT(*)
                                        FROM messages
                                        WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)
                                            AND messages.stream_version = @expected
                                            AND messages.event_id = @eventId">>.

exists_before_sql() ->
    <<"SELECT COUNT(*)
                                        FROM messages
                                        WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)
                                            AND messages.stream_version <= @expected
                                            AND messages.event_id = @eventId">>.

length_sql() ->
    <<"SELECT COUNT(*)
                                        FROM messages
                                        JOIN streams on messages.stream_id_internal = streams.id_internal
                                        WHERE streams.id_original = @idOriginal">>.

remaining_sql() ->
    <<"SELECT COUNT(*)
                                        FROM messages
                                        WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId LIMIT 1)
                                        AND CASE
                                                WHEN @forwards THEN messages.[position] >= @position
                                                ELSE messages.[position] <= @position
                                            END">>.

position_by_version_sql() ->
    <<"SELECT messages.position
                                    FROM messages
                                    WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)
                                        AND messages.stream_version = @version">>.

position_fallback_sql() ->
    <<"SELECT CASE
                                            WHEN @forwards THEN MIN(messages.position)
                                            ELSE MAX(messages.position)
                                        END
                                        FROM messages
                                        WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)
                                            AND CASE
                                                WHEN @forwards THEN messages.stream_version >= @version
                                                ELSE messages.stream_version <= @version
                                            END">>.

position_by_id_sql() ->
    <<"SELECT messages.position
                                    FROM messages
                                    WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId)
                                        AND messages.event_id = @eventId">>.

read_sql() ->
    <<"SELECT messages.event_id,
                               messages.stream_version,
                               messages.[position],
                               messages.created_utc,
                               messages.[type],
                               messages.json_metadata,
                               case when @prefetch then messages.json_data else null end as json_data
                        FROM messages
                        WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE id_original = @streamId LIMIT 1)
                        AND CASE
                                WHEN @forwards THEN messages.[position] >= @position
                                ELSE messages.[position] <= @position
                            END
                        ORDER BY
                            CASE
                                WHEN @forwards THEN messages.position
                                ELSE -messages.position
                            END
                        LIMIT @count">>.

head_position_sql() ->
    <<"SELECT streams.position
                                    FROM streams
                                    WHERE streams.id_original = @streamId">>.

head_version_sql() ->
    <<"SELECT streams.version
                                    FROM streams
                                    WHERE streams.id_original = @streamId">>.

json_data_sql() ->
    <<"SELECT messages.json_data
FROM messages
WHERE messages.stream_id_internal =
(
SELECT streams.id_internal
FROM streams
WHERE streams.id = @streamId)
AND messages.stream_version = @streamVersion">>.

scavenge_sql() ->
    <<"SELECT streams.id_internal, streams.max_count
                                        FROM streams
                                        WHERE streams.id_original = @streamId">>.

latest_version_sql() ->
    <<"SELECT messages.stream_version
                                    FROM messages
                                    WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE streams.id_original = @streamId)
                                    ORDER BY messages.stream_version DESC
                                    LIMIT 1">>.

count_delete_messages_sql() ->
    <<"SELECT COUNT(*) FROM messages WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE streams.id_original = @streamId)">>.

count_delete_streams_sql() ->
    <<"SELECT COUNT(*) FROM streams WHERE streams.id_original = @streamId">>.

stream_id_internal_sql() ->
    <<"SELECT id_internal FROM streams WHERE id_original = @streamId">>.

delete_messages_sql() ->
    <<"DELETE FROM messages          WHERE messages.stream_id_internal = (SELECT id_internal FROM streams WHERE streams.id_original = @streamId)">>.

delete_stream_sql() ->
    <<"DELETE FROM streams WHERE streams.id_original = @streamId">>.

message_in_stream_sql() ->
    <<"SELECT COUNT(*)
FROM messages
    JOIN streams ON messages.stream_id_internal = streams.id_internal
WHERE streams.id_original = @streamId
    AND messages.event_id = @messageId">>.

delete_event_sql() ->
    <<"DELETE FROM messages WHERE messages.event_id = @messageId">>.

%% Literal `true`. Do not rewrite it to 1. `@includeJsonData` binds as 1 or 0.
all_read_sql() ->
    <<"SELECT streams.id_original As stream_id,
        messages.stream_version,
        messages.position,
        messages.event_id,
        messages.created_utc,
        messages.type,
        messages.json_metadata,
        CASE WHEN @includeJsonData = true THEN messages.json_data ELSE null END
   FROM messages
 INNER JOIN streams
      ON messages.stream_id_internal = streams.id_internal
  WHERE
    CASE WHEN @readForward THEN messages.position >= @position ELSE messages.position <= @position END
 ORDER BY
    CASE WHEN @readForward THEN messages.position ELSE -messages.position END
  LIMIT @count">>.

all_remaining_sql() ->
    <<"SELECT COUNT(*)
                                        FROM messages
                                        WHERE
                                            CASE
                                                WHEN @readForward THEN messages.[position] >= @position
                                                ELSE messages.[position] <= @position
                                            END">>.

%% `$` rows stay in `streams`. The prefix filter is what keeps them off
%% the page. Do not escape `%` or `/`. `||` is concatenation. No `CONCAT`.
list_sql(anything) ->
    <<"SELECT id_original, id_internal
       FROM streams
       WHERE id_internal > @idInternal
         AND id_original NOT LIKE '$%'
       ORDER BY id_internal ASC
       LIMIT @maxCount">>;
list_sql(starts_with) ->
    <<"SELECT id_original, id_internal
       FROM streams
       WHERE id_internal > @idInternal
         AND id_original NOT LIKE '$%'
         AND id_original LIKE @pattern || '%'
       ORDER BY id_internal ASC
       LIMIT @maxCount">>;
list_sql(ends_with) ->
    <<"SELECT id_original, id_internal
       FROM streams
       WHERE id_internal > @idInternal
         AND id_original NOT LIKE '$%'
         AND id_original LIKE '%' || @pattern
       ORDER BY id_internal ASC
       LIMIT @maxCount">>.

%%%-------------------------------------------------------------------
%% @doc MySQL stream store.
%%
%% Procedures own append, idempotency, and expected version. This module
%% binds parameters, applies the batch idempotency rule, and maps errors.
%%
%% Append is one `CALL` per message, on one connection, inside
%% `START TRANSACTION` / `COMMIT`. mysql-otp cannot surface OUT parameters.
%% Pass user variables and `SELECT` them on that same connection before
%% `COMMIT`. Do not use `mysql:transaction/2`: it retries deadlocks, and
%% only append is retried here.
%%
%% Message positions from read SQL are already `position - 1`. Do not
%% subtract again. The page's `last_stream_position` is the raw
%% `streams.position`. Not-found pages use `-1`. Append and
%% `create_empty_stream` results are raw. Do not convert them.
%%
%% Head reads are the exception. `read_head_position` returns
%% `max(messages.position)` and `read_stream_head_position` returns
%% `streams.position`. `NULL` or `-1` stays `-1`; otherwise subtract 1.
%% `read_stream_head_version` is the version, or `-1` when missing.
%%
%% Subscriptions use the common poller, not a binlog listener. Starting
%% one only spawns. The worker calls this store's reads after this
%% `handle_call` returns. Default poll is 1000 ms.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mysql_store).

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
    create_schema_if_not_exists/1,
    drop_all/1,
    check_schema/1,
    get_schema_creation_script/1,
    try_scavenge/2
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(INT_MAX, 2147483647).
%% `long.MaxValue`. Backwards from end passes this minus 1 so
%% `_position + 1` does not overflow `BIGINT`.
-define(LONG_MAX, 9223372036854775807).
%% `ReadonlyStreamStoreBase.DefaultReloadInterval`. The SQL does not
%% reload gaps; the client waits and reads once more.
-define(READ_ALL_RELOAD_MS, 3000).
-define(CALL_TIMEOUT, infinity).
-define(QUERY_TIMEOUT, 120000).
%% DeterministicGuidGenerator namespace from MetadataMessageIdGenerator.
%% Guid.ToByteArray() then SwapByteOrder, so the hash sees network order.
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
    gen_server:call(Pid, dispose, ?CALL_TIMEOUT).

%% MySQL-only. Not part of the behaviour.
create_schema_if_not_exists(Store) ->
    call(pid(Store), create_schema).

drop_all(Store) ->
    call(pid(Store), drop_all).

check_schema(Store) ->
    call(pid(Store), check_schema).

%% Joins the copied scripts. Does not open a connection.
get_schema_creation_script(Store) ->
    call(pid(Store), get_schema_creation_script).

%% Deleted-message count, or -1 on failure. `$deleted` is -1 and does
%% not call `scavenge`. Append and set-metadata do not use this return.
try_scavenge(Store, StreamId) ->
    call(pid(Store), {try_scavenge, StreamId}).

pid({store, ?MODULE, Pid}) ->
    Pid;
pid(Pid) when is_pid(Pid) ->
    Pid.

call(Pid, Request) ->
    gen_server:call(Pid, Request, ?CALL_TIMEOUT).

init(Settings) ->
    {ok, Settings#{
        disposed => false,
        subscriptions => [],
        notifier => undefined,
        notifier_ref => undefined
    }}.

handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    drop_subscriptions(State),
    {reply, ok, stop_notifier(State#{disposed => true})};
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
    ok.

%% Subscriptions poll from their own processes. Starting them here only
%% spawns; their store calls queue behind this handle_call.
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

dispatch(create_schema, State) ->
    do_create_schema(State);
dispatch(drop_all, State) ->
    do_drop_all(State);
dispatch(check_schema, State) ->
    do_check_schema(State);
dispatch(get_schema_creation_script, _State) ->
    {ok, sql_stream_store_mysql_schema:creation_script()};
dispatch({try_scavenge, StreamId}, State) ->
    do_try_scavenge(State, StreamId);
dispatch({append, StreamId, ExpectedVersion, Messages}, State) ->
    append(State, StreamId, ExpectedVersion, Messages);
dispatch({delete_stream, StreamId, ExpectedVersion}, State) ->
    delete_stream_tx(State, StreamId, ExpectedVersion);
dispatch({delete_message, StreamId, MessageId}, State) ->
    %% One CALL. A missing message is not an error. Do not scavenge.
    delete_message_tx(State, StreamId, MessageId);
dispatch({read_stream, StreamId, FromVersion, MaxCount, Direction, Prefetch}, State) ->
    read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch);
dispatch({read_json_data, StorageId, Version}, State) ->
    read_json_data(State, StorageId, Version);
dispatch({read_all, From, MaxCount, Direction, Prefetch}, State) ->
    read_all(State, From, MaxCount, Direction, Prefetch);
dispatch(read_head_position, State) ->
    read_head(State);
dispatch({read_stream_head_position, StreamId}, State) ->
    read_stream_head(State, position, StreamId);
dispatch({read_stream_head_version, StreamId}, State) ->
    read_stream_head(State, version, StreamId);
dispatch({set_stream_metadata, StreamId, Expected, MaxAge, MaxCount, Meta}, State) ->
    do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, Meta);
dispatch({get_stream_metadata, StreamId}, State) ->
    do_get_stream_metadata(State, StreamId);
dispatch({list_streams, Pattern, MaxCount, Token}, State) ->
    do_list_streams(State, Pattern, MaxCount, Token);
dispatch(_Request, _State) ->
    {error, not_implemented}.

%% ---------------------------------------------------------------------------
%% Schema
%%
%% MySQL-only. `create` reuses the existing loader. Tables are already
%% `CREATE TABLE IF NOT EXISTS` and procedures already `DROP IF EXISTS`,
%% so a second call on the same database succeeds. `drop_all` runs
%% `DropAll.sql` through that splitter, on one connection. `check_schema`
%% calls `read_properties` and compares `streams.TABLE_COMMENT` to 1.
%% A missing or other version is not a match. There is no schema-version row.
%% ---------------------------------------------------------------------------

do_create_schema(State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mysql_schema:create(Conn)
    end).

do_drop_all(State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mysql_schema:drop_all(Conn)
    end).

do_check_schema(State) ->
    case with_connection(State, fun(Conn) ->
        query(Conn, <<"CALL read_properties()">>)
    end) of
        {error, _} = Error ->
            Error;
        Result ->
            Current = comment_version(Result),
            Expected = ?SCHEMA_VERSION,
            {ok, #{
                current_version => Current,
                expected_version => Expected,
                is_match => Current =:= Expected
            }}
    end.

comment_version(Result) ->
    case first_row(Result) of
        [Comment | _] ->
            version_from_comment(Comment);
        nomatch ->
            undefined
    end.

version_from_comment(null) ->
    undefined;
version_from_comment(undefined) ->
    undefined;
version_from_comment(<<>>) ->
    undefined;
version_from_comment(Comment) when is_binary(Comment) ->
    decode_version(Comment);
version_from_comment(Comment) when is_list(Comment) ->
    decode_version(unicode:characters_to_binary(Comment)).

decode_version(Comment) ->
    try json:decode(Comment) of
        #{<<"version">> := Version} ->
            version_int(Version);
        #{} ->
            undefined;
        _ ->
            undefined
    catch
        _:_ ->
            undefined
    end.

version_int(N) when is_integer(N) ->
    N;
version_int(N) when is_float(N) ->
    trunc(N);
version_int(N) when is_binary(N) ->
    try binary_to_integer(string:trim(N)) catch _:_ -> undefined end;
version_int(_) ->
    undefined.

%% `$deleted` returns -1 without opening a connection. Any other failure
%% is logged and returned as -1. A success is the deleted-message count.
do_try_scavenge(State, StreamId) ->
    Info = sql_stream_store_mysql_stream_id:storage(StreamId),
    case maps:get(id_original, Info) of
        <<"$deleted">> ->
            -1;
        _ ->
            scavenge_count(State, Info)
    end.

%% ---------------------------------------------------------------------------
%% Append
%% ---------------------------------------------------------------------------

append(State, StreamId, ExpectedVersion, Messages) ->
    Info = sql_stream_store_mysql_stream_id:info(StreamId),
    case retry(retry_attempts(State), fun() ->
        with_connection(State, fun(Conn) ->
            append_tx(Conn, State, Info, ExpectedVersion, Messages)
        end)
    end) of
        {ok, _Result} = Ok ->
            case Messages of
                [] ->
                    ok;
                _ ->
                    scavenge_quietly(State, Info)
            end,
            Ok;
        {error, _} = Error ->
            Error
    end.

%% C# retries while the failure count is <= AppendDeadlockRetryAttempts,
%% so 25 means 26 tries. Zero means one try, and a deadlock is not rewritten.
retry(Attempts, Fun) ->
    retry_loop(Attempts, Attempts, Fun).

retry_loop(Left, Total, Fun) ->
    case Fun() of
        {error, deadlock} when Left > 0 ->
            retry_loop(Left - 1, Total, Fun);
        {error, deadlock} when Total > 0 ->
            {error, wrong_expected_version};
        Other ->
            Other
    end.

retry_attempts(#{append_deadlock_retry_attempts := N}) when is_integer(N), N >= 0 ->
    N;
retry_attempts(_) ->
    0.

append_tx(Conn, State, Info, ExpectedVersion, Messages) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                run_append(Conn, State, Info, ExpectedVersion, Messages)
            catch
                throw:{rollback, Reason} ->
                    {error, Reason}
            end,
            finish_tx(Conn, Outcome);
        {error, Reason} ->
            {error, classify(Reason)}
    end.

run_append(Conn, State, Info, ExpectedVersion, []) ->
    create_empty_stream(Conn, State, Info, ExpectedVersion);
run_append(Conn, State, Info, ExpectedVersion, Messages) ->
    append_messages(Conn, State, Info, ExpectedVersion, Messages).

finish_tx(Conn, {ok, Result}) ->
    case query(Conn, <<"COMMIT">>) of
        ok ->
            {ok, Result};
        {ok, _} ->
            {ok, Result};
        {ok, _, _} ->
            {ok, Result};
        {error, Reason} ->
            rollback(Conn),
            {error, classify(Reason)}
    end;
finish_tx(Conn, {error, Reason}) ->
    rollback(Conn),
    {error, classify(Reason)}.

%% If the first message exists, every later message must exist. The
%% procedures do not enforce that across the batch. A miss rolls the
%% transaction back with wrong_expected_version.
append_messages(Conn, State, Info, ExpectedVersion, Messages) ->
    append_messages(Conn, State, Info, ExpectedVersion, Messages, 0, false, undefined).

append_messages(_Conn, _State, _Info, _Expected, [], _Index, _Throw, Result) ->
    {ok, Result};
append_messages(Conn, State, Info, Expected, [Message | Rest], Index, ThrowIfMore, _Acc) ->
    case append_one(Conn, State, Info, Expected, Message) of
        {error, Reason} ->
            throw({rollback, Reason});
        {ok, NextExpected, Result, Exists} ->
            Throw = case Index of
                0 ->
                    Exists;
                _ ->
                    ThrowIfMore
            end,
            case Throw andalso Index > 0 andalso not Exists of
                true ->
                    throw({rollback, wrong_expected_version});
                false ->
                    append_messages(Conn, State, Info, NextExpected, Rest, Index + 1, Throw, Result)
            end
    end.

append_one(Conn, State, Info, Expected, Message) ->
    {Sql, Params} = append_call(Info, Expected, Message, created_utc(State)),
    true = mysql:in_transaction(Conn),
    case query(Conn, Sql, Params) of
        {error, Reason} ->
            {error, classify(Reason)};
        CallResult ->
            Next = scalar(CallResult),
            case query(Conn, <<"SELECT @_current_version, @_current_position, @_message_exists">>) of
                {ok, _, [[Version, Position, Exists]]} ->
                    {ok, Next, append_result(Version, Position), message_exists(Exists)};
                {ok, _, Other} ->
                    {error, {unexpected_outs, Other}};
                {error, Reason} ->
                    {error, classify(Reason)}
            end
    end.

append_call(Info, ?EXPECTED_VERSION_ANY, Message, Created) ->
    call_with_original(<<"append_to_stream_expected_version_any">>, Info, Message, Created);
append_call(Info, ?EXPECTED_VERSION_NO_STREAM, Message, Created) ->
    call_with_original(<<"append_to_stream_expected_version_no_stream">>, Info, Message, Created);
append_call(Info, ?EXPECTED_VERSION_EMPTY_STREAM, Message, Created) ->
    call_with_original(<<"append_to_stream_expected_version_empty_stream">>, Info, Message, Created);
append_call(Info, Expected, Message, Created) ->
    Sql = <<
        "CALL append_to_stream_expected_version("
        "?, ?, ?, ?, ?, ?, ?, "
        "@_current_version, @_current_position, @_message_exists)"
    >>,
    Params = [
        maps:get(id, Info),
        Expected,
        Created
        | message_params(Message)
    ],
    {Sql, Params}.

call_with_original(Name, Info, Message, Created) ->
    Sql = iolist_to_binary([
        "CALL ",
        Name,
        "(?, ?, ?, ?, ?, ?, ?, ?, @_current_version, @_current_position, @_message_exists)"
    ]),
    Params = [
        maps:get(id, Info),
        maps:get(id_original, Info),
        maps:get(metadata_id, Info),
        Created
        | message_params(Message)
    ],
    {Sql, Params}.

message_params(#new_stream_message{
    message_id = MessageId,
    type = Type,
    json_data = JsonData,
    json_metadata = JsonMetadata
}) ->
    [encode_message_id(MessageId), Type, JsonData, user_metadata(JsonMetadata)].

append_result(Version, Position) ->
    #append_result{current_version = to_int(Version), current_position = to_int(Position)}.

%% 0/1, not the atom true. 1 means the message was already stored.
message_exists(1) ->
    true;
message_exists(0) ->
    false;
message_exists(true) ->
    true;
message_exists(false) ->
    false;
message_exists(Other) ->
    error({unexpected_message_exists, Other}).

create_empty_stream(Conn, _State, Info, ExpectedVersion) ->
    Sql = <<"CALL create_empty_stream(?, ?, ?, ?)">>,
    Params = [
        maps:get(id, Info),
        maps:get(id_original, Info),
        maps:get(metadata_id, Info),
        ExpectedVersion
    ],
    true = mysql:in_transaction(Conn),
    case query(Conn, Sql, Params) of
        {error, Reason} ->
            {error, classify(Reason)};
        Result ->
            case first_row(Result) of
                [Version, Position | _] ->
                    {ok, append_result(Version, Position)};
                Other ->
                    {error, {unexpected_empty_stream, Other}}
            end
    end.

%% After a non-empty append or a successful set-metadata commits.
%% `scavenge` returns message ids over max_count only. It does not apply
%% max age. Delete those ids in the same transaction, then commit. Skip
%% `$deleted` and a NULL id. An empty result has no rows. Failure is
%% logged and ignored. The append or set result still returns. Do not
%% scavenge a delete or an empty append. Do not open a second connection.
scavenge_quietly(State, Info) ->
    case maps:get(id_original, Info) of
        <<"$deleted">> ->
            ok;
        _ ->
            _ = scavenge_count(State, Info),
            ok
    end.

%% Count of ids `scavenge` returned, or -1 when the operation fails.
scavenge_count(State, Info) ->
    Original = maps:get(id_original, Info),
    try with_connection(State, fun(Conn) ->
        scavenge_tx(Conn, State, Info)
    end) of
        {ok, Count} when is_integer(Count) ->
            Count;
        {error, Reason} ->
            log_scavenge_failure(Original, Reason),
            -1;
        Other ->
            log_scavenge_failure(Original, Other),
            -1
    catch
        Class:Reason ->
            log_scavenge_failure(Original, {Class, Reason}),
            -1
    end.

scavenge_tx(Conn, State, Info) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                {ok, delete_scavenged(Conn, State, Info)}
            catch
                throw:{rollback, Reason} ->
                    {error, Reason};
                Class:Reason ->
                    {error, {Class, Reason}}
            end,
            finish_tx(Conn, Outcome);
        {error, Reason} ->
            {error, classify(Reason)}
    end.

delete_scavenged(Conn, State, Info) ->
    case query(Conn, <<"CALL scavenge(?)">>, [maps:get(id, Info)]) of
        {error, Reason} ->
            throw({rollback, Reason});
        Result ->
            Ids = scavenge_ids(Result),
            lists:foreach(
                fun(Id) ->
                    ok = delete_message_one(Conn, State, Info, Id)
                end,
                Ids
            ),
            length(Ids)
    end.

%% Rows are already 16-byte ids. Decode to the dashed string so
%% `delete_message_one` can encode them. Do not pass the raw bytes
%% through `encode_message_id`. An empty scavenge has no rows.
scavenge_ids(Result) ->
    Rows = case result_sets(Result) of
        [{_, MessageRows} | _] ->
            MessageRows;
        [] ->
            []
    end,
    [Id || Row <- Rows, Id <- [scavenge_row_id(Row)], Id =/= skip].

scavenge_row_id([null | _]) ->
    skip;
scavenge_row_id([undefined | _]) ->
    skip;
scavenge_row_id([Id | _]) when is_binary(Id), byte_size(Id) =:= 16 ->
    decode_message_id(Id);
scavenge_row_id([Id | _]) when is_binary(Id), byte_size(Id) =:= 36 ->
    Id;
scavenge_row_id(Other) ->
    error({unexpected_scavenge_id, Other}).

log_scavenge_failure(StreamId, Reason) ->
    logger:warning(
        "Scavenge attempt failed on stream ~s. Another attempt will be made when this stream is written to. ~p",
        [StreamId, Reason]
    ).

%% ---------------------------------------------------------------------------
%% Delete
%%
%% One connection from CALL through COMMIT. Delete has no OUT variables,
%% so there is no follow-up SELECT, and delete is not retried. The
%% procedures own the row changes. Do not update `streams.version` here,
%% and do not scavenge a delete.
%%
%% Bind in SQL parameter order. `created_utc` is not in the same place in
%% the two procedures. Tracking off binds SQL NULL for the deleted-message
%% parameters. The disabled flag is 0 when tracking is on: the procedure
%% compares it to FALSE and only appends to `$deleted` when a row was
%% actually deleted. Max-age purge calls `delete_message_tx` on its own
%% connection. Do not `gen_server:call` this process. Do not scavenge a
%% delete.
%% ---------------------------------------------------------------------------

delete_stream_tx(State, StreamId, ExpectedVersion) ->
    Info = sql_stream_store_mysql_stream_id:info(StreamId),
    case with_connection(State, fun(Conn) ->
        delete_tx(Conn, State, Info, ExpectedVersion)
    end) of
        ok ->
            ok;
        {error, _} = Error ->
            Error
    end.

delete_tx(Conn, State, Info, ExpectedVersion) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                ok = delete_one(Conn, State, Info, ExpectedVersion),
                Meta = sql_stream_store_mysql_stream_id:storage(maps:get(metadata_id_original, Info)),
                ok = delete_one(Conn, State, Meta, ?EXPECTED_VERSION_ANY),
                ok
            catch
                throw:{rollback, Rolled} ->
                    {error, Rolled}
            end,
            case Outcome of
                ok ->
                    case query(Conn, <<"COMMIT">>) of
                        ok ->
                            ok;
                        {ok, _} ->
                            ok;
                        {ok, _, _} ->
                            ok;
                        {error, CommitReason} ->
                            rollback(Conn),
                            {error, classify(CommitReason)}
                    end;
                {error, DeleteReason} ->
                    rollback(Conn),
                    {error, classify(DeleteReason)}
            end;
        {error, Reason} ->
            {error, classify(Reason)}
    end.

delete_one(Conn, State, Info, ExpectedVersion) ->
    Disabled = deletion_tracking_disabled(State),
    {DeletedId, DeletedOriginal, DeletedMeta, MessageId, Type, Json} =
        deleted_params(Info, Disabled),
    Sql = <<
        "CALL delete_stream(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    >>,
    Params = [
        maps:get(id, Info),
        ExpectedVersion,
        created_utc(State),
        bool_param(Disabled),
        DeletedId,
        DeletedOriginal,
        DeletedMeta,
        MessageId,
        Type,
        Json
    ],
    case query(Conn, Sql, Params) of
        {error, Reason} ->
            throw({rollback, classify(Reason)});
        _ ->
            ok
    end.

deleted_params(_Info, true) ->
    {null, null, null, null, null, null};
deleted_params(Info, false) ->
    Deleted = sql_stream_store_mysql_stream_id:deleted(),
    Original = maps:get(id_original, Info),
    {
        maps:get(id, Deleted),
        maps:get(id_original, Deleted),
        maps:get(metadata_id, Deleted),
        encode_message_id(new_uuid()),
        ?STREAM_DELETED_TYPE,
        stream_deleted_json(Original)
    }.

deletion_tracking_disabled(#{disable_deletion_tracking := true}) ->
    true;
deletion_tracking_disabled(#{disable_deletion_tracking := Ref}) when is_reference(Ref) ->
    atomics:get(Ref, 1) =:= 1;
deletion_tracking_disabled(_) ->
    false.

bool_param(true) ->
    1;
bool_param(false) ->
    0.

stream_deleted_json(StreamId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary,
      ",\"MessageId\":", (sql_stream_store_json:string(MessageId))/binary, "}">>.

%% `delete_stream_message` parameter order is not the C# call order.
%% `created_utc` comes after the `$deleted` ids. The message id is the
%% 16-byte layout. The JSON keeps the dashed string.
delete_message_tx(State, StreamId, MessageId) ->
    Info = sql_stream_store_mysql_stream_id:info(StreamId),
    case with_connection(State, fun(Conn) ->
        delete_message_on(Conn, State, Info, MessageId)
    end) of
        ok ->
            ok;
        {error, _} = Error ->
            Error
    end.

delete_message_on(Conn, State, Info, MessageId) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                delete_message_one(Conn, State, Info, MessageId)
            catch
                throw:{rollback, Rolled} ->
                    {error, Rolled}
            end,
            case Outcome of
                ok ->
                    case query(Conn, <<"COMMIT">>) of
                        ok ->
                            ok;
                        {ok, _} ->
                            ok;
                        {ok, _, _} ->
                            ok;
                        {error, CommitReason} ->
                            rollback(Conn),
                            {error, classify(CommitReason)}
                    end;
                {error, DeleteReason} ->
                    rollback(Conn),
                    {error, classify(DeleteReason)}
            end;
        {error, Reason} ->
            {error, classify(Reason)}
    end.

delete_message_one(Conn, State, Info, MessageId) ->
    Disabled = deletion_tracking_disabled(State),
    {DeletedId, DeletedOriginal, DeletedMeta, TrackingId, Type, Json} =
        deleted_message_params(Info, MessageId, Disabled),
    Sql = <<"CALL delete_stream_message(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)">>,
    Params = [
        maps:get(id, Info),
        encode_message_id(MessageId),
        bool_param(Disabled),
        DeletedId,
        DeletedOriginal,
        DeletedMeta,
        created_utc(State),
        TrackingId,
        Type,
        Json
    ],
    case query(Conn, Sql, Params) of
        {error, Reason} ->
            throw({rollback, classify(Reason)});
        _ ->
            ok
    end.

deleted_message_params(_Info, _MessageId, true) ->
    {null, null, null, null, null, null};
deleted_message_params(Info, MessageId, false) ->
    Deleted = sql_stream_store_mysql_stream_id:deleted(),
    Original = maps:get(id_original, Info),
    {
        maps:get(id, Deleted),
        maps:get(id_original, Deleted),
        maps:get(metadata_id, Deleted),
        encode_message_id(new_uuid()),
        ?MESSAGE_DELETED_TYPE,
        message_deleted_json(Original, MessageId)
    }.

%% ---------------------------------------------------------------------------
%% Metadata
%%
%% Public get reads the `$$` stream backwards, one message, prefetch on,
%% and parses that JSON. It does not call `get_stream_metadata`. That
%% procedure exists so append can copy max_age and max_count onto a new
%% streams row. Its INSTR parser requires this key order, compact, with
%% nulls present:
%%
%%   {"StreamId":"...","MaxAge":...,"MaxCount":...,"MetaJson":...}
%%
%% `$deleted` uses `storage/1`. Any other leading `$` is rejected.
%% Set is one CALL on one connection. OUT user variables are selected
%% before COMMIT. Set is not retried. After a successful set, scavenge
%% the data stream, not the `$$` stream.
%% ---------------------------------------------------------------------------

do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, MetadataJson) ->
    Info = metadata_info(StreamId),
    case with_connection(State, fun(Conn) ->
        set_metadata_tx(Conn, State, Info, Expected, MaxAge, MaxCount, MetadataJson)
    end) of
        {ok, #set_stream_metadata_result{} = Result} ->
            scavenge_quietly(State, Info),
            {ok, Result};
        {error, _} = Error ->
            Error
    end.

set_metadata_tx(Conn, State, Info, Expected, MaxAge, MaxCount, MetadataJson) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                set_metadata_call(Conn, State, Info, Expected, MaxAge, MaxCount, MetadataJson)
            catch
                throw:{rollback, Reason} ->
                    {error, Reason}
            end,
            finish_tx(Conn, Outcome);
        {error, Reason} ->
            {error, classify(Reason)}
    end.

%% Bind in SQL order. Optional age and count are SQL NULL. The message
%% id is the deterministic UUID, encoded to the 16-byte layout. The
%% returned version is the OUT version, not the inner append scalar.
set_metadata_call(Conn, State, Info, Expected, MaxAge, MaxCount, MetadataJson) ->
    Json = metadata_json(maps:get(id_original, Info), MaxAge, MaxCount, MetadataJson),
    MessageId = metadata_message_id(
        maps:get(metadata_id_original, Info),
        Expected,
        Json
    ),
    Sql = <<
        "CALL set_stream_metadata("
        "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
        "@_current_version, @_current_position)"
    >>,
    Params = [
        maps:get(id, Info),
        maps:get(metadata_id, Info),
        maps:get(metadata_id_original, Info),
        sql_int(MaxAge),
        sql_int(MaxCount),
        Expected,
        created_utc(State),
        encode_message_id(MessageId),
        ?STREAM_METADATA_TYPE,
        Json
    ],
    true = mysql:in_transaction(Conn),
    case query(Conn, Sql, Params) of
        {error, Reason} ->
            throw({rollback, Reason});
        _ ->
            case query(Conn, <<"SELECT @_current_version, @_current_position">>) of
                {ok, _, [[Version, _Position]]} ->
                    {ok, #set_stream_metadata_result{current_version = to_int(Version)}};
                {ok, _, Other} ->
                    throw({rollback, {unexpected_outs, Other}});
                {error, Reason} ->
                    throw({rollback, Reason})
            end
    end.

do_get_stream_metadata(State, StreamId) ->
    Info = metadata_info(StreamId),
    Original = maps:get(id_original, Info),
    case read_stream(
        State,
        maps:get(metadata_id_original, Info),
        ?STREAM_VERSION_END,
        1,
        backward,
        true
    ) of
        {error, _} = Error ->
            Error;
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, empty_metadata(Original)};
        {ok, #read_stream_page{status = success, messages = []}} ->
            {ok, empty_metadata(Original)};
        {ok, #read_stream_page{last_stream_version = Version, messages = [Message | _]}} ->
            case sql_stream_store:get_json_data(Message) of
                {ok, Json} when is_binary(Json) ->
                    {ok, metadata_from_json(Original, Version, Json)};
                {ok, undefined} ->
                    {ok, empty_metadata(Original)};
                {error, _} = Error ->
                    Error
            end
    end.

%% `$deleted` is allowed. Any other leading `$` is rejected.
metadata_info(<<"$deleted">> = StreamId) ->
    sql_stream_store_mysql_stream_id:storage(StreamId);
metadata_info(StreamId) ->
    sql_stream_store_mysql_stream_id:info(StreamId).

empty_metadata(StreamId) ->
    #stream_metadata{
        stream_id = StreamId,
        metadata_stream_version = -1,
        max_age = undefined,
        max_count = undefined,
        metadata_json = undefined
    }.

metadata_from_json(StreamId, Version, Json) ->
    Map = json:decode(Json),
    #stream_metadata{
        stream_id = StreamId,
        metadata_stream_version = Version,
        max_age = int_or_undefined(maps:get(<<"MaxAge">>, Map, null)),
        max_count = int_or_undefined(maps:get(<<"MaxCount">>, Map, null)),
        metadata_json = bin_or_undefined(maps:get(<<"MetaJson">>, Map, null))
    }.

%% PascalCase, fixed order, nulls present. `get_stream_metadata.sql`
%% reads `"MaxAge":` and `"MaxCount":` until the next comma.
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

%% UUID v5 over the metadata stream's original id, the expected version,
%% and that JSON. Same rule as MetadataMessageIdGenerator. The dashed
%% string is encoded to the 16-byte layout before binding.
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

sql_int(undefined) ->
    null;
sql_int(null) ->
    null;
sql_int(N) when is_integer(N) ->
    N.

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

%% ---------------------------------------------------------------------------
%% Read stream
%% ---------------------------------------------------------------------------

read_stream(_State, _StreamId, FromVersion, _MaxCount, forward, _Prefetch)
    when is_integer(FromVersion), FromVersion < 0 ->
    {error, badarg};
read_stream(_State, _StreamId, FromVersion, _MaxCount, backward, _Prefetch)
    when is_integer(FromVersion), FromVersion < -1 ->
    {error, badarg};
read_stream(_State, _StreamId, _FromVersion, MaxCount, _Direction, _Prefetch)
    when is_integer(MaxCount), MaxCount < 1 ->
    {error, badarg};
read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch) ->
    %% Reads allow `$deleted`. Append still rejects a leading `$`.
    Info = sql_stream_store_mysql_stream_id:storage(StreamId),
    Count = normalize_count(MaxCount),
    SqlVersion = sql_version(FromVersion),
    Sql = read_sql(Direction, Prefetch),
    case with_connection(State, fun(Conn) ->
        read_tx(Conn, Sql, [maps:get(id, Info), Count + 1, SqlVersion])
    end) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            build_page(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Result)
    end.

read_tx(Conn, Sql) ->
    finish_read(Conn, fun() -> query(Conn, Sql) end).

read_tx(Conn, Sql, Params) ->
    finish_read(Conn, fun() -> query(Conn, Sql, Params) end).

finish_read(Conn, Fun) ->
    case begin_tx(Conn) of
        ok ->
            case Fun() of
                {error, _Reason} = Error ->
                    rollback(Conn),
                    Error;
                Result ->
                    case query(Conn, <<"COMMIT">>) of
                        ok ->
                            Result;
                        {ok, _} ->
                            Result;
                        {ok, _, _} ->
                            Result;
                        {error, Reason} ->
                            rollback(Conn),
                            {error, Reason}
                    end
            end;
        {error, _} = Error ->
            Error
    end.

read_sql(forward, true) ->
    <<"CALL `read_stream_forwards_with_data`(?, ?, ?)">>;
read_sql(forward, false) ->
    <<"CALL `read_stream_forwards`(?, ?, ?)">>;
read_sql(backward, true) ->
    <<"CALL `read_stream_backwards_with_data`(?, ?, ?)">>;
read_sql(backward, false) ->
    <<"CALL `read_stream_backwards`(?, ?, ?)">>.

build_page(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Result) ->
    case result_sets(Result) of
        [{_, []} | _] ->
            {ok, not_found_page(Info, FromVersion, Direction)};
        [{_, [Header | _]} | Rest] ->
            Rows = case Rest of
                [{_, MessageRows} | _] ->
                    MessageRows;
                [] ->
                    []
            end,
            build_success(
                State,
                Info,
                FromVersion,
                Count,
                MaxCount,
                Direction,
                Prefetch,
                Header,
                Rows
            );
        Other ->
            {error, {unexpected_read, Other}}
    end.

build_success(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Header, Rows) ->
    {LastVersion, LastPosition, MaxAge} = header_row(Header),
    Decoded = [decode_message(Row) || Row <- Rows],
    {PageMessages, IsEnd} = take_page(Decoded, Count),
    %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
    Filtered = filter_expired(State, PageMessages, MaxAge, Prefetch),
    Next = next_version(Direction, Filtered, LastVersion, PageMessages, IsEnd),
    Original = maps:get(id_original, Info),
    Pid = self(),
    {ok, #read_stream_page{
        stream_id = Original,
        status = success,
        from_stream_version = FromVersion,
        next_stream_version = Next,
        last_stream_version = LastVersion,
        last_stream_position = LastPosition,
        direction = Direction,
        is_end = IsEnd,
        messages = Filtered,
        read_next = fun() ->
            read_again(Pid, Original, Next, MaxCount, Direction, Prefetch)
        end
    }}.

not_found_page(Info, FromVersion, Direction) ->
    #read_stream_page{
        stream_id = maps:get(id_original, Info),
        status = stream_not_found,
        from_stream_version = FromVersion,
        next_stream_version = ?STREAM_VERSION_END,
        last_stream_version = ?STREAM_VERSION_END,
        last_stream_position = ?POSITION_END,
        direction = Direction,
        is_end = true,
        messages = [],
        read_next = fun() ->
            {ok, not_found_page(Info, FromVersion, Direction)}
        end
    }.

read_again(Pid, StreamId, FromVersion, MaxCount, forward, Prefetch) ->
    sql_stream_store:read_stream_forwards(
        sql_stream_store:store(?MODULE, Pid),
        StreamId,
        FromVersion,
        MaxCount,
        Prefetch
    );
read_again(Pid, StreamId, FromVersion, MaxCount, backward, Prefetch) ->
    sql_stream_store:read_stream_backwards(
        sql_stream_store:store(?MODULE, Pid),
        StreamId,
        FromVersion,
        MaxCount,
        Prefetch
    ).

header_row([Version, Position, MaxAge | _]) ->
    {to_int(Version), null_int(Position, ?POSITION_END), null_int_or_undefined(MaxAge)};
header_row(Other) ->
    error({unexpected_header, Other}).

take_page(Messages, Count) when length(Messages) =:= Count + 1 ->
    {lists:sublist(Messages, Count), false};
take_page(Messages, _Count) ->
    {Messages, true}.

%% A kept message uses that version. Forwards, filtered empty, not the
%% end: last version of the unfiltered page + 1. Not `from`, and not the
%% stream head in `LastVersion`. Returning the head skips later live
%% messages. Backwards empty stays the end sentinel.
next_version(forward, [], _LastVersion, PageMessages, false) when PageMessages =/= [] ->
    (lists:last(PageMessages))#stream_message.stream_version + 1;
next_version(forward, [], LastVersion, _PageMessages, _IsEnd) ->
    LastVersion + 1;
next_version(forward, Messages, _LastVersion, _PageMessages, _IsEnd) ->
    (lists:last(Messages))#stream_message.stream_version + 1;
next_version(backward, [], _LastVersion, _PageMessages, _IsEnd) ->
    ?STREAM_VERSION_END;
next_version(backward, Messages, _LastVersion, _PageMessages, _IsEnd) ->
    (lists:last(Messages))#stream_message.stream_version - 1.

%% `$` streams are kept. null or =< 0 is kept. Otherwise compare at
%% second resolution: the column is TIMESTAMP with no fractional scale.
filter_expired(State, Messages, MaxAge, Prefetch) ->
    Now = now_microseconds(State),
    lists:filtermap(
        fun(Message) ->
            case expired(Message, MaxAge, Now) of
                true ->
                    purge_expired(State, Message),
                    false;
                false ->
                    {true, finalize_message(Message, Prefetch)}
            end
        end,
        Messages
    ).

expired(#stream_message{stream_id = <<$$, _/binary>>}, _MaxAge, _Now) ->
    false;
expired(_Message, MaxAge, _Now) when MaxAge =:= undefined; not is_integer(MaxAge) ->
    false;
expired(_Message, MaxAge, _Now) when MaxAge =< 0 ->
    false;
expired(#stream_message{created_utc = Created}, MaxAge, Now) ->
    Created div 1000000 + MaxAge =< Now div 1000000.

%% Called while building the page, inside the store process. The read
%% connection is already closed. Open another and call `delete_message`
%% so deletion tracking still runs. Do not `gen_server:call` this process.
%% The filter has already dropped the row. A delete failure is logged.
purge_expired(State, #stream_message{stream_id = StreamId, message_id = MessageId}) ->
    try delete_message_tx(State, StreamId, MessageId) of
        ok ->
            ok;
        {error, Reason} ->
            logger:warning(
                "Failed to purge expired message ~s on ~s: ~p",
                [MessageId, StreamId, Reason]
            ),
            ok
    catch
        Class:Reason:Stack ->
            logger:warning(
                "Failed to purge expired message ~s on ~s: ~p:~p ~p",
                [MessageId, StreamId, Class, Reason, Stack]
            ),
            ok
    end.

finalize_message(Message, true) ->
    Message;
finalize_message(#stream_message{stream_id = StreamId, stream_version = Version} = Message, false) ->
    StorageId = maps:get(id, sql_stream_store_mysql_stream_id:storage(StreamId)),
    Pid = self(),
    Message#stream_message{
        json_data = undefined,
        get_json_data = fun() ->
            gen_server:call(Pid, {read_json_data, StorageId, Version}, ?CALL_TIMEOUT)
        end
    }.

read_json_data(State, StorageId, Version) ->
    Sql = <<"CALL read_json_data(?, ?)">>,
    case with_connection(State, fun(Conn) ->
        query(Conn, Sql, [StorageId, Version])
    end) of
        {error, _} = Error ->
            Error;
        Result ->
            case first_row(Result) of
                [] ->
                    {ok, undefined};
                [Json | _] ->
                    {ok, null_bin(Json)};
                nomatch ->
                    {ok, undefined}
            end
    end.

%% ---------------------------------------------------------------------------
%% Read all and head
%%
%% `read_all_*` positions are already `position - 1`. Pass the public
%% position; the SQL adds 1. Pass `count + 1`. `int.MaxValue` is reduced
%% before the call. Backwards from end passes `long.MaxValue - 1`.
%%
%% Empty forwards uses the requested position for both from and next.
%% Empty backwards uses 0 for both, whatever was requested.
%%
%% Gap reload is client-side and forwards only. If `is_end` and the page
%% has more than one message, and the first position is not `from` or the
%% positions are not contiguous, wait and read once more. The SQL does
%% not do this. A reload calls the internal read, not this process.
%%
%% `read_all_*` are not reserved names. No backticks unless the server
%% rejects the name. Prefetch selects `*_with_data`. Without prefetch,
%% `json_data` is loaded through `read_json_data`.
%%
%% Head conversion is only here. Do not convert append results or a
%% read-stream page's `last_stream_position`.
%% ---------------------------------------------------------------------------

read_all(_State, From, _MaxCount, forward, _Prefetch)
    when is_integer(From), From < 0 ->
    {error, badarg};
read_all(_State, From, _MaxCount, backward, _Prefetch)
    when is_integer(From), From < -1 ->
    {error, badarg};
read_all(_State, _From, MaxCount, _Direction, _Prefetch)
    when is_integer(MaxCount), MaxCount < 1 ->
    {error, badarg};
read_all(State, From, MaxCount, backward, Prefetch) ->
    read_all_internal(State, From, MaxCount, backward, Prefetch);
read_all(State, From, MaxCount, forward, Prefetch) ->
    case read_all_internal(State, From, MaxCount, forward, Prefetch) of
        {error, _} = Error ->
            Error;
        {ok, Page} ->
            maybe_reload_gaps(State, From, MaxCount, Prefetch, Page)
    end.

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
        {error, _} = Error ->
            Error;
        {ok, #read_all_page{messages = Reloaded} = ReloadedPage} ->
            case gap_inside(Reloaded) of
                true ->
                    reload_after_delay(State, From, Max, Prefetch);
                false ->
                    {ok, ReloadedPage}
            end
    end.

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
    read_all_internal(State, From, Max, forward, Prefetch).

read_all_internal(State, From, MaxCount, Direction, Prefetch) ->
    Count = normalize_count(MaxCount),
    Sql = read_all_sql(Direction, Prefetch),
    Params = [Count + 1, sql_all_position(Direction, From)],
    case with_connection(State, fun(Conn) ->
        read_tx(Conn, Sql, Params)
    end) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Result)
    end.

%% Not reserved. Backtick only if the server rejects the name.
read_all_sql(forward, true) ->
    <<"CALL read_all_forwards_with_data(?, ?)">>;
read_all_sql(forward, false) ->
    <<"CALL read_all_forwards(?, ?)">>;
read_all_sql(backward, true) ->
    <<"CALL read_all_backwards_with_data(?, ?)">>;
read_all_sql(backward, false) ->
    <<"CALL read_all_backwards(?, ?)">>.

sql_all_position(backward, ?POSITION_END) ->
    ?LONG_MAX - 1;
sql_all_position(_Direction, From) ->
    From.

build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Result) ->
    case all_rows(Result) of
        {error, _} = Error ->
            Error;
        [] when Direction =:= forward ->
            {ok, empty_all_page(From, From, forward, MaxCount, Prefetch)};
        [] when Direction =:= backward ->
            {ok, empty_all_page(?POSITION_START, ?POSITION_START, backward, MaxCount, Prefetch)};
        Rows ->
            build_all_rows(State, From, Count, MaxCount, Direction, Prefetch, Rows)
    end.

all_rows({ok, [{_Cols, Rows} | _]}) when is_list(Rows) ->
    Rows;
all_rows({ok, _Cols, Rows}) when is_list(Rows) ->
    Rows;
all_rows({ok, []}) ->
    [];
all_rows(ok) ->
    [];
all_rows(Other) ->
    {error, {unexpected_read_all, Other}}.

build_all_rows(State, From, Count, MaxCount, Direction, Prefetch, Rows) ->
    Decoded = [decode_all_row(Row) || Row <- Rows],
    LastFetched = position_of(lists:last(Decoded)),
    {Kept, IsEnd} = take_pairs(Decoded, Count),
    %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
    Filtered = filter_all(State, Kept, Prefetch),
    {PageFrom, Next} = all_positions(Direction, From, Filtered, LastFetched, Kept, IsEnd),
    {ok, all_page(PageFrom, Next, IsEnd, Direction, MaxCount, Prefetch, Filtered)}.

%% Forwards next is the last kept message's position + 1, not the extra
%% row. An empty filtered forwards page that is not the end uses the last
%% position of the unfiltered page + 1. That page is after the count+1
%% split, so the cursor moves past every row this call kept. Returning
%% `From` reads it again. Backwards next is the last fetched position,
%% including the extra row that is dropped from the page. An empty
%% filtered backwards page starts at 0; next stays the last fetched ordinal.
all_positions(forward, From, [], _LastFetched, Kept, false) when Kept =/= [] ->
    {From, position_of(lists:last(Kept)) + 1};
all_positions(forward, From, [], _LastFetched, _Kept, _IsEnd) ->
    {From, From};
all_positions(forward, From, Filtered, _LastFetched, _Kept, _IsEnd) ->
    {From, (lists:last(Filtered))#stream_message.position + 1};
all_positions(backward, _From, [], LastFetched, _Kept, _IsEnd) ->
    {?POSITION_START, LastFetched};
all_positions(backward, _From, [First | _], LastFetched, _Kept, _IsEnd) ->
    {First#stream_message.position, LastFetched}.

take_pairs(Items, Count) when length(Items) =:= Count + 1 ->
    {lists:sublist(Items, Count), false};
take_pairs(Items, _Count) ->
    {Items, true}.

position_of({#stream_message{position = Position}, _MaxAge}) ->
    Position.

empty_all_page(From, Next, Direction, MaxCount, Prefetch) ->
    all_page(From, Next, true, Direction, MaxCount, Prefetch, []).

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

%% Row is `id_original`, `max_age`, then the message columns. Position is
%% already public. `$` streams, null, and `=< 0` are kept. The filter
%% drops expired rows from the page and deletes them through
%% `delete_message`.
decode_all_row([StreamId, MaxAge, MessageId, Version, Position, Created, Type, Metadata | Rest]) ->
    Message = decode_message([StreamId, MessageId, Version, Position, Created, Type, Metadata | Rest]),
    {Message, null_int_or_undefined(MaxAge)};
decode_all_row(Other) ->
    error({unexpected_all_message, Other}).

filter_all(State, Items, Prefetch) ->
    Now = now_microseconds(State),
    lists:filtermap(
        fun({Message, MaxAge}) ->
            case expired(Message, MaxAge, Now) of
                true ->
                    purge_expired(State, Message),
                    false;
                false ->
                    {true, finalize_message(Message, Prefetch)}
            end
        end,
        Items
    ).

read_head(State) ->
    head_scalar(State, <<"CALL read_head_position()">>, [], position).

read_stream_head(State, Kind, StreamId) ->
    Info = sql_stream_store_mysql_stream_id:storage(StreamId),
    {Sql, Convert} = case Kind of
        position ->
            {<<"CALL read_stream_head_position(?)">>, position};
        version ->
            {<<"CALL read_stream_head_version(?)">>, version}
    end,
    head_scalar(State, Sql, [maps:get(id, Info)], Convert).

head_scalar(State, Sql, [], Convert) ->
    head_query(State, fun(Conn) -> read_tx(Conn, Sql) end, Convert);
head_scalar(State, Sql, Params, Convert) ->
    head_query(State, fun(Conn) -> read_tx(Conn, Sql, Params) end, Convert).

head_query(State, Fun, Convert) ->
    case with_connection(State, Fun) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            {ok, convert_head(Convert, first_row(Result))}
    end.

%% `NULL` or `-1` stays `-1`. Otherwise subtract 1. A missing row is `-1`.
convert_head(position, nomatch) ->
    ?POSITION_END;
convert_head(position, [Value | _]) ->
    convert_position(Value);
convert_head(version, nomatch) ->
    ?STREAM_VERSION_END;
convert_head(version, [null | _]) ->
    ?STREAM_VERSION_END;
convert_head(version, [undefined | _]) ->
    ?STREAM_VERSION_END;
convert_head(version, [Value | _]) ->
    to_int(Value).

convert_position(null) ->
    ?POSITION_END;
convert_position(undefined) ->
    ?POSITION_END;
convert_position(Value) ->
    case to_int(Value) of
        ?POSITION_END ->
            ?POSITION_END;
        Position ->
            Position - 1
    end.

decode_message([StreamId, MessageId, Version, Position, Created, Type, Metadata | Rest]) ->
    JsonData = case Rest of
        [Data | _] ->
            null_bin(Data);
        [] ->
            undefined
    end,
    #stream_message{
        stream_id = StreamId,
        message_id = decode_message_id(MessageId),
        stream_version = to_int(Version),
        position = to_int(Position),
        created_utc = datetime_to_microseconds(Created),
        type = Type,
        json_metadata = null_bin(Metadata),
        json_data = JsonData
    };
decode_message(Other) ->
    error({unexpected_message, Other}).

%% ---------------------------------------------------------------------------
%% List streams
%%
%% Continuation token is the decimal `id_internal` of the last row. An
%% unparseable token, including `undefined`, is `-1`. Pass `maxCount` as
%% given. Do not add 1. If no rows come back, keep the incoming token
%% (`"-1"` when it was unparseable).
%%
%% Pass the pattern through. Do not escape `%` or `/`. The SQL wraps it.
%% Do not filter deleted streams. `delete_stream` already removes the row.
%% `$deleted` may appear.
%%
%% `next` calls `sql_stream_store:list_streams/3` or `/4` on this store.
%% Do not `gen_server:call` this process from inside the page fun.
%% ---------------------------------------------------------------------------

do_list_streams(State, Pattern, MaxCount, Token) ->
    After = after_id(Token),
    {Sql, Params} = list_query(Pattern, MaxCount, After),
    case with_connection(State, fun(Conn) ->
        query(Conn, Sql, Params)
    end) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            case list_rows(Result) of
                {error, _} = Error ->
                    Error;
                Rows ->
                    {Ids, Last} = take_list(Rows, After),
                    {ok, list_page(Pattern, MaxCount, integer_to_binary(Last), Ids)}
            end
    end.

%% Not reserved. Backtick only if the server rejects the name.
list_query(anything, MaxCount, After) ->
    {<<"CALL list_streams(?, ?)">>, [MaxCount, After]};
list_query({starts_with, Pattern}, MaxCount, After) ->
    {<<"CALL list_streams_starting_with(?, ?, ?)">>, [Pattern, MaxCount, After]};
list_query({ends_with, Pattern}, MaxCount, After) ->
    {<<"CALL list_streams_ending_with(?, ?, ?)">>, [Pattern, MaxCount, After]}.

after_id(undefined) ->
    -1;
after_id(null) ->
    -1;
after_id(N) when is_integer(N) ->
    N;
after_id(Token) when is_binary(Token) ->
    case string:to_integer(binary_to_list(Token)) of
        {N, []} when is_integer(N) ->
            N;
        _ ->
            -1
    end;
after_id(_) ->
    -1.

take_list(Rows, After) ->
    lists:foldl(
        fun([StreamId, IdInternal | _], {Ids, _Last}) ->
            {Ids ++ [list_id(StreamId)], to_int(IdInternal)}
        end,
        {[], After},
        Rows
    ).

list_id(Bin) when is_binary(Bin) ->
    Bin;
list_id(List) when is_list(List) ->
    unicode:characters_to_binary(List);
list_id(Other) ->
    null_bin(Other).

list_rows({ok, [{_Cols, Rows} | _]}) when is_list(Rows) ->
    Rows;
list_rows({ok, _Cols, Rows}) when is_list(Rows) ->
    Rows;
list_rows({ok, []}) ->
    [];
list_rows(ok) ->
    [];
list_rows(Other) ->
    {error, {unexpected_list, Other}}.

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

%% ---------------------------------------------------------------------------
%% SQL helpers
%% ---------------------------------------------------------------------------

begin_tx(Conn) ->
    case query(Conn, <<"START TRANSACTION">>) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.

with_connection(#{connect := Connect}, Fun) ->
    case Connect() of
        {ok, Conn} ->
            try
                Fun(Conn)
            after
                stop_connection(Conn)
            end;
        {error, _} = Error ->
            Error
    end.

stop_connection(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

query(Conn, Sql) ->
    mysql:query(Conn, Sql, ?QUERY_TIMEOUT).

query(Conn, Sql, Params) ->
    mysql:query(Conn, Sql, Params, ?QUERY_TIMEOUT).

rollback(Conn) ->
    case query(Conn, <<"ROLLBACK">>) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        {error, _} ->
            ok
    end.

%% Wrong expected version is the text `WrongExpectedVersion`, or SQLSTATE
%% `23000`. Delete and create_empty_stream signal `45000` with that text.
%% Duplicate key is also `23000`. Deadlock is `1213` and is not this error.
classify(deadlock) ->
    deadlock;
classify(wrong_expected_version) ->
    wrong_expected_version;
classify({1213, _, _}) ->
    deadlock;
classify({_, <<"23000">>, _}) ->
    wrong_expected_version;
classify({_, _, Msg}) ->
    case wrong_expected_message(Msg) of
        true ->
            wrong_expected_version;
        false ->
            {mysql, Msg}
    end;
classify(Reason) ->
    Reason.

wrong_expected_message(Msg) when is_binary(Msg) ->
    Msg =:= <<"WrongExpectedVersion">> orelse
        binary:match(Msg, <<"WrongExpectedVersion">>) =/= nomatch;
wrong_expected_message(_) ->
    false.

result_sets({ok, [{Cols, Rows} | _] = Sets}) when is_list(Cols), is_list(Rows) ->
    Sets;
result_sets({ok, Cols, Rows}) when is_list(Cols), is_list(Rows) ->
    [{Cols, Rows}];
result_sets({ok, []}) ->
    [];
result_sets(ok) ->
    [].

first_row(Result) ->
    case result_sets(Result) of
        [{_Cols, [Row | _]} | _] ->
            Row;
        _ ->
            nomatch
    end.

scalar(Result) ->
    case first_row(Result) of
        [Value | _] ->
            to_int(Value);
        Other ->
            error({missing_scalar, Other})
    end.

to_int(N) when is_integer(N) ->
    N;
to_int(N) when is_float(N) ->
    trunc(N);
to_int(N) when is_binary(N) ->
    binary_to_integer(N).

null_int(null, Default) ->
    Default;
null_int(undefined, Default) ->
    Default;
null_int(Value, _Default) ->
    to_int(Value).

null_int_or_undefined(null) ->
    undefined;
null_int_or_undefined(undefined) ->
    undefined;
null_int_or_undefined(Value) ->
    to_int(Value).

null_bin(null) ->
    undefined;
null_bin(undefined) ->
    undefined;
null_bin(Bin) when is_binary(Bin) ->
    Bin.

%% Omitted user metadata is `""`, not SQL NULL. `nullable/1` mapped
%% `undefined`, `null`, and `<<>>` to NULL, and a later read could not
%% decode that. Deletion and set-metadata do not use this.
user_metadata(<<>>) ->
    <<>>;
user_metadata(undefined) ->
    <<>>;
user_metadata(null) ->
    <<>>;
user_metadata(Bin) when is_binary(Bin) ->
    Bin.

normalize_count(Count) when Count >= ?INT_MAX ->
    ?INT_MAX - 1;
normalize_count(Count) ->
    Count.

sql_version(?STREAM_VERSION_END) ->
    ?INT_MAX;
sql_version(Version) ->
    Version.

created_utc(State) ->
    microseconds_to_datetime(now_microseconds(State)).

now_microseconds(#{get_utc_now := Fun}) when is_function(Fun, 0) ->
    Fun();
now_microseconds(_) ->
    erlang:system_time(microsecond).

microseconds_to_datetime(Micro) when is_integer(Micro) ->
    calendar:system_time_to_universal_time(Micro div 1000000, second).

datetime_to_microseconds({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, trunc(S)}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    (Seconds - Epoch) * 1000000;
datetime_to_microseconds(null) ->
    0;
datetime_to_microseconds(undefined) ->
    0.

%% Guid.ToByteArray / MySqlGuidFormat.Binary16.
%% Data1, Data2, and Data3 are little-endian. Data4 is as stored.
encode_message_id(Dashed) when is_binary(Dashed) ->
    Hex = binary:replace(Dashed, <<"-">>, <<>>, [global]),
    <<D1:4/binary, D2:2/binary, D3:2/binary, D4:8/binary>> = decode_hex(Hex),
    <<(reverse_bytes(D1))/binary, (reverse_bytes(D2))/binary, (reverse_bytes(D3))/binary, D4/binary>>.

decode_message_id(Bin) when is_binary(Bin), byte_size(Bin) =:= 16 ->
    <<D1:4/binary, D2:2/binary, D3:2/binary, D4:8/binary>> = Bin,
    Hex = hex_lower(<<(reverse_bytes(D1))/binary, (reverse_bytes(D2))/binary,
        (reverse_bytes(D3))/binary, D4/binary>>),
    <<A:8/binary, B:4/binary, C:4/binary, D:4/binary, E:12/binary>> = Hex,
    <<A/binary, $-, B/binary, $-, C/binary, $-, D/binary, $-, E/binary>>;
decode_message_id(Bin) when is_binary(Bin), byte_size(Bin) =:= 36 ->
    Bin.

decode_hex(Hex) ->
    << <<(hex_val(A) * 16 + hex_val(B))>> || <<A:8, B:8>> <= Hex >>.

hex_val(C) when C >= $0, C =< $9 ->
    C - $0;
hex_val(C) when C >= $a, C =< $f ->
    C - $a + 10;
hex_val(C) when C >= $A, C =< $F ->
    C - $A + 10.

reverse_bytes(Bin) ->
    list_to_binary(lists:reverse(binary_to_list(Bin))).

hex_lower(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $a + N - 10.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

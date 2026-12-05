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
    dispose/1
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
    call(Pid, {subscribe, stream, StreamId, After, Recv, Drop, CaughtUp, Prefetch}).

subscribe_to_all(Pid, After, Recv, Drop, CaughtUp, Prefetch) ->
    call(Pid, {subscribe, all, After, Recv, Drop, CaughtUp, Prefetch}).

dispose(Pid) ->
    gen_server:call(Pid, dispose, ?CALL_TIMEOUT).

call(Pid, Request) ->
    gen_server:call(Pid, Request, ?CALL_TIMEOUT).

init(Settings) ->
    {ok, Settings#{disposed => false}}.

handle_call(dispose, _From, State) ->
    {reply, ok, State#{disposed => true}};
handle_call(_Request, _From, #{disposed := true} = State) ->
    {reply, {error, disposed}, State};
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

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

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
dispatch(_Request, _State) ->
    {error, not_implemented}.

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
                    try_scavenge(State, Info)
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
    [encode_message_id(MessageId), Type, JsonData, nullable(JsonMetadata)].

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

%% Scavenge runs after the append commits. A failure is logged and does
%% not fail the append. Deleting the returned ids is phase 5; no phase 2
%% case sets max_count, and the procedure returns an empty set then.
try_scavenge(State, Info) ->
    case maps:get(id_original, Info) of
        <<"$deleted">> ->
            ok;
        Original ->
            try with_connection(State, fun(Conn) ->
                query(Conn, <<"CALL scavenge(?)">>, [maps:get(id, Info)])
            end) of
                {error, Reason} ->
                    logger:warning("Scavenge failed on ~s: ~p", [Original, Reason]),
                    ok;
                _ ->
                    ok
            catch
                Class:Reason ->
                    logger:warning("Scavenge failed on ~s: ~p:~p", [Original, Class, Reason]),
                    ok
            end
    end.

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
%% actually deleted. Do not wire this into the max-age purge. That is
%% phase 5.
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
    <<"{\"StreamId\":", (json_string(StreamId))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (json_string(StreamId))/binary,
      ",\"MessageId\":", (json_string(MessageId))/binary, "}">>.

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

json_string(Bin) ->
    Escaped = binary:replace(Bin, <<"\\">>, <<"\\\\">>, [global]),
    Escaped2 = binary:replace(Escaped, <<"\"">>, <<"\\\"">>, [global]),
    <<"\"", Escaped2/binary, "\"">>.

%% ---------------------------------------------------------------------------
%% Read stream
%% ---------------------------------------------------------------------------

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
    Filtered = filter_expired(State, PageMessages, MaxAge, Prefetch),
    Next = next_version(Direction, Filtered, LastVersion),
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

next_version(forward, [], LastVersion) ->
    LastVersion + 1;
next_version(forward, Messages, _LastVersion) ->
    (lists:last(Messages))#stream_message.stream_version + 1;
next_version(backward, [], _LastVersion) ->
    ?STREAM_VERSION_END;
next_version(backward, Messages, _LastVersion) ->
    (lists:last(Messages))#stream_message.stream_version - 1.

%% `$` streams are kept. null or =< 0 is kept. Otherwise compare at
%% second resolution: the column is TIMESTAMP with no fractional scale.
filter_expired(State, Messages, MaxAge, Prefetch) ->
    Now = now_microseconds(State),
    lists:filtermap(
        fun(Message) ->
            case expired(Message, MaxAge, Now) of
                true ->
                    purge_expired(Message),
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

%% Called while building the page, inside the store process. Do not
%% `gen_server:call` this process. Expired-message deletion is phase 5.
%% This still only logs. Do not call `delete_message` from the filter.
purge_expired(#stream_message{stream_id = StreamId, message_id = MessageId}) ->
    logger:warning(
        "Expired message ~s on ~s was dropped from the page; delete is phase 5",
        [MessageId, StreamId]
    ),
    ok.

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
    Filtered = filter_all(State, Kept, Prefetch),
    {PageFrom, Next} = all_positions(Direction, From, Filtered, LastFetched),
    {ok, all_page(PageFrom, Next, IsEnd, Direction, MaxCount, Prefetch, Filtered)}.

%% Forwards next is the last kept message's position + 1, not the extra
%% row. Backwards next is the last fetched position, including the extra
%% row that is dropped from the page. An empty filtered backwards page
%% starts at 0; next stays the last fetched ordinal.
all_positions(forward, From, [], _LastFetched) ->
    {From, From};
all_positions(forward, From, Filtered, _LastFetched) ->
    {From, (lists:last(Filtered))#stream_message.position + 1};
all_positions(backward, _From, [], LastFetched) ->
    {?POSITION_START, LastFetched};
all_positions(backward, _From, [First | _], LastFetched) ->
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
%% drops expired rows from the page. Deleting them is phase 5.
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
                    purge_expired(Message),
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

nullable(<<>>) ->
    null;
nullable(undefined) ->
    null;
nullable(null) ->
    null;
nullable(Bin) when is_binary(Bin) ->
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

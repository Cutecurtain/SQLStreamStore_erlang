%%%-------------------------------------------------------------------
%% @doc Microsoft SQL Server stream store, schema version 3.
%%
%% Scripts own append, expected version, delete, read, and list. This module binds
%% parameters and applies the client rules. Positions are the column
%% values. `Messages.Position` is `IDENTITY(0,1)`. Do not subtract 1.
%%
%% OTP odbc cannot bind a table-valued parameter. `@newMessages` is
%% filled by `DECLARE` / `INSERT` and passed into the script in one
%% batch. The file text is wrapped in `sp_executesql`. `@name` is not
%% rewritten to `?`. A batch that would bind more than 2100 parameters
%% stages the extra chunks first. The script still runs once.
%%
%% Stock OTP odbc rejects `uniqueidentifier` and `sql_variant`, and
%% Driver 18 describes `NVARCHAR(max)` as `SQL_WVARCHAR` with size 0.
%% Result columns are cast to `varchar(36)`, `nvarchar(4000)`, and
%% `ntext`, which that port already reads. Assignments inside the
%% scripts are not cast.
%%
%% Remove those casts when `odbcserver` binds `SQL_GUID`,
%% `SQL_SS_VARIANT`, and a zero-size `SQL_WVARCHAR`. That change is
%% erlang/otp#12415. Until a release includes it, a stock port program
%% still needs the casts. Do not drop them because this machine's
%% packaged `odbcserver` happens to read the naked columns.
%%
%% The gen_server opens every connection in its own process. A failed
%% append and the idempotent read-back share that connection. Deadlock
%% retry uses the same connection and does not open a transaction.
%%
%% Subscriptions use the common poller. No Service Broker and no query
%% notifications. Starting one only spawns. The worker calls this store's
%% reads after this `handle_call` returns. Default poll is 1000 ms.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-compile({nowarn_deprecated_function, [
    {odbc, param_query, 4},
    {odbc, sql_query, 3}
]}).

-export([
    start/1,
    start_link/1,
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
    create_schema_if_not_exists/1,
    drop_all/1,
    check_schema/1,
    get_schema_creation_script/1,
    grant_read/2,
    grant_append/2,
    read_again/6,
    read_all_again/5,
    list_again/4,
    fetch_json/3,
    return_json/1,
    not_found_next/3
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(INT_MAX, 2147483647).
%% Read-all backwards from end. Not `long.MaxValue - 1`.
-define(LONG_MAX, 9223372036854775807).
-define(READ_ALL_RELOAD_MS, 3000).
-define(CALL_TIMEOUT, infinity).
%% Two attempts, then rethrow. Not configurable. Only the three append scripts.
-define(APPEND_ATTEMPTS, 2).
%% Five placeholders per row. 400 rows is 2000. The script adds 2 or 3
%% in the same RPC. 2003 is under SQL Server's 2100-parameter limit and
%% under the 1000-row `INSERT ... VALUES` limit. `exec/7` binds the
%% whole batch in one `odbc:param_query`, so a second chunk cannot share
%% that RPC.
-define(INSERT_CHUNK_ROWS, 400).
-define(UNIQUE_MESSAGES, "IX_Messages_StreamIdInternal_Id").
-define(UNIQUE_STREAMS, "IX_Streams_Id").
-define(DISPOSED, sql_stream_store_mssql_disposed).

disposed_table() ->
    ?DISPOSED.

start(Settings) ->
    sql_stream_store_lifecycle:start_linked(
        sql_stream_store_mssql,
        sql_stream_store_mssql_store_sup,
        [Settings]
    ).

start_link(Settings) ->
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
    sql_stream_store_lifecycle:dispose(?DISPOSED, Pid).

create_schema_if_not_exists(Store) ->
    call(pid(Store), create_schema).

drop_all(Store) ->
    call(pid(Store), drop_all).

%% Not part of the behaviour. `get_schema_creation_script/1` does not
%% open a connection. It is the `CreateSchema` file after the `dbo` replace.
check_schema(Store) ->
    call(pid(Store), check_schema).

get_schema_creation_script(Store) ->
    call(pid(Store), schema_script).

grant_read(Store, User) ->
    call(pid(Store), {grant_read, User}).

grant_append(Store, User) ->
    call(pid(Store), {grant_append, User}).

pid({store, ?MODULE, Pid}) ->
    Pid;
pid(Pid) when is_pid(Pid) ->
    Pid.

call(Pid, Request) ->
    sql_stream_store_lifecycle:call(?DISPOSED, Pid, Request, ?CALL_TIMEOUT).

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
    ok = sql_stream_store_lifecycle:mark(?DISPOSED, self()),
    drop_subscriptions(State),
    State1 = stop_notifier(State#{disposed => true}),
    case live_subscriptions(State1) of
        [] ->
            {stop, normal, ok, State1};
        _ ->
            {reply, ok, State1}
    end;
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
    State1 = case maps:get(notifier_ref, State, undefined) of
        Ref ->
            logger:warning("Polling notifier exited: ~p", [Reason]),
            State#{notifier => undefined, notifier_ref => undefined};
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
    with_connection(State, fun(Conn) ->
        sql_stream_store_mssql_schema:create(Conn, schema(State))
    end);
dispatch(drop_all, State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mssql_schema:drop_all(Conn, schema(State))
    end);
dispatch(check_schema, State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mssql_schema:check(Conn, schema(State))
    end);
%% File text after the `dbo` replace. No connection.
dispatch(schema_script, State) ->
    sql_stream_store_mssql_scripts:read("CreateSchema", schema(State));
dispatch({grant_read, User}, State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mssql_schema:grant_read(Conn, schema(State), User)
    end);
dispatch({grant_append, User}, State) ->
    with_connection(State, fun(Conn) ->
        sql_stream_store_mssql_schema:grant_append(Conn, schema(State), User)
    end);
dispatch({append, StreamId, ExpectedVersion, Messages}, State) ->
    append(State, StreamId, ExpectedVersion, Messages);
dispatch({delete_stream, StreamId, ExpectedVersion}, State) ->
    do_delete_stream(State, StreamId, ExpectedVersion);
dispatch({delete_message, StreamId, MessageId}, State) ->
    do_delete_message(State, StreamId, MessageId);
dispatch({read_stream, StreamId, FromVersion, MaxCount, Direction, Prefetch}, State) ->
    read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch);
dispatch({read_json_data, StorageId, Version}, State) ->
    read_json_data(State, StorageId, Version);
dispatch({read_all, From, MaxCount, Direction, Prefetch}, State) ->
    read_all(State, From, MaxCount, Direction, Prefetch);
dispatch(read_head_position, State) ->
    do_read_head_position(State);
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
%% Append
%% ---------------------------------------------------------------------------

%% Public ids must not start with `$`. `info/1` enforces that.
%% Empty list and expected version >= 0 does not call SQL and is not purged.
append(State, StreamId, ExpectedVersion, []) when ExpectedVersion >= 0 ->
    _Info = sql_stream_store_mssql_stream_id:info(StreamId),
    empty_at_head(State, ExpectedVersion);
append(State, StreamId, ExpectedVersion, Messages)
    when ExpectedVersion >= ?EXPECTED_VERSION_NO_STREAM, is_list(Messages) ->
    Info = sql_stream_store_mssql_stream_id:info(StreamId),
    case with_connection(State, fun(Conn) ->
        append_attempts(State, Conn, Info, ExpectedVersion, Messages)
    end) of
        {ok, Result, PurgeMax} ->
            case maybe_purge(State, StreamId, PurgeMax) of
                ok ->
                    {ok, Result};
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end;
append(_State, _StreamId, _ExpectedVersion, _Messages) ->
    {error, {badarg, expected_version}}.

empty_at_head(State, ExpectedVersion) ->
    case do_read_head_position(State) of
        {ok, Position} ->
            {ok, #append_result{current_version = ExpectedVersion, current_position = Position}};
        {error, _} = Error ->
            Error
    end.

%% Two attempts. A retry uses this connection. Do not open a transaction.
append_attempts(State, Conn, Info, ExpectedVersion, Messages) ->
    append_attempts(State, Conn, Info, ExpectedVersion, Messages, ?APPEND_ATTEMPTS, undefined).

append_attempts(_State, _Conn, _Info, _ExpectedVersion, _Messages, 0, Last) ->
    {error, Last};
append_attempts(State, Conn, Info, ExpectedVersion, Messages, Left, _Last) ->
    case append_once(State, Conn, Info, ExpectedVersion, Messages) of
        {deadlock, Reason} ->
            append_attempts(State, Conn, Info, ExpectedVersion, Messages, Left - 1, Reason);
        Other ->
            Other
    end.

append_once(State, Conn, Info, ExpectedVersion, Messages) ->
    case run_append(State, Conn, Info, ExpectedVersion, Messages) of
        {ok, Version, Position, MaxCount} ->
            {ok, append_result(Version, Position), MaxCount};
        {error, Reason} ->
            map_append_error(State, Conn, Info, ExpectedVersion, Messages, Reason)
    end.

run_append(State, Conn, Info, ?EXPECTED_VERSION_ANY, Messages) ->
    run_has_messages(
        State,
        Conn,
        "AppendStreamExpectedVersionAny",
        Info,
        Messages
    );
run_append(State, Conn, Info, ?EXPECTED_VERSION_NO_STREAM, Messages) ->
    run_has_messages(
        State,
        Conn,
        "AppendStreamExpectedVersionNoStream",
        Info,
        Messages
    );
run_append(State, Conn, Info, ExpectedVersion, Messages) ->
    run_expected_version(State, Conn, Info, ExpectedVersion, Messages).

%% Empty any / no-stream uses `@hasMessages = 0` and does not insert a
%% dummy row. ADO.NET can pass a typed null table. This batch cannot:
%% untyped NULL is error 206. An empty declared table is not read on
%% that path. `@hasMessages` is 0, not `true`.
run_has_messages(State, Conn, Name, Info, []) ->
    Type = type_name(State),
    Decl = stream_decl(Type),
    Assign = "@streamId = ?, @streamIdOriginal = ?, @newMessages = @newMessages, @hasMessages = ?",
    ScriptParams = [
        char_param(maps:get(id, Info)),
        nvarchar_param(maps:get(id_original, Info)),
        int_param(0)
    ],
    exec_messages(State, Conn, Name, Type, Decl, Assign, [], 0, ScriptParams);
run_has_messages(State, Conn, Name, Info, Messages) ->
    Created = utc_now(State),
    Type = type_name(State),
    Decl = stream_decl(Type),
    Assign = "@streamId = ?, @streamIdOriginal = ?, @newMessages = @newMessages, @hasMessages = ?",
    ScriptParams = [
        char_param(maps:get(id, Info)),
        nvarchar_param(maps:get(id_original, Info)),
        int_param(1)
    ],
    exec_messages(State, Conn, Name, Type, Decl, Assign, Messages, Created, ScriptParams).

%% The expected-version script always reads `@newMessages`. It has no
%% `@hasMessages`. An empty list still calls it. Do not special-case that.
run_expected_version(State, Conn, Info, ExpectedVersion, Messages) ->
    Created = utc_now(State),
    Type = type_name(State),
    Decl =
        "@streamId CHAR(42), @expectedStreamVersion INT, @newMessages " ++
        Type ++ " READONLY",
    Assign = "@streamId = ?, @expectedStreamVersion = ?, @newMessages = @newMessages",
    ScriptParams = [
        char_param(maps:get(id, Info)),
        int_param(ExpectedVersion)
    ],
    exec_messages(
        State,
        Conn,
        "AppendStreamExpectedVersion",
        Type,
        Decl,
        Assign,
        Messages,
        Created,
        ScriptParams
    ).

stream_decl(Type) ->
    "@streamId CHAR(42), @streamIdOriginal NVARCHAR(1000), @newMessages " ++
        Type ++ " READONLY, @hasMessages INT".

%% One chunk plus the script parameters fits in one RPC, so that INSERT
%% stays in the same batch as the unchanged script. A second chunk of
%% 400 is another 2000 placeholders. `odbc:param_query` binds every `?`
%% in the batch, and SQL Server rejects more than 2100 in that RPC.
%% Extra chunks are staged on this connection, then copied into
%% `@newMessages` in the script batch. The script still runs once. The
%% append is not split across transactions.
exec_messages(State, Conn, Name, Type, Decl, Assign, [], _Created, ScriptParams) ->
    Prefix = ["DECLARE @newMessages ", Type, "; "],
    exec_append(State, Conn, Name, Prefix, Decl, Assign, ScriptParams);
exec_messages(State, Conn, Name, Type, Decl, Assign, Messages, Created, ScriptParams) ->
    case message_chunks("@newMessages", Messages, Created) of
        [{Sql, Params}] ->
            Prefix = ["DECLARE @newMessages ", Type, "; ", Sql],
            exec_append(State, Conn, Name, Prefix, Decl, Assign, Params ++ ScriptParams);
        _Chunks ->
            stage_messages(State, Conn, Name, Type, Decl, Assign, Messages, Created, ScriptParams)
    end.

stage_messages(State, Conn, Name, Type, Decl, Assign, Messages, Created, ScriptParams) ->
    case create_stage(Conn) of
        ok ->
            case insert_stages(Conn, message_chunks("#sss_append_messages", Messages, Created)) of
                ok ->
                    Prefix = [
                        "DECLARE @newMessages ",
                        Type,
                        "; INSERT INTO @newMessages (Id, Created, [Type], JsonData, JsonMetadata) ",
                        "SELECT Id, Created, [Type], JsonData, JsonMetadata ",
                        "FROM #sss_append_messages ORDER BY Seq; ",
                        "DROP TABLE #sss_append_messages; "
                    ],
                    exec_append(State, Conn, Name, Prefix, Decl, Assign, ScriptParams);
                {error, _} = Error ->
                    ok = drop_stage(Conn),
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

create_stage(Conn) ->
    Sql = iolist_to_binary(
        "SET NOCOUNT ON; "
        "IF OBJECT_ID('tempdb..#sss_append_messages') IS NOT NULL "
        "DROP TABLE #sss_append_messages; "
        "CREATE TABLE #sss_append_messages ("
        "Seq INT IDENTITY(0,1) NOT NULL, "
        "Id UNIQUEIDENTIFIER NOT NULL, "
        "Created DATETIME NOT NULL, "
        "[Type] NVARCHAR(128) NOT NULL, "
        "JsonData NVARCHAR(max) NULL, "
        "JsonMetadata NVARCHAR(max) NULL)"
    ),
    stage_result(query(Conn, Sql, [])).

insert_stages(_Conn, []) ->
    ok;
insert_stages(Conn, [{Sql, Params} | Rest]) ->
    case stage_result(query(Conn, iolist_to_binary(["SET NOCOUNT ON; ", Sql]), Params)) of
        ok ->
            insert_stages(Conn, Rest);
        {error, _} = Error ->
            Error
    end.

drop_stage(Conn) ->
    _ = query(
        Conn,
        <<"IF OBJECT_ID('tempdb..#sss_append_messages') IS NOT NULL "
          "DROP TABLE #sss_append_messages">>,
        []
    ),
    ok.

stage_result({error, _} = Error) ->
    Error;
stage_result(List) when is_list(List) ->
    case [Reason || {error, Reason} <- List] of
        [Reason | _] ->
            {error, Reason};
        [] ->
            ok
    end;
stage_result(_) ->
    ok.

message_chunks(Table, Messages, Created) ->
    [
        chunk_insert(Table, Chunk, Created)
     || Chunk <- split_chunks(Messages, ?INSERT_CHUNK_ROWS)
    ].

chunk_insert(Table, Chunk, Created) ->
    %% The datetime is a literal, not a bound varchar. A sized
    %% `sql_varchar` parameter for this value corrupts the unixODBC
    %% heap. The text is only digits and separators from the clock.
    CreatedSql = datetime_literal(Created),
    Places = lists:join(
        ", ",
        lists:duplicate(length(Chunk), ["(?, ", CreatedSql, ", ?, ?, ?)"])
    ),
    Params = lists:append([message_params(Message) || Message <- Chunk]),
    Sql = [
        "INSERT INTO ",
        Table,
        " (Id, Created, [Type], JsonData, JsonMetadata) VALUES ",
        Places,
        "; "
    ],
    {Sql, Params}.

split_chunks([], _N) ->
    [];
split_chunks(List, N) ->
    {Chunk, Rest} = take_chunk(List, N, []),
    [Chunk | split_chunks(Rest, N)].

take_chunk(Rest, 0, Acc) ->
    {lists:reverse(Acc), Rest};
take_chunk([], _N, Acc) ->
    {lists:reverse(Acc), []};
take_chunk([Head | Tail], N, Acc) ->
    take_chunk(Tail, N - 1, [Head | Acc]).

%% A metadata message has no user payload. The other stores write SQL
%% NULL and read it back as `undefined`. Do not coerce that one to `<<>>`.
message_params(#new_stream_message{type = ?STREAM_METADATA_TYPE} = Message) ->
    [
        char_param(Message#new_stream_message.message_id),
        nvarchar_param(Message#new_stream_message.type),
        nvarchar_param(Message#new_stream_message.json_data),
        nvarchar_param(null)
    ];
message_params(#new_stream_message{} = Message) ->
    [
        char_param(Message#new_stream_message.message_id),
        nvarchar_param(Message#new_stream_message.type),
        nvarchar_param(Message#new_stream_message.json_data),
        nvarchar_param(user_metadata(Message#new_stream_message.json_metadata))
    ].

%% C# `NewStreamMessage` stores a null metadata argument as `""`. An
%% omitted user value is `undefined` here. Bind `<<>>`, not SQL NULL.
%% Deletion messages already pass `<<>>` and do not use this to write NULL.
user_metadata(undefined) ->
    <<>>;
user_metadata(null) ->
    <<>>;
user_metadata(Bin) when is_binary(Bin) ->
    Bin;
user_metadata(List) when is_list(List) ->
    unicode:characters_to_binary(List).

exec_append(State, Conn, Name, Prefix, Decl, Assign, Params) ->
    case exec(State, Conn, Name, Prefix, Decl, Assign, Params) of
        {error, _} = Error ->
            Error;
        Result ->
            parse_append(Result)
    end.

parse_append(Result) ->
    case last_row(Result) of
        {ok, Row} ->
            case row_to_list(Row) of
                [Version, Position, MaxCount | _] ->
                    {ok, to_int(Version), to_int(Position), nullable_int(MaxCount)};
                Other ->
                    {error, {unexpected_append, Other}}
            end;
        {error, _} = Error ->
            Error
    end.

map_append_error(State, Conn, Info, ExpectedVersion, Messages, Reason) ->
    case is_deadlock(Reason) of
        true ->
            {deadlock, Reason};
        false ->
            map_append_conflict(State, Conn, Info, ExpectedVersion, Messages, Reason)
    end.

map_append_conflict(State, Conn, Info, ?EXPECTED_VERSION_ANY, Messages, Reason) ->
    case unique_index(Reason) of
        {ok, ?UNIQUE_MESSAGES} ->
            idempotent_any(State, Conn, Info, Messages);
        {ok, _} ->
            {error, wrong_expected_version};
        false ->
            {error, Reason}
    end;
map_append_conflict(State, Conn, Info, ?EXPECTED_VERSION_NO_STREAM, Messages, Reason) ->
    case unique_index(Reason) of
        {ok, ?UNIQUE_STREAMS} ->
            idempotent_from(State, Conn, Info, ?STREAM_VERSION_START, Messages);
        {ok, _} ->
            {error, wrong_expected_version};
        false ->
            {error, Reason}
    end;
map_append_conflict(State, Conn, Info, ExpectedVersion, Messages, Reason) ->
    %% Equality on the single error's message. Not StartsWith. Not 2627.
    case wrong_expected_message(Reason) of
        true ->
            idempotent_from(State, Conn, Info, ExpectedVersion + 1, Messages);
        false ->
            case unique_index(Reason) of
                {ok, _} ->
                    {error, wrong_expected_version};
                false ->
                    {error, Reason}
            end
    end.

idempotent_any(State, Conn, Info, Messages) ->
    case Messages of
        [#new_stream_message{message_id = MessageId} | _] ->
            case message_version(State, Conn, Info, MessageId) of
                {ok, Version} ->
                    idempotent_from(State, Conn, Info, Version, Messages);
                {error, Reason} = Error ->
                    deadlock_or(Reason, Error)
            end;
        _ ->
            {error, wrong_expected_version}
    end.

%% Read-back stays on this connection. Prefetch is off. Succeeds only if
%% every new id is already stored, in order, and the page is at least as
%% long as the batch.
%%
%% On this path C# builds `new StreamMeta(maxAge, maxCount)` while the
%% constructor is `(maxCount, maxAge)`. The purge sees the row's max age.
%% Do not fix the swap.
idempotent_from(State, Conn, Info, FromVersion, Messages) ->
    %% The failed batch may leave the session uncommittable. Roll it
    %% back on this connection. Do not open a new transaction. The
    %% rows to compare were committed by the earlier append.
    ok = rollback_open(Conn),
    case read_on(State, Conn, Info, FromVersion, length(Messages), forward, false) of
        {ok, Page, MaxAge, _MaxCount} ->
            case ids_match(Messages, Page#read_stream_page.messages) of
                true ->
                    {ok, append_result(
                        Page#read_stream_page.last_stream_version,
                        Page#read_stream_page.last_stream_position
                    ), MaxAge};
                false ->
                    {error, wrong_expected_version}
            end;
        {error, Reason} = Error ->
            deadlock_or(Reason, Error)
    end.

ids_match(Messages, Stored) ->
    length(Messages) =< length(Stored) andalso
        lists:all(
            fun({#new_stream_message{message_id = New}, #stream_message{message_id = Have}}) ->
                message_id_bin(New) =:= Have
            end,
            lists:zip(Messages, lists:sublist(Stored, length(Messages)))
        ).

message_version(State, Conn, Info, MessageId) ->
    ok = rollback_open(Conn),
    Decl = "@streamId CHAR(42), @messageId UNIQUEIDENTIFIER",
    Assign = [
        "@streamId = ",
        sql_quote(maps:get(id, Info)),
        ", @messageId = ",
        sql_quote(MessageId)
    ],
    case exec_direct(State, Conn, "GetStreamVersionOfMessageId", Decl, Assign) of
        {error, _} = Error ->
            Error;
        Result ->
            case last_row(Result) of
                {ok, Row} ->
                    case row_to_list(Row) of
                        [Version | _] ->
                            {ok, to_int(Version)};
                        Other ->
                            {error, {unexpected_version, Other}}
                    end;
                {error, missing_row} ->
                    {error, {missing_message_version, MessageId}};
                {error, _} = Error ->
                    Error
            end
    end.

deadlock_or(Reason, Error) ->
    case is_deadlock(Reason) of
        true ->
            {deadlock, Reason};
        false ->
            Error
    end.

append_result(Version, Position) ->
    #append_result{current_version = Version, current_position = Position}.

%% After the append connection is closed. A failure is not swallowed.
%% Do not purge an empty append that never called SQL; that path returns earlier.
maybe_purge(_State, _StreamId, MaxCount) when not is_integer(MaxCount); MaxCount =< 0 ->
    ok;
maybe_purge(State, StreamId, MaxCount) ->
    case stream_message_count(State, StreamId) of
        {ok, Count} when Count > MaxCount ->
            purge_oldest(State, StreamId, Count - MaxCount);
        {ok, _Count} ->
            ok;
        {error, _} = Error ->
            Error
    end.

purge_oldest(State, StreamId, ToPurge) ->
    case read_stream(State, StreamId, ?STREAM_VERSION_START, ToPurge, forward, false) of
        {ok, #read_stream_page{status = success, messages = Messages}} ->
            delete_each(State, StreamId, Messages);
        {ok, #read_stream_page{}} ->
            ok;
        {error, _} = Error ->
            Error
    end.

delete_each(_State, _StreamId, []) ->
    ok;
delete_each(State, StreamId, [Message | Rest]) ->
    case delete_message_sql(State, StreamId, Message#stream_message.message_id) of
        ok ->
            delete_each(State, StreamId, Rest);
        {error, _} = Error ->
            Error
    end.

stream_message_count(State, StreamId) ->
    Info = sql_stream_store_mssql_stream_id:storage(StreamId),
    with_connection(State, fun(Conn) ->
        Decl = "@streamId CHAR(42)",
        Assign = ["@streamId = ", sql_quote(maps:get(id, Info))],
        case exec_direct(State, Conn, "GetStreamMessageCount", Decl, Assign) of
            {error, _} = Error ->
                Error;
            Result ->
                case last_row(Result) of
                    {ok, Row} ->
                        [Count | _] = row_to_list(Row),
                        {ok, to_int(Count)};
                    {error, _} = Error ->
                        Error
                end
        end
    end).

%% ---------------------------------------------------------------------------
%% Delete
%%
%% One connection and one outer transaction. The scripts also
%% `BEGIN` / `COMMIT`. The inner commit does not commit until the outer
%% one does. A script commit is not the isolation boundary. Delete is
%% not retried.
%%
%% Expected version runs `DeleteStreamExpectedVersion`. On
%% `WrongExpectedVersion` (prefix, not equality) roll back and return
%% `{error, wrong_expected_version}`. Otherwise, if tracking is on,
%% append a stream-deleted message to `$deleted` with expected version
%% any. Then delete the `$$` metadata stream with expected version any.
%% Then commit.
%%
%% Expected version any deletes the stream, appends to `$deleted` only
%% if a row was deleted and tracking is on, and deletes the metadata
%% stream the same way. A stream that had metadata, with tracking on,
%% writes two `$deleted` messages. Do not merge them.
%%
%% `DeleteStreamMessage` returns `@@ROWCOUNT`. Append a message-deleted
%% event only when that count is 1 and tracking is on. Max-count purge
%% and the max-age filter call `delete_message_sql/3`, which does that
%% on its own connection. Do not `gen_server:call` this process. Do not
%% swallow a failure.
%%
%% `$deleted` and `$$...` go through the internal append, not the public
%% one. Public ids must not start with `$`. When tracking is off, do not
%% append. The flag is read on each delete. Payloads stay PascalCase.
%% Message ids there are random. Do not send NULL deleted-message
%% parameters.
%% ---------------------------------------------------------------------------

do_delete_stream(State, StreamId, ExpectedVersion) when is_integer(ExpectedVersion) ->
    %% Public ids must not start with `$`. `info/1` enforces that.
    Info = sql_stream_store_mssql_stream_id:info(StreamId),
    with_connection(State, fun(Conn) ->
        in_tx(Conn, fun() ->
            delete_stream_body(State, Conn, Info, ExpectedVersion)
        end)
    end);
do_delete_stream(_State, _StreamId, _ExpectedVersion) ->
    {error, {badarg, expected_version}}.

do_delete_message(State, StreamId, MessageId) ->
    _Info = sql_stream_store_mssql_stream_id:info(StreamId),
    delete_message_sql(State, StreamId, MessageId).

delete_stream_body(State, Conn, Info, ?EXPECTED_VERSION_ANY) ->
    case delete_any_tracked(State, Conn, maps:get(id, Info), maps:get(id_original, Info)) of
        ok ->
            delete_any_tracked(
                State,
                Conn,
                maps:get(metadata_id, Info),
                maps:get(metadata_id_original, Info)
            );
        {error, _} = Error ->
            Error
    end;
delete_stream_body(State, Conn, Info, ExpectedVersion) ->
    case delete_expected(State, Conn, maps:get(id, Info), ExpectedVersion) of
        ok ->
            case track_stream_deleted(State, Conn, maps:get(id_original, Info)) of
                ok ->
                    delete_any_tracked(
                        State,
                        Conn,
                        maps:get(metadata_id, Info),
                        maps:get(metadata_id_original, Info)
                    );
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

%% The script compares the latest message version, not `Streams.Version`.
%% An empty stream has no messages, so that comparison fails. Do not fix it.
delete_expected(State, Conn, StorageId, ExpectedVersion) ->
    Decl = "@streamId CHAR(42), @expectedStreamVersion INT",
    Assign = [
        "@streamId = ",
        sql_quote(StorageId),
        ", @expectedStreamVersion = ",
        integer_to_list(ExpectedVersion)
    ],
    case exec_direct(State, Conn, "DeleteStreamExpectedVersion", Decl, Assign) of
        {error, Reason} ->
            case wrong_expected_prefix(Reason) of
                true ->
                    {error, wrong_expected_version};
                false ->
                    {error, Reason}
            end;
        _Result ->
            ok
    end.

%% `(int)rowcount > 0`, not equality. No row means do not append.
delete_any_tracked(State, Conn, StorageId, Original) ->
    case delete_any_count(State, Conn, StorageId) of
        {ok, Count} when Count > 0 ->
            track_stream_deleted(State, Conn, Original);
        {ok, _Count} ->
            ok;
        {error, _} = Error ->
            Error
    end.

delete_any_count(State, Conn, StorageId) ->
    Decl = "@streamId CHAR(42)",
    Assign = ["@streamId = ", sql_quote(StorageId)],
    case exec_direct(State, Conn, "DeleteStreamAnyVersion", Decl, Assign) of
        {error, _} = Error ->
            Error;
        Result ->
            scalar_count(Result)
    end.

track_stream_deleted(State, Conn, Original) ->
    case deletion_tracking_disabled(State) of
        true ->
            ok;
        false ->
            append_deleted(State, Conn, ?STREAM_DELETED_TYPE, stream_deleted_json(Original))
    end.

%% Used by the public delete, max-count purge, and the max-age filter.
%% Own connection and own transaction. A count of 1 with tracking on
%% appends `$message-deleted`. A failure is returned, not swallowed.
delete_message_sql(State, StreamId, MessageId) ->
    Info = sql_stream_store_mssql_stream_id:storage(StreamId),
    with_connection(State, fun(Conn) ->
        in_tx(Conn, fun() ->
            delete_message_body(State, Conn, Info, MessageId)
        end)
    end).

delete_message_body(State, Conn, Info, MessageId) ->
    case delete_message_count(State, Conn, maps:get(id, Info), MessageId) of
        {ok, 1} ->
            track_message_deleted(State, Conn, maps:get(id_original, Info), MessageId);
        {ok, _Count} ->
            ok;
        {error, _} = Error ->
            Error
    end.

delete_message_count(State, Conn, StorageId, MessageId) ->
    Decl = "@streamId CHAR(42), @eventId UNIQUEIDENTIFIER",
    Assign = [
        "@streamId = ",
        sql_quote(StorageId),
        ", @eventId = ",
        sql_quote(MessageId)
    ],
    case exec_direct(State, Conn, "DeleteStreamMessage", Decl, Assign) of
        {error, _} = Error ->
            Error;
        Result ->
            scalar_count(Result)
    end.

track_message_deleted(State, Conn, Original, MessageId) ->
    case deletion_tracking_disabled(State) of
        true ->
            ok;
        false ->
            append_deleted(
                State,
                Conn,
                ?MESSAGE_DELETED_TYPE,
                message_deleted_json(Original, id_text(MessageId))
            )
    end.

%% Internal append. Not the public one: `$deleted` starts with `$`, and
%% this stays on the delete connection inside the outer transaction.
%% No deadlock retry. No max-count purge. A failure rolls the delete back.
append_deleted(State, Conn, Type, Json) ->
    Deleted = sql_stream_store_mssql_stream_id:storage(?DELETED_STREAM_ID),
    Message = #new_stream_message{
        message_id = new_uuid(),
        type = Type,
        json_data = Json,
        json_metadata = <<>>
    },
    case run_append(State, Conn, Deleted, ?EXPECTED_VERSION_ANY, [Message]) of
        {ok, _Version, _Position, _MaxCount} ->
            ok;
        {error, _} = Error ->
            Error
    end.

%% The client owns this transaction. Do not drop it. A script `COMMIT`
%% only decrements `@@TRANCOUNT` while this is open.
in_tx(Conn, Fun) ->
    case begin_tx(Conn) of
        ok ->
            try Fun() of
                ok ->
                    commit_tx(Conn);
                {error, _} = Error ->
                    ok = rollback_open(Conn),
                    Error
            catch
                Class:Reason:Stack ->
                    ok = rollback_open(Conn),
                    erlang:raise(Class, Reason, Stack)
            end;
        {error, _} = Error ->
            Error
    end.

begin_tx(Conn) ->
    case odbc:sql_query(Conn, "BEGIN TRANSACTION", timeout()) of
        {error, Reason} ->
            {error, Reason};
        _ ->
            case tran_count(Conn) of
                {ok, N} when N > 0 ->
                    ok;
                Other ->
                    ok = rollback_open(Conn),
                    {error, {transaction_not_open, Other}}
            end
    end.

commit_tx(Conn) ->
    case odbc:sql_query(Conn, "COMMIT TRANSACTION", timeout()) of
        {error, Reason} ->
            ok = rollback_open(Conn),
            {error, Reason};
        _ ->
            ok
    end.

tran_count(Conn) ->
    case odbc:sql_query(Conn, "SELECT @@TRANCOUNT", timeout()) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            scalar_count(Result)
    end.

scalar_count(Result) ->
    case last_row(Result) of
        {ok, Row} ->
            case row_to_list(Row) of
                [Count | _] ->
                    {ok, to_int(Count)};
                Other ->
                    {error, {unexpected_count, Other}}
            end;
        {error, _} = Error ->
            Error
    end.

%% Delete uses `StartsWith`, not equality. Append still checks equality.
wrong_expected_prefix(Reason) ->
    lists:prefix("WrongExpectedVersion", server_message(error_text(first_error(Reason)))).

first_error([Reason | _]) when is_tuple(Reason) ->
    Reason;
first_error(Reason) ->
    Reason.

deletion_tracking_disabled(#{disable_deletion_tracking := true}) ->
    true;
deletion_tracking_disabled(#{disable_deletion_tracking := Ref}) when is_reference(Ref) ->
    atomics:get(Ref, 1) =:= 1;
deletion_tracking_disabled(_) ->
    false.

stream_deleted_json(StreamId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(id_text(StreamId)))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(id_text(StreamId)))/binary,
      ",\"MessageId\":", (sql_stream_store_json:string(id_text(MessageId)))/binary, "}">>.

id_text(Bin) when is_binary(Bin) ->
    Bin;
id_text(List) when is_list(List) ->
    unicode:characters_to_binary(List).

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

%% ---------------------------------------------------------------------------
%% Metadata
%%
%% One outer transaction. Append the metadata message to `$$` + id, then
%% `SetStreamMetadata`. The script's inner commit does not commit until
%% this one does. Null max age and max count are bound as `-1`, not SQL
%% NULL. `-1` is `=< 0`, so the client filter keeps the message.
%%
%% The JSON is compact, this key order. The append scripts lift
%% `"MaxAge":` and `"MaxCount":` with `CHARINDEX` and treat the string
%% `null` as SQL NULL. Do not reorder it.
%%
%% The message id is `MetadataMessageIdGenerator.Create(streamId, ...)`.
%% That is the original id, not the `$$` id. There is no metadata cache.
%%
%% After the transaction commits, purge with the `maxCount` argument.
%% Null means do not purge. A failure is not swallowed. Do not use the
%% append result's max count, and do not purge the `$$` stream.
%%
%% Get does not call a script. It reads the `$$` stream backwards, one
%% message, prefetch on, and parses the JSON.
%% ---------------------------------------------------------------------------

do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, MetadataJson)
    when is_integer(Expected), Expected >= ?EXPECTED_VERSION_NO_STREAM ->
    Info = metadata_info(StreamId),
    case with_connection(State, fun(Conn) ->
        set_metadata_on(State, Conn, Info, Expected, MaxAge, MaxCount, MetadataJson)
    end) of
        {ok, Version} ->
            case maybe_purge(State, maps:get(id_original, Info), MaxCount) of
                ok ->
                    {ok, #set_stream_metadata_result{current_version = Version}};
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end;
do_set_stream_metadata(_State, _StreamId, _Expected, _MaxAge, _MaxCount, _MetadataJson) ->
    {error, {badarg, expected_version}}.

set_metadata_on(State, Conn, Info, Expected, MaxAge, MaxCount, MetadataJson) ->
    case begin_tx(Conn) of
        ok ->
            Outcome = try
                set_metadata_body(State, Conn, Info, Expected, MaxAge, MaxCount, MetadataJson)
            catch
                Class:Reason:Stack ->
                    ok = rollback_open(Conn),
                    erlang:raise(Class, Reason, Stack)
            end,
            finish_metadata(Conn, Outcome);
        {error, _} = Error ->
            Error
    end.

set_metadata_body(State, Conn, Info, Expected, MaxAge, MaxCount, MetadataJson) ->
    Json = sql_stream_store_metadata:json(maps:get(id_original, Info), MaxAge, MaxCount, MetadataJson),
    case append_metadata(State, Conn, Info, Expected, Json) of
        {ok, Version} ->
            %% The idempotent read-back rolls a doomed batch back. The
            %% message was already committed. SetStreamMetadata still
            %% runs. This is not a deadlock retry.
            case ensure_tx(Conn) of
                ok ->
                    case set_metadata_sql(State, Conn, Info, MaxAge, MaxCount) of
                        ok ->
                            {ok, Version};
                        {error, _} = Error ->
                            Error
                    end;
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

finish_metadata(Conn, {ok, Version}) ->
    case commit_tx(Conn) of
        ok ->
            {ok, Version};
        {error, _} = Error ->
            Error
    end;
finish_metadata(Conn, {error, _} = Error) ->
    ok = rollback_open(Conn),
    Error.

ensure_tx(Conn) ->
    case tran_count(Conn) of
        {ok, N} when N > 0 ->
            ok;
        {ok, 0} ->
            begin_tx(Conn);
        {error, _} = Error ->
            Error
    end.

%% Internal append to the `$$` stream. Not the public one: the id starts
%% with `$`. Deadlock retry and the idempotent read-back are the append
%% path. No max-count purge here. `Created` comes from the fixture clock.
append_metadata(State, Conn, Info, Expected, Json) ->
    Message = #new_stream_message{
        %% Same input as the other stores: `$$` ++ original, not the bare id
        %% and not `'$$' + hash(original)`. The storage id stays prefixed
        %% because the scripts look that string up.
        message_id = sql_stream_store_metadata:message_id(
            maps:get(metadata_id_original, Info),
            Expected,
            Json
        ),
        type = ?STREAM_METADATA_TYPE,
        json_data = Json,
        json_metadata = <<>>
    },
    MetaInfo = #{
        id => maps:get(metadata_id, Info),
        id_original => maps:get(metadata_id_original, Info)
    },
    case append_attempts(State, Conn, MetaInfo, Expected, [Message]) of
        {ok, #append_result{current_version = Version}, _PurgeMax} ->
            {ok, Version};
        {error, _} = Error ->
            Error
    end.

%% `@streamId` is the data stream, not the `$$` stream. The script does
%% not use `@streamIdOriginal`. Null limits are `-1`, not SQL NULL.
set_metadata_sql(State, Conn, Info, MaxAge, MaxCount) ->
    Decl = "@streamId CHAR(42), @maxAge INT, @maxCount INT",
    Assign = "@streamId = ?, @maxAge = ?, @maxCount = ?",
    Params = [
        char_param(maps:get(id, Info)),
        int_param(meta_limit(MaxAge)),
        int_param(meta_limit(MaxCount))
    ],
    case exec(State, Conn, "SetStreamMetadata", <<>>, Decl, Assign, Params) of
        {error, _} = Error ->
            Error;
        _Result ->
            ok
    end.

meta_limit(undefined) ->
    -1;
meta_limit(null) ->
    -1;
meta_limit(N) when is_integer(N) ->
    N.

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

%% `$deleted` is allowed. Any other leading `$` is rejected by `info/1`.
metadata_info(<<"$deleted">> = StreamId) ->
    sql_stream_store_mssql_stream_id:storage(StreamId);
metadata_info(StreamId) ->
    sql_stream_store_mssql_stream_id:info(StreamId).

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

%% Forwards start below 0, backwards start below -1, and a count below 1
%% are rejected before SQL. -1 stays the backwards end sentinel.
read_stream(_State, _StreamId, FromVersion, _MaxCount, forward, _Prefetch)
    when FromVersion < 0 ->
    {error, badarg};
read_stream(_State, _StreamId, FromVersion, _MaxCount, backward, _Prefetch)
    when FromVersion < -1 ->
    {error, badarg};
read_stream(_State, _StreamId, _FromVersion, MaxCount, _Direction, _Prefetch)
    when MaxCount < 1 ->
    {error, badarg};
read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch) ->
    %% Reads allow `$deleted`. Append still rejects a leading `$`.
    Info = sql_stream_store_mssql_stream_id:storage(StreamId),
    with_connection(State, fun(Conn) ->
        case read_on(State, Conn, Info, FromVersion, MaxCount, Direction, Prefetch) of
            {ok, Page, _MaxAge, _MaxCount} ->
                {ok, Page};
            {error, _} = Error ->
                Error
        end
    end).

read_on(State, Conn, Info, FromVersion, MaxCount, Direction, Prefetch) ->
    Count = normalize_count(MaxCount),
    Version = sql_version(FromVersion),
    Name = read_script(Direction, Prefetch),
    Decl = "@streamId CHAR(42), @count INT, @streamVersion INT",
    %% param_query returns only the first result set. A stream read has
    %% two. sql_query returns both. The script text is unchanged.
    Assign = [
        "@streamId = ",
        sql_quote(maps:get(id, Info)),
        ", @count = ",
        integer_to_list(Count + 1),
        ", @streamVersion = ",
        integer_to_list(Version)
    ],
    case exec_direct(State, Conn, Name, Decl, Assign) of
        {error, _} = Error ->
            Error;
        Result ->
            build_page(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Result)
    end.

read_script(forward, true) ->
    "ReadStreamForwardWithData";
read_script(forward, false) ->
    "ReadStreamForward";
read_script(backward, true) ->
    "ReadStreamBackwardWithData";
read_script(backward, false) ->
    "ReadStreamBackward".

%% `int.MaxValue` becomes `count - 1` before the call. Backwards from
%% end passes `int.MaxValue` as the version. The caller then adds 1.
normalize_count(Count) when Count >= ?INT_MAX ->
    ?INT_MAX - 1;
normalize_count(Count) ->
    Count.

sql_version(?STREAM_VERSION_END) ->
    ?INT_MAX;
sql_version(Version) ->
    Version.

build_page(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Result) ->
    case selected_sets(Result) of
        [] ->
            {error, {missing_header, Result}};
        [HeaderRows | Rest] ->
            case HeaderRows of
                [] ->
                    {error, {missing_header, Result}};
                [Header | _] ->
                    build_header(
                        State,
                        Info,
                        FromVersion,
                        Count,
                        MaxCount,
                        Direction,
                        Prefetch,
                        Header,
                        message_rows(Rest)
                    )
            end
    end.

message_rows([Rows | _]) ->
    Rows;
message_rows([]) ->
    [].

build_header(State, Info, FromVersion, Count, MaxCount, Direction, Prefetch, Header, Rows) ->
    case row_to_list(Header) of
        [null | _] ->
            {ok, not_found_page(Info, FromVersion, Direction), undefined, undefined};
        [LastVersion, LastPosition, MaxAge, MaxCountCol | _] ->
            build_success(
                State,
                Info,
                FromVersion,
                Count,
                MaxCount,
                Direction,
                Prefetch,
                to_int(LastVersion),
                to_int(LastPosition),
                nullable_int(MaxAge),
                nullable_int(MaxCountCol),
                Rows
            );
        Other ->
            {error, {unexpected_header, Other}}
    end.

build_success(
    State,
    Info,
    FromVersion,
    Count,
    MaxCount,
    Direction,
    Prefetch,
    LastVersion,
    LastPosition,
    MaxAge,
    MaxCountCol,
    Rows
) ->
    Decoded = [decode_message(Info, Row, Prefetch) || Row <- Rows],
    {Kept, IsEnd} = take_page(Decoded, Count),
    %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
    case filter_expired(State, Kept, MaxAge) of
        {ok, Filtered} ->
            Next = next_version(Direction, Filtered, LastVersion, Kept, IsEnd),
            Original = maps:get(id_original, Info),
            Pid = self(),
            Page = #read_stream_page{
                stream_id = Original,
                status = success,
                from_stream_version = FromVersion,
                next_stream_version = Next,
                last_stream_version = LastVersion,
                last_stream_position = LastPosition,
                direction = Direction,
                is_end = IsEnd,
                messages = Filtered,
                read_next = {?MODULE, read_again, [Pid, Original, Next, MaxCount, Direction, Prefetch]}
            },
            {ok, Page, MaxAge, MaxCountCol};
        {error, _} = Error ->
            Error
    end.

not_found_next(Info, FromVersion, Direction) ->
    {ok, not_found_page(Info, FromVersion, Direction)}.

return_json(Data) ->
    {ok, Data}.

fetch_json(Pid, StorageId, Version) ->
    call(Pid, {read_json_data, StorageId, Version}).

not_found_page(Info, FromVersion, Direction) ->
    Original = maps:get(id_original, Info),
    #read_stream_page{
        stream_id = Original,
        status = stream_not_found,
        from_stream_version = FromVersion,
        next_stream_version = -1,
        last_stream_version = -1,
        last_stream_position = -1,
        direction = Direction,
        is_end = true,
        messages = [],
        read_next = {?MODULE, not_found_next, [Info, FromVersion, Direction]}
    }.

take_page(Messages, Count) when length(Messages) =:= Count + 1 ->
    {lists:sublist(Messages, Count), false};
take_page(Messages, _Count) ->
    {Messages, true}.

%% A kept message uses that version. Forwards, filtered empty, not the
%% end: last version of the unfiltered page + 1. Not the stream head.
%% The probe stays for the next read. Backwards empty stays the end
%% sentinel. `lists:last([])` is not reachable.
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

decode_message(Info, Row, Prefetch) ->
    Original = maps:get(id_original, Info),
    StorageId = maps:get(id, Info),
    Values = row_to_list(Row),
    [Version, Position, MessageId, Created, Type, JsonMetadata | Rest] = Values,
    JsonData = case {Prefetch, Rest} of
        {true, [Data | _]} ->
            decode_text(Data);
        _ ->
            undefined
    end,
    Pid = self(),
    StreamVersion = to_int(Version),
    #stream_message{
        stream_id = Original,
        message_id = message_id_bin(MessageId),
        stream_version = StreamVersion,
        position = to_int(Position),
        created_utc = datetime_to_microseconds(Created),
        type = decode_text(Type),
        json_metadata = decode_text(JsonMetadata),
        json_data = JsonData,
        get_json_data = json_fun(Pid, StorageId, StreamVersion, Prefetch, JsonData)
    }.

json_fun(_Pid, _StorageId, _Version, true, Data) ->
    {?MODULE, return_json, [Data]};
json_fun(Pid, StorageId, Version, false, _Data) ->
    {?MODULE, fetch_json, [Pid, StorageId, Version]}.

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

%% `$` streams are kept. null or =< 0 is kept. Otherwise
%% `created_utc + max_age` seconds, using the fixture clock. The column
%% is `DATETIME`. Compare the value read back. A purge failure is not
%% swallowed, and this does not `gen_server:call` the store.
filter_expired(State, Messages, MaxAge) ->
    Now = utc_now(State),
    filter_expired(State, Messages, MaxAge, Now, []).

filter_expired(_State, [], _MaxAge, _Now, Acc) ->
    {ok, lists:reverse(Acc)};
filter_expired(State, [Message | Rest], MaxAge, Now, Acc) ->
    case expired(Message, MaxAge, Now) of
        false ->
            filter_expired(State, Rest, MaxAge, Now, [Message | Acc]);
        true ->
            case purge_expired(State, Message) of
                ok ->
                    filter_expired(State, Rest, MaxAge, Now, Acc);
                {error, _} = Error ->
                    Error
            end
    end.

expired(#stream_message{stream_id = <<$$, _/binary>>}, _MaxAge, _Now) ->
    false;
expired(_Message, MaxAge, _Now) when MaxAge =:= undefined; not is_integer(MaxAge); MaxAge =< 0 ->
    false;
expired(#stream_message{created_utc = Created}, MaxAge, Now) ->
    Created + MaxAge * 1000000 =< Now.

purge_expired(State, #stream_message{stream_id = StreamId, message_id = MessageId}) ->
    delete_message_sql(State, StreamId, MessageId).

read_json_data(State, StorageId, Version) ->
    with_connection(State, fun(Conn) ->
        Decl = "@streamId CHAR(42), @streamVersion INT",
        Assign = [
            "@streamId = ",
            sql_quote(StorageId),
            ", @streamVersion = ",
            integer_to_list(Version)
        ],
        case exec_direct(State, Conn, "ReadMessageData", Decl, Assign) of
            {error, _} = Error ->
                Error;
            Result ->
                case last_row(Result) of
                    {ok, Row} ->
                        [Data | _] = row_to_list(Row),
                        {ok, decode_text(Data)};
                    {error, missing_row} ->
                        {ok, undefined};
                    {error, _} = Error ->
                        Error
                end
        end
    end).

%% ---------------------------------------------------------------------------
%% Read all and head
%%
%% Positions are the column values. Do not subtract 1. Read-all is one
%% result set and has no header row. Pass `count + 1`. `int.MaxValue`
%% is reduced before the call. Backwards from end passes `long.MaxValue`,
%% not `long.MaxValue - 1`.
%%
%% Forwards next is the last filtered message's position plus 1. An
%% empty filtered forwards page that is not the end uses the last
%% position of the unfiltered page, after the count+1 probe is dropped,
%% plus 1. The next read starts at the probe, not after it, and not at
%% `from`. The empty-reader path returns the requested position as both
%% from and next.
%%
%% Backwards next is the last row read, including the lookahead, taken
%% before that row is removed. From is the first filtered message, or
%% 0 if none remain. An empty backwards read returns 0 for both. An
%% empty filtered backwards page keeps that empty-page next.
%%
%% Forwards reloads once per detected gap. Identity values gap on
%% rollback. The SQL does not do this. The reload calls the internal
%% read, not this process. The metadata cache is off, so the row max
%% age is the only filter.
%% ---------------------------------------------------------------------------

%% Forwards start below 0, backwards start below -1, and a count below 1
%% are rejected before SQL. -1 stays the backwards end sentinel.
read_all(_State, From, _MaxCount, forward, _Prefetch) when From < 0 ->
    {error, badarg};
read_all(_State, From, _MaxCount, backward, _Prefetch) when From < -1 ->
    {error, badarg};
read_all(_State, _From, MaxCount, _Direction, _Prefetch) when MaxCount < 1 ->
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
    Name = read_all_script(Direction, Prefetch),
    Position = sql_all_position(Direction, From),
    Decl = "@position BIGINT, @count INT",
    Assign = [
        "@position = ",
        integer_to_list(Position),
        ", @count = ",
        integer_to_list(Count + 1)
    ],
    case with_connection(State, fun(Conn) ->
        exec_direct(State, Conn, Name, Decl, Assign)
    end) of
        {error, _} = Error ->
            Error;
        Result ->
            build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Result)
    end.

read_all_script(forward, true) ->
    "ReadAllForwardWithData";
read_all_script(forward, false) ->
    "ReadAllForward";
read_all_script(backward, true) ->
    "ReadAllBackwardWithData";
read_all_script(backward, false) ->
    "ReadAllBackward".

%% Backwards from end is `long.MaxValue`. Do not subtract 1.
sql_all_position(backward, ?POSITION_END) ->
    ?LONG_MAX;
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

%% One result set. No header row. An omitted empty set is no rows.
all_rows(Result) ->
    case selected_sets(Result) of
        [Rows | _] when is_list(Rows) ->
            Rows;
        [] ->
            [];
        Other ->
            {error, {unexpected_read_all, Other}}
    end.

build_all_rows(State, From, Count, MaxCount, Direction, Prefetch, Rows) ->
    case decode_all_rows(Rows, Prefetch) of
        {error, _} = Error ->
            Error;
        Decoded ->
            %% Last row read, including the lookahead, before it is removed.
            LastFetched = position_of(lists:last(Decoded)),
            {Kept, IsEnd} = take_page(Decoded, Count),
            %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
            case filter_all(State, Kept) of
                {ok, Filtered} ->
                    {PageFrom, Next} = all_positions(
                        Direction,
                        From,
                        Filtered,
                        LastFetched,
                        Kept,
                        IsEnd
                    ),
                    {ok, all_page(PageFrom, Next, IsEnd, Direction, MaxCount, Prefetch, Filtered)};
                {error, _} = Error ->
                    Error
            end
    end.

decode_all_rows(Rows, Prefetch) ->
    decode_all_rows(Rows, Prefetch, []).

decode_all_rows([], _Prefetch, Acc) ->
    lists:reverse(Acc);
decode_all_rows([Row | Rest], Prefetch, Acc) ->
    case decode_all_row(Row, Prefetch) of
        {error, _} = Error ->
            Error;
        Decoded ->
            decode_all_rows(Rest, Prefetch, [Decoded | Acc])
    end.

%% `IdOriginal`, `MaxAge`, then the message columns. Position is public.
decode_all_row(Row, Prefetch) ->
    case row_to_list(Row) of
        [StreamId, MaxAge, Version, Position, MessageId, Created, Type, JsonMetadata | Rest] ->
            Original = decode_text(StreamId),
            StorageId = maps:get(id, sql_stream_store_mssql_stream_id:storage(Original)),
            JsonData = case {Prefetch, Rest} of
                {true, [Data | _]} ->
                    decode_text(Data);
                _ ->
                    undefined
            end,
            StreamVersion = to_int(Version),
            Pid = self(),
            Message = #stream_message{
                stream_id = to_bin(Original),
                message_id = message_id_bin(MessageId),
                stream_version = StreamVersion,
                position = to_int(Position),
                created_utc = datetime_to_microseconds(Created),
                type = decode_text(Type),
                json_metadata = decode_text(JsonMetadata),
                json_data = JsonData,
                get_json_data = json_fun(Pid, StorageId, StreamVersion, Prefetch, JsonData)
            },
            {Message, nullable_int(MaxAge)};
        Other ->
            {error, {unexpected_all_message, Other}}
    end.

%% Forwards next is the last kept position + 1. An empty filtered
%% forwards page that is not the end uses the last position of the
%% unfiltered page (the count+1 probe already dropped) + 1. The next
%% read starts at the probe, not after it. Returning `From` reads this
%% page again. An empty filtered backwards page keeps `{0, LastFetched}`.
%% A page that kept a message is unchanged. `lists:last([])` is not
%% reachable.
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
        read_next = {?MODULE, read_all_again, [Pid, Next, MaxCount, Direction, Prefetch]}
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

%% Each row carries its own max age. `$` streams, null, and `=< 0` are
%% kept. Expired rows are removed and deleted. Do not filter again.
filter_all(State, Items) ->
    Now = utc_now(State),
    filter_all(State, Items, Now, []).

filter_all(_State, [], _Now, Acc) ->
    {ok, lists:reverse(Acc)};
filter_all(State, [{Message, MaxAge} | Rest], Now, Acc) ->
    case expired(Message, MaxAge, Now) of
        false ->
            filter_all(State, Rest, Now, [Message | Acc]);
        true ->
            case purge_expired(State, Message) of
                ok ->
                    filter_all(State, Rest, Now, Acc);
                {error, _} = Error ->
                    Error
            end
    end.

do_read_head_position(State) ->
    with_connection(State, fun(Conn) ->
        case exec(State, Conn, "ReadHeadPosition", <<>>, <<>>, <<>>, []) of
            {error, _} = Error ->
                Error;
            Result ->
                scalar_or_end(Result)
        end
    end).

%% `Streams.Position` or `Streams.Version`. No row is `-1`. An existing
%% empty stream is already `-1`. Do not subtract 1.
read_stream_head(State, Kind, StreamId) ->
    %% Head reads allow `$deleted`. C# only rejects null. Append and
    %% delete still use `info/1`, which rejects a leading `$`.
    Info = sql_stream_store_mssql_stream_id:storage(StreamId),
    Name = case Kind of
        position ->
            "ReadStreamHeadPosition";
        version ->
            "ReadStreamHeadVersion"
    end,
    with_connection(State, fun(Conn) ->
        Decl = "@streamId CHAR(42)",
        Assign = ["@streamId = ", sql_quote(maps:get(id, Info))],
        case exec_direct(State, Conn, Name, Decl, Assign) of
            {error, _} = Error ->
                Error;
            Result ->
                scalar_or_end(Result)
        end
    end).

%% `NULL` from `MAX(Position)` and a missing stream row are both `-1`.
scalar_or_end(Result) ->
    case last_row(Result) of
        {ok, Row} ->
            case row_to_list(Row) of
                [null | _] ->
                    {ok, ?EMPTY_HEAD};
                [Value | _] ->
                    {ok, to_int(Value)}
            end;
        {error, missing_row} ->
            {ok, ?EMPTY_HEAD};
        {error, {missing_row, _}} ->
            {ok, ?EMPTY_HEAD};
        {error, _} = Error ->
            Error
    end.

%% ---------------------------------------------------------------------------
%% List streams
%%
%% Continuation token is the decimal `IdInternal` of the last row. An
%% unparseable token, including `undefined`, is `-1`. If no rows come
%% back, keep that incoming value (`"-1"` when it was unparseable).
%%
%% `@MaxCount` is the page size. The C# client does not add 1. Do not
%% add `ORDER BY` to `ListStreamIds`. The other two scripts already
%% order by `IdInternal`. Pass the pattern through. Do not escape `%`
%% or `/`. Bind `@Pattern` as NVARCHAR. Reads return `IdOriginal`.
%%
%% The C# path opens a transaction and disposes it without `Commit`.
%% Do not add a commit. The page is built from rows already fetched.
%% `next` calls `sql_stream_store:list_streams/3` or `/4`. Do not
%% `gen_server:call` this process from inside the page fun.
%% ---------------------------------------------------------------------------

do_list_streams(State, Pattern, MaxCount, Token) ->
    After = after_id(Token),
    case list_query(Pattern, MaxCount, After) of
        {error, _} = Error ->
            Error;
        {Name, Decl, Assign, Params} ->
            with_connection(State, fun(Conn) ->
                list_in_tx(State, Conn, Pattern, MaxCount, After, Name, Decl, Assign, Params)
            end)
    end.

%% Dispose without Commit. Do not depend on the rollback for the rows.
list_in_tx(State, Conn, Pattern, MaxCount, After, Name, Decl, Assign, Params) ->
    case begin_tx(Conn) of
        ok ->
            try exec(State, Conn, Name, <<>>, Decl, Assign, Params) of
                {error, Reason} ->
                    ok = rollback_open(Conn),
                    {error, Reason};
                Result ->
                    ok = rollback_open(Conn),
                    case list_rows(Result) of
                        {error, _} = Error ->
                            Error;
                        Rows ->
                            {Ids, Last} = take_list(Rows, After),
                            {ok, list_page(Pattern, MaxCount, integer_to_binary(Last), Ids)}
                    end
            catch
                Class:Reason:Stack ->
                    ok = rollback_open(Conn),
                    erlang:raise(Class, Reason, Stack)
            end;
        {error, _} = Error ->
            Error
    end.

list_query(anything, MaxCount, After) ->
    {
        "ListStreamIds",
        "@MaxCount INT, @AfterIdInternal INT",
        "@MaxCount = ?, @AfterIdInternal = ?",
        [int_param(MaxCount), int_param(After)]
    };
list_query({starts_with, Pattern}, MaxCount, After) ->
    {
        "ListStreamIdsStartingWith",
        "@MaxCount INT, @AfterIdInternal INT, @Pattern NVARCHAR(1000)",
        "@MaxCount = ?, @AfterIdInternal = ?, @Pattern = ?",
        [int_param(MaxCount), int_param(After), nvarchar_param(Pattern)]
    };
list_query({ends_with, Pattern}, MaxCount, After) ->
    {
        "ListStreamIdsEndingWith",
        "@MaxCount INT, @AfterIdInternal INT, @Pattern NVARCHAR(1000)",
        "@MaxCount = ?, @AfterIdInternal = ?, @Pattern = ?",
        [int_param(MaxCount), int_param(After), nvarchar_param(Pattern)]
    };
list_query(Pattern, _MaxCount, _After) ->
    {error, {unrecognized_pattern, Pattern}}.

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
after_id(Token) when is_list(Token) ->
    case string:to_integer(Token) of
        {N, []} when is_integer(N) ->
            N;
        _ ->
            -1
    end;
after_id(_) ->
    -1.

take_list(Rows, After) ->
    lists:foldl(
        fun(Row, {Ids, _Last}) ->
            case row_to_list(Row) of
                [StreamId, IdInternal | _] ->
                    {Ids ++ [list_id(StreamId)], to_int(IdInternal)};
                Other ->
                    error({unexpected_list_row, Other})
            end
        end,
        {[], After},
        Rows
    ).

%% `IdOriginal` comes back as UTF-16LE. Do not reverse the hash.
list_id(Value) ->
    case decode_text(Value) of
        undefined ->
            undefined;
        Bin when is_binary(Bin) ->
            Bin;
        Other ->
            to_bin(Other)
    end.

list_rows(Result) ->
    case selected_sets(Result) of
        [Rows | _] when is_list(Rows) ->
            Rows;
        _ ->
            {error, {unexpected_list, Result}}
    end.

list_page(Pattern, MaxCount, Token, Ids) ->
    Pid = self(),
    #list_streams_page{
        stream_ids = Ids,
        continuation_token = Token,
        next = {?MODULE, list_again, [Pid, Pattern, MaxCount, Token]}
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
%% Script calls
%%
%% File text is unchanged, quotes doubled, wrapped in `sp_executesql`.
%% `@name` stays `@name`. `?` binds only the wrapper values.
%% ---------------------------------------------------------------------------

exec_direct(State, Conn, Name, Decl, Assign) ->
    Escaped = escape_script(State, Name),
    Sql = iolist_to_binary(["SET NOCOUNT ON; ", exec_sql(Escaped, Decl, Assign)]),
    odbc:sql_query(Conn, binary_to_list(Sql), timeout()).

exec(State, Conn, Name, Prefix, Decl, Assign, Params) ->
    Escaped = escape_script(State, Name),
    %% Without this, param_query returns only `{updated, N}` and drops
    %% the script's SELECT. It is wrapper text, not an edit of the file.
    Sql = iolist_to_binary(["SET NOCOUNT ON; ", Prefix, exec_sql(Escaped, Decl, Assign)]),
    query(Conn, Sql, Params).

exec_sql(Escaped, <<>>, <<>>) ->
    ["EXEC sp_executesql N'", Escaped, "'"];
exec_sql(Escaped, Decl, Assign) ->
    ["EXEC sp_executesql N'", Escaped, "', N'", Decl, "', ", Assign].

query(Conn, Sql, []) ->
    odbc:sql_query(Conn, binary_to_list(Sql), timeout());
query(Conn, Sql, Params) ->
    odbc:param_query(Conn, binary_to_list(Sql), Params, timeout()).

%% Two scripts were saved with a UTF-8 BOM. The file is not edited.
%% Sending the BOM makes SQL Server report syntax near `»`.
escape_script(State, Name) ->
    Script = strip_bom(sql_stream_store_mssql_scripts:read(Name, schema(State))),
    binary:replace(Script, <<"'">>, <<"''">>, [global]).

strip_bom(<<16#EF, 16#BB, 16#BF, Rest/binary>>) ->
    Rest;
strip_bom(Bin) ->
    Bin.

timeout() ->
    sql_stream_store_mssql_conn:command_timeout().

with_connection(State, Fun) ->
    case connect(State) of
        {ok, Conn} ->
            try
                Fun(Conn)
            after
                sql_stream_store_mssql_conn:disconnect(Conn)
            end;
        {error, _} = Error ->
            Error
    end.

connect(#{connect := Connect}) ->
    case Connect() of
        {ok, Conn, _String} ->
            {ok, Conn};
        {ok, Conn} ->
            {ok, Conn};
        {error, _} = Error ->
            Error
    end.

schema(#{schema := Schema}) when is_binary(Schema) ->
    binary_to_list(Schema);
schema(#{schema := Schema}) when is_list(Schema) ->
    Schema;
schema(_) ->
    "dbo".

type_name(State) ->
    schema(State) ++ ".NewStreamMessages".

utc_now(#{get_utc_now := Fun}) when is_function(Fun, 0) ->
    Fun();
utc_now(_) ->
    erlang:system_time(microsecond).

%% ---------------------------------------------------------------------------
%% Parameters and values
%%
%% Stream ids are not padded. JSON and original ids are NVARCHAR,
%% UTF-16LE. Message ids are the dashed uniqueidentifier string.
%% `Created` comes from the fixture clock, not `GETUTCDATE()`. It is a
%% style-121 string with milliseconds. A `sql_timestamp` tuple cannot
%% carry the fraction.
%% ---------------------------------------------------------------------------

sql_quote(Bin) when is_binary(Bin) ->
    ["'", binary:replace(Bin, <<"'">>, <<"''">>, [global]), "'"];
sql_quote(List) when is_list(List) ->
    sql_quote(unicode:characters_to_binary(List)).

char_param(Bin) when is_binary(Bin) ->
    {{sql_varchar, max(1, byte_size(Bin))}, [binary_to_list(Bin)]};
char_param(List) when is_list(List) ->
    char_param(unicode:characters_to_binary(List)).

nvarchar_param(undefined) ->
    {{sql_wlongvarchar, 1}, [null]};
nvarchar_param(null) ->
    {{sql_wlongvarchar, 1}, [null]};
nvarchar_param(Bin) when is_binary(Bin) ->
    Utf16 = unicode:characters_to_binary(Bin, utf8, {utf16, little}),
    {{sql_wlongvarchar, max(1, byte_size(Utf16) div 2)}, [Utf16]};
nvarchar_param(List) when is_list(List) ->
    nvarchar_param(unicode:characters_to_binary(List)).

int_param(N) when is_integer(N) ->
    {sql_integer, [N]}.

%% OTP odbc sets `TIMESTAMP_STRUCT.fraction` to 0, and a sized
%% `sql_varchar` parameter for the same text corrupts unixODBC. The
%% value is spliced as a style-121 literal. It is only digits and
%% separators. Do not divide the clock down to a whole second. The
%% expiry compare uses the value read back.
datetime_literal(Micro) when is_integer(Micro) ->
    Text = lists:flatten(microseconds_to_datetime(Micro)),
    true = is_datetime_text(Text),
    ["CONVERT(datetime, '", Text, "', 121)"].

is_datetime_text([C | Rest]) when
    (C >= $0 andalso C =< $9) orelse C =:= $- orelse C =:= $: orelse
    C =:= $\s orelse C =:= $. ->
    is_datetime_text(Rest);
is_datetime_text([]) ->
    true.

microseconds_to_datetime(Micro) when is_integer(Micro) ->
    Seconds = Micro div 1000000,
    Milli = non_neg_milli((Micro rem 1000000) div 1000),
    {{Y, M, D}, {H, Min, S}} = calendar:system_time_to_universal_time(Seconds, second),
    io_lib:format(
        "~4..0B-~2..0B-~2..0B ~2..0B:~2..0B:~2..0B.~3..0B",
        [Y, M, D, H, Min, S, Milli]
    ).

non_neg_milli(Milli) when Milli < 0 ->
    Milli + 1000;
non_neg_milli(Milli) ->
    Milli.

datetime_to_microseconds({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, trunc(S)}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    Fraction = round((S - trunc(S)) * 1000000),
    (Seconds - Epoch) * 1000000 + Fraction;
datetime_to_microseconds(null) ->
    0;
datetime_to_microseconds(undefined) ->
    0.

selected_sets({selected, _, Rows}) ->
    [Rows];
selected_sets(List) when is_list(List) ->
    [Rows || {selected, _, Rows} <- List];
selected_sets(_) ->
    [].

last_row(Result) ->
    case selected_sets(Result) of
        [] ->
            {error, {missing_row, Result}};
        Sets ->
            case lists:last(Sets) of
                [Row | _] ->
                    {ok, Row};
                [] ->
                    {error, missing_row}
            end
    end.

row_to_list(Row) when is_tuple(Row) ->
    tuple_to_list(Row);
row_to_list(Row) when is_list(Row) ->
    Row.

to_int(N) when is_integer(N) ->
    N;
to_int(N) when is_float(N) ->
    trunc(N);
to_int(null) ->
    error(null_int);
to_int(Bin) when is_binary(Bin) ->
    to_int(binary_to_list(decode_text(Bin)));
to_int(List) when is_list(List) ->
    Text = string:trim(List),
    case string:to_integer(Text) of
        {N, []} ->
            N;
        _ ->
            case string:to_float(Text) of
                {F, []} ->
                    trunc(F);
                _ ->
                    error({bad_int, List})
            end
    end.

nullable_int(null) ->
    undefined;
nullable_int(undefined) ->
    undefined;
nullable_int(Value) ->
    to_int(Value).

%% Driver 18 returns uniqueidentifier as a dashed string. Some builds
%% wrap it in braces. Acceptance ids are the bare lowercase form.
message_id_bin(Value) ->
    Text = string:lowercase(string:trim(to_bin(decode_text(Value)))),
    string:trim(Text, both, "{}").

decode_text(undefined) ->
    undefined;
decode_text(null) ->
    undefined;
decode_text(Bin) when is_binary(Bin) ->
    case byte_size(Bin) rem 2 =:= 0 andalso binary:match(Bin, <<0>>) =/= nomatch of
        true ->
            case unicode:characters_to_binary(Bin, {utf16, little}, utf8) of
                Utf8 when is_binary(Utf8) ->
                    Utf8;
                _ ->
                    Bin
            end;
        false ->
            Bin
    end;
decode_text(List) when is_list(List) ->
    unicode:characters_to_binary(List);
decode_text(Other) ->
    Other.

to_bin(Bin) when is_binary(Bin) ->
    Bin;
to_bin(List) when is_list(List) ->
    unicode:characters_to_binary(List);
to_bin(undefined) ->
    <<>>;
to_bin(Other) ->
    unicode:characters_to_binary(io_lib:format("~ts", [Other])).

is_deadlock({sql, Native, _Text}) when Native =:= 1205; Native =:= 1222 ->
    true;
is_deadlock({"40001", Native, _Text}) when Native =:= 1205; Native =:= 1222 ->
    true;
is_deadlock({_State, Native, _Text}) when Native =:= 1205; Native =:= 1222 ->
    true;
is_deadlock(_) ->
    false.

wrong_expected_message(Reason) ->
    server_message(error_text(Reason)) =:= "WrongExpectedVersion".

%% Error 2601. The ODBC driver often reports the follow-on 3621
%% ("The statement has been terminated") and keeps the 2601 text,
%% `with unique index '...'`, in the message. 2627 is not mapped.
unique_index(Reason) ->
    case native_code(Reason) of
        2627 ->
            false;
        Native ->
            Text = error_text(Reason),
            case Native =:= 2601 orelse string:find(Text, "with unique index") =/= nomatch of
                true ->
                    index_in(Text);
                false ->
                    false
            end
    end.

index_in(Text) ->
    case string:find(Text, "'" ++ ?UNIQUE_MESSAGES ++ "'") of
        nomatch ->
            case string:find(Text, "'" ++ ?UNIQUE_STREAMS ++ "'") of
                nomatch ->
                    {ok, other};
                _ ->
                    {ok, ?UNIQUE_STREAMS}
            end;
        _ ->
            {ok, ?UNIQUE_MESSAGES}
    end.

rollback_open(Conn) ->
    _ = odbc:sql_query(
        Conn,
        "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION",
        timeout()
    ),
    ok.

native_code({sql, Native, _}) when is_integer(Native) ->
    Native;
native_code({_State, Native, _}) when is_integer(Native) ->
    Native;
native_code(_) ->
    undefined.

error_text({sql, _Native, Text}) ->
    text(Text);
error_text({_State, _Native, Text}) ->
    text(Text);
error_text(Text) when is_list(Text); is_binary(Text) ->
    text(Text);
error_text(Other) ->
    lists:flatten(io_lib:format("~p", [Other])).

server_message(Text) ->
    case string:find(Text, "[SQL Server]") of
        nomatch ->
            string:trim(Text);
        Found ->
            string:trim(string:slice(Found, length("[SQL Server]")))
    end.

text(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            binary_to_list(Bin)
    end;
text(List) when is_list(List) ->
    case io_lib:printable_list(List) of
        true ->
            List;
        false ->
            lists:flatten(io_lib:format("~p", [List]))
    end;
text(Other) ->
    lists:flatten(io_lib:format("~p", [Other])).

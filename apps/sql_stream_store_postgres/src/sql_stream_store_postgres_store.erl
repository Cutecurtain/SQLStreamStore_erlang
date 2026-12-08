%%%-------------------------------------------------------------------
%% @doc Postgres stream store.
%%
%% SQL functions own append, idempotency, expected version, delete, read,
%% and scavenge. This module binds parameters, filters expired messages,
%% and maps errors.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").
-include_lib("epgsql/include/epgsql.hrl").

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
    get_schema_creation_script/1
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

%% Append is the only caller. Tests call it to prove one 40P01 retry.
-export([append_with_retry/1]).

-define(INT_MAX, 2147483647).
-define(LONG_MAX, 9223372036854775807).
-define(READ_ALL_RELOAD_MS, 3000).
-define(CALL_TIMEOUT, infinity).
%% DeterministicGuidGenerator namespace from MetadataMessageIdGenerator.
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

create_schema_if_not_exists(Store) ->
    call(pid(Store), create_schema).

drop_all(Store) ->
    call(pid(Store), drop_all).

check_schema(Store) ->
    call(pid(Store), check_schema).

get_schema_creation_script(Store) ->
    call(pid(Store), get_schema_creation_script).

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
dispatch(get_schema_creation_script, State) ->
    do_schema_script(State);
dispatch(not_implemented, _State) ->
    {error, not_implemented};
dispatch({append, StreamId, ExpectedVersion, Messages}, State) ->
    append(State, StreamId, ExpectedVersion, Messages);
dispatch({delete_stream, StreamId, ExpectedVersion}, State) ->
    do_delete_stream(State, StreamId, ExpectedVersion);
dispatch({delete_message, StreamId, MessageId}, State) ->
    do_delete_message(State, StreamId, MessageId);
dispatch({set_stream_metadata, StreamId, Expected, MaxAge, MaxCount, Meta}, State) ->
    do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, Meta);
dispatch({get_stream_metadata, StreamId}, State) ->
    do_get_stream_metadata(State, StreamId);
dispatch({list_streams, Pattern, MaxCount, Token}, State) ->
    do_list_streams(State, Pattern, MaxCount, Token);
dispatch({read_stream, StreamId, FromVersion, MaxCount, Direction, Prefetch}, State) ->
    read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch);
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

do_create_schema(State) ->
    Schema = schema_bin(State),
    with_connection(State, fun(Conn) ->
        sql_stream_store_postgres_schema:create(Conn, Schema)
    end).

do_drop_all(State) ->
    Schema = schema_bin(State),
    with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            sql_stream_store_postgres_schema:drop(C, Schema)
        end, [{reraise, true}])
    end).

do_check_schema(State) ->
    Sql = "SELECT " ++ schema(State) ++ ".read_schema_version()",
    case with_connection(State, fun(Conn) -> equery(Conn, Sql, []) end) of
        {ok, _, [{Version}]} ->
            Current = schema_version(Version),
            Expected = ?SCHEMA_VERSION,
            {ok, #{
                current_version => Current,
                expected_version => Expected,
                is_match => Current =:= Expected
            }};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_schema_version, Other}}
    end.

do_schema_script(State) ->
    Priv = code:priv_dir(sql_stream_store_postgres),
    sql_stream_store_scripts:create_schema(Priv, schema_bin(State)).

schema_version(Version) when is_integer(Version) ->
    Version;
schema_version(Version) when is_binary(Version) ->
    binary_to_integer(Version);
schema_version(Version) when is_float(Version) ->
    trunc(Version).

schema_bin(#{schema := Schema}) when is_binary(Schema) ->
    Schema;
schema_bin(#{schema := Schema}) when is_list(Schema) ->
    list_to_binary(Schema).

append(State, _StreamId, ExpectedVersion, []) when ExpectedVersion >= 0 ->
    case read_head(State) of
        {ok, Position} ->
            {ok, #append_result{current_version = ExpectedVersion, current_position = Position}};
        {error, _} = Error ->
            Error
    end;
append(State, StreamId, ExpectedVersion, Messages) ->
    Info = sql_stream_store_postgres_stream_id:info(StreamId),
    Params = [
        maps:get(id, Info),
        maps:get(id_original, Info),
        maps:get(metadata_id, Info),
        ExpectedVersion,
        utc_timestamp(State),
        [encode_message(Message) || Message <- Messages]
    ],
    Sql = function_sql(State, "append_to_stream",
        "$1::char(42), $2::varchar, $3::char(42), $4::int, $5::timestamp, $6::" ++
            schema(State) ++ ".new_stream_message[]"),
    %% One retry, on a new connection. equery/3 does not retry. A second
    %% deadlock is returned. Delete, read, and set-metadata do not use this.
    case append_with_retry(fun() ->
        with_connection(State, fun(Conn) ->
            equery(Conn, "SELECT current_version, current_position FROM " ++ Sql, Params)
        end)
    end) of
        {ok, _, [{Version, Position}]} ->
            %% Scavenge runs after the append commits. A failure is logged
            %% and does not fail the append, matching PostgresStreamStore.
            ok = maybe_scavenge(State, Info),
            {ok, #append_result{current_version = Version, current_position = Position}};
        {error, _} = Error ->
            Error
    end.

%% C# retries while retryCount < 2: the first 40P01 opens a new connection
%% and tries once more. The fun owns the connection. A second deadlock, and
%% any other error, is returned as-is.
append_with_retry(Fun) when is_function(Fun, 0) ->
    append_with_retry(Fun, 0).

append_with_retry(Fun, Attempt) when Attempt < 1 ->
    case Fun() of
        {error, deadlock} ->
            append_with_retry(Fun, Attempt + 1);
        Other ->
            Other
    end;
append_with_retry(Fun, _Attempt) ->
    Fun().

do_delete_stream(State, StreamId, ExpectedVersion) ->
    Info = sql_stream_store_postgres_stream_id:info(StreamId),
    case with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            ok = delete_one(State, C, Info, ExpectedVersion),
            Meta = #{
                id => maps:get(metadata_id, Info),
                id_original => maps:get(metadata_id_original, Info)
            },
            ok = delete_one(State, C, Meta, ?EXPECTED_VERSION_ANY),
            ok
        end, [{reraise, false}])
    end) of
        ok ->
            ok;
        {rollback, wrong_expected_version} ->
            {error, wrong_expected_version};
        {rollback, Reason} ->
            {error, Reason};
        {error, _} = Error ->
            Error
    end.

do_delete_message(State, StreamId, MessageId) ->
    Info = sql_stream_store_postgres_stream_id:info(StreamId),
    case with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            delete_messages(State, C, Info, [MessageId])
        end, [{reraise, false}])
    end) of
        ok ->
            ok;
        {rollback, Reason} ->
            {error, Reason};
        {error, _} = Error ->
            Error
    end.

delete_messages(State, Conn, Info, MessageIds) ->
    Disabled = deletion_tracking_disabled(State),
    {DeletedId, DeletedOriginal, Messages} = deleted_message_params(Info, MessageIds, Disabled),
    Params = [
        maps:get(id, Info),
        MessageIds,
        Disabled,
        DeletedId,
        DeletedOriginal,
        utc_timestamp(State),
        Messages
    ],
    Sql = function_sql(State, "delete_stream_messages",
        "$1::char(42), $2::uuid[], $3::boolean, $4::char(42), $5::varchar, $6::timestamp, $7::" ++
            schema(State) ++ ".new_stream_message[]"),
    exec_void(Conn, Sql, Params).

deleted_message_params(_Info, _MessageIds, true) ->
    {null, null, null};
deleted_message_params(Info, MessageIds, false) ->
    Deleted = sql_stream_store_postgres_stream_id:deleted(),
    Original = maps:get(id_original, Info),
    Messages = [
        {new_uuid(), ?MESSAGE_DELETED_TYPE, message_deleted_json(Original, Id), null}
        || Id <- MessageIds
    ],
    {maps:get(id, Deleted), maps:get(id_original, Deleted), Messages}.

delete_one(State, Conn, Info, ExpectedVersion) ->
    Disabled = deletion_tracking_disabled(State),
    {DeletedId, DeletedOriginal, Message} = case Disabled of
        true ->
            {null, null, null};
        false ->
            Deleted = sql_stream_store_postgres_stream_id:deleted(),
            Original = maps:get(id_original, Info),
            {
                maps:get(id, Deleted),
                maps:get(id_original, Deleted),
                {new_uuid(), ?STREAM_DELETED_TYPE, stream_deleted_json(Original), null}
            }
    end,
    Params = [
        maps:get(id, Info),
        ExpectedVersion,
        utc_timestamp(State),
        Disabled,
        DeletedId,
        DeletedOriginal,
        Message
    ],
    Sql = function_sql(State, "delete_stream",
        "$1::char(42), $2::int, $3::timestamp, $4::boolean, $5::char(42), $6::varchar, $7::" ++
            schema(State) ++ ".new_stream_message"),
    exec_void(Conn, Sql, Params).

exec_void(Conn, Sql, Params) ->
    case equery(Conn, "SELECT " ++ Sql, Params) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        {error, Reason} ->
            throw(Reason)
    end.

deletion_tracking_disabled(#{disable_deletion_tracking := true}) ->
    true;
deletion_tracking_disabled(#{disable_deletion_tracking := Ref}) when is_reference(Ref) ->
    atomics:get(Ref, 1) =:= 1;
deletion_tracking_disabled(_) ->
    false.

stream_deleted_json(StreamId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary, "}">>.

message_deleted_json(StreamId, MessageId) ->
    <<"{\"StreamId\":", (sql_stream_store_json:string(StreamId))/binary,
      ",\"MessageId\":", (sql_stream_store_json:string(MessageId))/binary, "}">>.

%% `$deleted` is allowed. Any other leading `$` is rejected, matching
%% StreamStoreBase.SetStreamMetadata / GetStreamMetadata.
metadata_info(<<"$deleted">> = StreamId) ->
    sql_stream_store_postgres_stream_id:storage(StreamId);
metadata_info(StreamId) ->
    sql_stream_store_postgres_stream_id:info(StreamId).

do_set_stream_metadata(State, StreamId, Expected, MaxAge, MaxCount, MetadataJson) ->
    Info = metadata_info(StreamId),
    Json = metadata_json(maps:get(id_original, Info), MaxAge, MaxCount, MetadataJson),
    MessageId = metadata_message_id(maps:get(metadata_id_original, Info), Expected, Json),
    Message = {MessageId, ?STREAM_METADATA_TYPE, Json, null},
    Params = [
        maps:get(id, Info),
        maps:get(metadata_id, Info),
        sql_stream_store_postgres_stream_id:pad_char42(maps:get(metadata_id_original, Info)),
        sql_int(MaxAge),
        sql_int(MaxCount),
        Expected,
        utc_timestamp(State),
        Message
    ],
    Sql = function_sql(State, "set_stream_metadata",
        "$1::char(42), $2::char(42), $3::char(42), $4::int, $5::int, $6::int, $7::timestamp, $8::" ++
            schema(State) ++ ".new_stream_message"),
    case with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            case equery(C, "SELECT " ++ Sql, Params) of
                {ok, _, [{Version}]} ->
                    Version;
                {error, Reason} ->
                    throw(Reason)
            end
        end, [{reraise, false}])
    end) of
        Version when is_integer(Version) ->
            %% Set-metadata always awaits scavenge. The async flag is append only.
            ok = scavenge(State, Info),
            {ok, #set_stream_metadata_result{current_version = Version}};
        {rollback, wrong_expected_version} ->
            {error, wrong_expected_version};
        {rollback, Reason} ->
            {error, Reason};
        {error, _} = Error ->
            Error
    end.

do_get_stream_metadata(State, StreamId) ->
    Info = metadata_info(StreamId),
    Original = maps:get(id_original, Info),
    case read_stream(State, maps:get(metadata_id_original, Info), ?STREAM_VERSION_END, 1, backward, true) of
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

%% PascalCase keys. SQL reads `json_data::json->>'MaxAge'` and `->>'MaxCount'`.
%% Field order is fixed so the deterministic message id is stable.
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

%% UUID v5 over the metadata stream's original id, expected version, and JSON.
%% Matches MetadataMessageIdGenerator / DeterministicGuidGenerator.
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

%% Fixture sets scavenge_asynchronously to false. Production default is true.
maybe_scavenge(State, Info) ->
    case maps:get(scavenge_asynchronously, State, true) of
        true ->
            spawn(fun() -> scavenge(State, Info) end),
            ok;
        false ->
            scavenge(State, Info)
    end.

scavenge(State, Info) ->
    case is_deleted(Info) of
        true ->
            ok;
        false ->
            try do_scavenge(State, Info) of
                ok ->
                    ok;
                Other ->
                    log_scavenge_failure(Info, Other),
                    ok
            catch
                Class:Reason:Stack ->
                    log_scavenge_failure(Info, {Class, Reason, Stack}),
                    ok
            end
    end.

do_scavenge(State, Info) ->
    Sql = function_sql(State, "scavenge", "$1::char(42)"),
    case with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            case equery(C, "SELECT message_id FROM " ++ Sql, [maps:get(id, Info)]) of
                {ok, _, Rows} ->
                    case [normalize_uuid(Id) || {Id} <- Rows] of
                        [] ->
                            ok;
                        Ids ->
                            delete_messages(State, C, Info, Ids)
                    end;
                {error, Reason} ->
                    throw(Reason)
            end
        end, [{reraise, false}])
    end) of
        ok ->
            ok;
        {rollback, Reason} ->
            {error, Reason};
        {error, _} = Error ->
            Error
    end.

is_deleted(Info) ->
    maps:get(id, Info) =:= maps:get(id, sql_stream_store_postgres_stream_id:deleted()).

log_scavenge_failure(Info, Reason) ->
    logger:warning(
        "Scavenge attempt failed on stream ~p. Another attempt will be made when this stream is written to. ~p",
        [maps:get(id_original, Info), Reason]
    ).

normalize_uuid(Bin) when is_binary(Bin) ->
    Bin;
normalize_uuid(List) when is_list(List) ->
    unicode:characters_to_binary(List).

%% Continuation tokens are id_internal values. An unparsable token starts at -1,
%% matching PostgresStreamStore.ListStreamsInternal.
do_list_streams(State, Pattern, MaxCount, Token) ->
    After = after_id(Token),
    {Name, Params} = list_query(Pattern, MaxCount, After),
    Sql = "SELECT stream_id, id_internal FROM " ++ function_sql(State, Name, list_casts(Pattern)),
    case with_connection(State, fun(Conn) ->
        equery(Conn, Sql, Params)
    end) of
        {error, _} = Error ->
            Error;
        {ok, _, Rows} when is_list(Rows) ->
            {Ids, Last} = take_list(Rows, After),
            {ok, list_page(Pattern, MaxCount, integer_to_binary(Last), Ids)};
        Other ->
            {error, {unexpected_list, Other}}
    end.

list_query(anything, MaxCount, After) ->
    {"list_streams", [MaxCount, After]};
list_query({starts_with, Pattern}, MaxCount, After) ->
    {"list_streams_starting_with", [Pattern, MaxCount, After]};
list_query({ends_with, Pattern}, MaxCount, After) ->
    {"list_streams_ending_with", [Pattern, MaxCount, After]}.

list_casts(anything) ->
    "$1::int, $2::int";
list_casts({starts_with, _}) ->
    "$1::varchar, $2::int, $3::int";
list_casts({ends_with, _}) ->
    "$1::varchar, $2::int, $3::int".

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
        fun({StreamId, IdInternal}, {Ids, _Last}) ->
            {Ids ++ [null_bin(StreamId)], IdInternal}
        end,
        {[], After},
        Rows
    ).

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
    sql_stream_store:list_streams(sql_stream_store:store(?MODULE, Pid), Pattern, MaxCount, Token).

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
    %% Reads allow `$deleted`. Append and delete still reject a leading `$`.
    Info = sql_stream_store_postgres_stream_id:storage(StreamId),
    Count = normalize_count(MaxCount),
    SqlVersion = case FromVersion of
        ?STREAM_VERSION_END ->
            ?INT_MAX;
        _ ->
            FromVersion
    end,
    Forwards = Direction =:= forward,
    Params = [maps:get(id, Info), Count + 1, SqlVersion, Forwards, Prefetch],
    Sql = function_sql(State, "read",
        "$1::char(42), $2::int, $3::int, $4::boolean, $5::boolean"),
    case with_connection(State, fun(Conn) ->
        epgsql:with_transaction(Conn, fun(C) ->
            {ok, _, Cursors} = epgsql:equery(C, "SELECT " ++ Sql, Params),
            [fetch_cursor(C, Name) || {Name} <- Cursors]
        end, [{reraise, true}])
    end) of
        {error, _} = Error ->
            Error;
        Results when is_list(Results) ->
            build_page(State, Info, FromVersion, Count, Direction, Prefetch, Results);
        Other ->
            {error, {unexpected_read, Other}}
    end.

read_head(State) ->
    scalar_or_end(State, schema(State) ++ ".read_head_position()", []).

read_stream_head(State, Kind, StreamId) ->
    %% Head reads allow `$deleted`. C# only rejects null. Append and delete
    %% still use info/1, which rejects a leading `$`.
    Info = sql_stream_store_postgres_stream_id:storage(StreamId),
    {Name, Cast} = case Kind of
        position ->
            {"read_stream_head_position", "$1::char(42)"};
        version ->
            {"read_stream_head_version", "$1::char(42)"}
    end,
    scalar_or_end(State, function_sql(State, Name, Cast), [maps:get(id, Info)]).

scalar_or_end(State, Sql, Params) ->
    case with_connection(State, fun(Conn) ->
        equery(Conn, "SELECT " ++ Sql, Params)
    end) of
        {ok, _, [{null}]} ->
            {ok, ?POSITION_END};
        {ok, _, [{Value}]} when is_integer(Value) ->
            {ok, Value};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_scalar, Other}}
    end.

%% Read-all is a table-returning function, not a refcursor. Forwards reloads
%% once per detected gap, matching ReadonlyStreamStoreBase.ReadAllForwards.
%% Postgres disables the metadata cache, so page-level FilterExpired is a no-op.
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
    logger:info("ReadAllForwards: gap detected in position, reloading after ~pms", [reload_ms(State)]),
    notify_gap(State),
    timer:sleep(reload_ms(State)),
    read_all_internal(State, From, Max, forward, Prefetch).

notify_gap(#{on_read_all_gap := Fun}) when is_function(Fun, 0) ->
    Fun();
notify_gap(_) ->
    ok.

reload_ms(#{read_all_reload_ms := Ms}) when is_integer(Ms), Ms >= 0 ->
    Ms;
reload_ms(_) ->
    ?READ_ALL_RELOAD_MS.

read_all_internal(State, From, MaxCount, Direction, Prefetch) ->
    Count = normalize_count(MaxCount),
    Params = [Count + 1, sql_ordinal(Direction, From), Direction =:= forward, Prefetch],
    Sql = function_sql(State, "read_all", "$1::int, $2::bigint, $3::boolean, $4::boolean"),
    case with_connection(State, fun(Conn) ->
        equery(Conn, "SELECT * FROM " ++ Sql, Params)
    end) of
        {error, _} = Error ->
            Error;
        {ok, _, Rows} when is_list(Rows) ->
            build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Rows);
        {ok, _, _, Rows} when is_list(Rows) ->
            build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Rows);
        Other ->
            {error, {unexpected_read_all, Other}}
    end.

sql_ordinal(backward, ?POSITION_END) ->
    ?LONG_MAX;
sql_ordinal(_Direction, From) ->
    From.

build_all_page(_State, From, _Count, MaxCount, forward, Prefetch, []) ->
    {ok, empty_all_page(From, From, forward, MaxCount, Prefetch)};
build_all_page(_State, _From, _Count, MaxCount, backward, Prefetch, []) ->
    {ok, empty_all_page(?POSITION_START, ?POSITION_START, backward, MaxCount, Prefetch)};
build_all_page(State, From, Count, MaxCount, Direction, Prefetch, Rows) ->
    Decoded = [decode_all_row(Row) || Row <- Rows],
    {Kept, IsEnd, LastFetched} = take_all(Decoded, Count),
    %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
    Filtered = filter_expired(State, Kept, Prefetch),
    {PageFrom, Next} = all_positions(Direction, From, Filtered, LastFetched, Kept, IsEnd),
    {ok, all_page(PageFrom, Next, IsEnd, Direction, MaxCount, Prefetch, Filtered)}.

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

take_all(Decoded, Count) when length(Decoded) =:= Count + 1 ->
    {lists:sublist(Decoded, Count), false, position_of(lists:last(Decoded))};
take_all(Decoded, _Count) ->
    {Decoded, true, position_of(lists:last(Decoded))}.

position_of({#stream_message{position = Position}, _MaxAge}) ->
    Position.

%% Forwards next is the last kept position + 1. An empty filtered forwards
%% page that is not the end uses the last position of the unfiltered page
%% (the count+1 probe already dropped) + 1. The next read starts at the
%% probe, not after it. Returning `From` reads this page again. An empty
%% filtered backwards page keeps `{0, LastFetched}`. A page that kept at
%% least one message is unchanged.
all_positions(forward, From, [], _LastFetched, Kept, false) when Kept =/= [] ->
    {From, position_of(lists:last(Kept)) + 1};
all_positions(forward, From, [], _LastFetched, _Kept, _IsEnd) ->
    {From, From};
all_positions(forward, From, Filtered, _LastFetched, _Kept, _IsEnd) ->
    {From, (lists:last(Filtered))#stream_message.position + 1};
all_positions(backward, _From, [], LastFetched, _Kept, _IsEnd) ->
    {0, LastFetched};
all_positions(backward, _From, [First | _], LastFetched, _Kept, _IsEnd) ->
    {First#stream_message.position, LastFetched}.

decode_all_row(Row) ->
    MaxAge = case tuple_size(Row) >= 9 of
        true ->
            element(9, Row);
        false ->
            null
    end,
    {decode_message(Row), MaxAge}.

filter_expired(State, Items, Prefetch) ->
    Now = now_microseconds(State),
    lists:filtermap(
        fun({Message, MaxAge}) ->
            case expired(Message, MaxAge, Now) of
                true ->
                    purge_expired(State, Message),
                    false;
                false ->
                    {true, finalize_message(State, Message, Prefetch)}
            end
        end,
        Items
    ).

expired(#stream_message{stream_id = <<$$, _/binary>>}, _MaxAge, _Now) ->
    false;
expired(_Message, MaxAge, _Now) when MaxAge =:= null; MaxAge =:= undefined; not is_integer(MaxAge) ->
    false;
expired(_Message, MaxAge, _Now) when MaxAge =< 0 ->
    false;
expired(#stream_message{created_utc = Created}, MaxAge, Now) ->
    Created + MaxAge * 1000000 =< Now.

%% Called from inside the store process. Use the delete implementation
%% directly; gen_server:call would deadlock.
purge_expired(State, #stream_message{stream_id = StreamId, message_id = MessageId}) ->
    try do_delete_message(State, StreamId, MessageId) of
        ok ->
            ok;
        {error, Reason} ->
            logger:warning(
                "Failed to purge expired message ~p on ~p: ~p",
                [MessageId, StreamId, Reason]
            ),
            ok
    catch
        Class:Reason:Stack ->
            logger:warning(
                "Failed to purge expired message ~p on ~p: ~p:~p ~p",
                [MessageId, StreamId, Class, Reason, Stack]
            ),
            ok
    end.

finalize_message(_State, Message, true) ->
    Message;
finalize_message(State, #stream_message{stream_id = StreamId, stream_version = Version} = Message, false) ->
    Padded = maps:get(id, sql_stream_store_postgres_stream_id:storage(StreamId)),
    Message#stream_message{
        json_data = undefined,
        get_json_data = fun() -> read_json_data(State, Padded, Version) end
    }.

read_json_data(State, StreamId, Version) ->
    Sql = function_sql(State, "read_json_data", "$1::char(42), $2::int"),
    case with_connection(State, fun(Conn) ->
        equery(Conn, "SELECT " ++ Sql, [StreamId, Version])
    end) of
        {ok, _, [{null}]} ->
            {ok, undefined};
        {ok, _, [{Json}]} ->
            {ok, null_bin(Json)};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_json, Other}}
    end.

now_microseconds(#{get_utc_now := Fun}) when is_function(Fun, 0) ->
    Fun();
now_microseconds(_) ->
    erlang:system_time(microsecond).

build_page(State, Info, FromVersion, Count, Direction, Prefetch, [InfoRows, MessageRows]) ->
    case InfoRows of
        [] ->
            {ok, stream_not_found_page(Info, FromVersion, Direction)};
        [InfoRow | _] ->
            {LastVersion, LastPosition, MaxAge} = info_row(InfoRow),
            Raw = [decode_message(Row) || Row <- MessageRows],
            {PageMessages, IsEnd} = take_page(Raw, Count),
            %% Max age comes from the stream row, as PostgresStreamStore.Read does.
            %% Filter after the count+1 split. `is_end` stays the unfiltered answer.
            Filtered = filter_expired(
                State,
                [{Message, MaxAge} || Message <- PageMessages],
                Prefetch
            ),
            Next = next_version(Direction, Filtered, LastVersion, PageMessages, IsEnd),
            Original = maps:get(id_original, Info),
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
                read_next = fun() ->
                    read_stream(State, Original, Next, Count, Direction, Prefetch)
                end
            },
            {ok, Page}
    end;
build_page(_State, _Info, _From, _Count, _Direction, _Prefetch, Results) ->
    {error, {unexpected_read, Results}}.

stream_not_found_page(Info, FromVersion, Direction) ->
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
            {ok, stream_not_found_page(Info, FromVersion, Direction)}
        end
    }.

take_page(Messages, Count) when length(Messages) =:= Count + 1 ->
    {lists:sublist(Messages, Count), false};
take_page(Messages, _Count) ->
    {Messages, true}.

%% A kept message uses that version. Forwards, filtered empty, not the
%% end: last version of the unfiltered page + 1. Not the stream head.
%% The probe stays for the next read. Backwards empty stays the end sentinel.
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

info_row({Version, Position, MaxAge}) ->
    {Version, null_int(Position, ?POSITION_END), MaxAge};
info_row(Row) when is_tuple(Row), tuple_size(Row) >= 2 ->
    {element(1, Row), null_int(element(2, Row), ?POSITION_END), undefined}.

null_int(null, Default) ->
    Default;
null_int(undefined, Default) ->
    Default;
null_int(Value, _Default) ->
    Value.

decode_message(Row) ->
    StreamId = element(1, Row),
    MessageId = element(2, Row),
    Version = element(3, Row),
    Position = element(4, Row),
    Created = element(5, Row),
    Type = element(6, Row),
    Metadata = metadata_value(null_bin(element(7, Row))),
    JsonData = case tuple_size(Row) >= 8 of
        true ->
            null_bin(element(8, Row));
        false ->
            undefined
    end,
    #stream_message{
        stream_id = StreamId,
        message_id = MessageId,
        stream_version = Version,
        position = Position,
        created_utc = timestamp_to_microseconds(Created),
        type = Type,
        json_metadata = Metadata,
        json_data = JsonData
    }.

null_bin(null) ->
    undefined;
null_bin(undefined) ->
    undefined;
null_bin(Bin) when is_binary(Bin) ->
    Bin.

%% JSONB cannot store a raw empty binary. Omitted user metadata is written
%% as the JSON string `""` and read back as `<<>>`. SQL NULL stays
%% `undefined`, so deletion and set-metadata are unchanged.
metadata_value(<<"\"\"">>) ->
    <<>>;
metadata_value(Other) ->
    Other.

encode_message(#new_stream_message{
    message_id = MessageId,
    type = Type,
    json_data = JsonData,
    json_metadata = JsonMetadata
}) ->
    {MessageId, Type, JsonData, empty_json(JsonMetadata)}.

%% `NewStreamMessage` stores a null metadata argument as "". Bind `<<>>`,
%% not SQL NULL. Deletion and set-metadata pass `null` themselves and do
%% not call this. The codec sends JSON `""` because the column is jsonb.
empty_json(undefined) ->
    <<>>;
empty_json(null) ->
    <<>>;
empty_json(Json) ->
    Json.

with_connection(#{connect := Connect}, Fun) ->
    case Connect() of
        {ok, Conn} ->
            try
                ok = register_codec(Conn),
                Fun(Conn)
            after
                epgsql:close(Conn)
            end;
        {error, _} = Error ->
            Error
    end.

register_codec(Conn) ->
    case epgsql:update_type_cache(Conn, [{sql_stream_store_postgres_codec, []}]) of
        {ok, _} ->
            ok;
        {error, Reason} ->
            error({codec, Reason})
    end.

%% 40P01 is returned. Only append_with_retry/1 tries again, and only for
%% append. Delete, read, and set-metadata must not retry here.
equery(Conn, Sql, Params) ->
    case epgsql:equery(Conn, Sql, Params) of
        {error, #error{code = <<"40P01">>}} ->
            {error, deadlock};
        {error, #error{message = Message}} ->
            case binary:match(Message, <<"WrongExpectedVersion">>) of
                nomatch ->
                    {error, {sql, Message}};
                _ ->
                    {error, wrong_expected_version}
            end;
        Other ->
            Other
    end.

function_sql(State, Name, Args) ->
    schema(State) ++ "." ++ Name ++ "(" ++ Args ++ ")".

schema(#{schema := Schema}) when is_binary(Schema) ->
    binary_to_list(Schema);
schema(#{schema := Schema}) when is_list(Schema) ->
    Schema.

fetch_cursor(Conn, Name) when is_binary(Name) ->
    Sql = <<"FETCH ALL IN \"", Name/binary, "\"">>,
    case epgsql:equery(Conn, Sql, []) of
        {ok, _Columns, Rows} ->
            Rows;
        {ok, _Count, _Columns, Rows} ->
            Rows;
        {error, #error{message = Message}} ->
            error({sql, Message})
    end.

normalize_count(Count) when Count >= ?INT_MAX ->
    ?INT_MAX - 1;
normalize_count(Count) ->
    Count.

utc_timestamp(#{get_utc_now := Fun}) ->
    microseconds_to_timestamp(Fun()).

microseconds_to_timestamp(Micro) when is_integer(Micro) ->
    Seconds = Micro div 1000000,
    Rest = Micro rem 1000000,
    {{Y, M, D}, {H, Min, S}} = calendar:system_time_to_universal_time(Seconds, second),
    {{Y, M, D}, {H, Min, S + Rest / 1000000}}.

timestamp_to_microseconds({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, trunc(S)}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    Fraction = round((S - trunc(S)) * 1000000),
    (Seconds - Epoch) * 1000000 + Fraction;
timestamp_to_microseconds(null) ->
    0;
timestamp_to_microseconds(undefined) ->
    0.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

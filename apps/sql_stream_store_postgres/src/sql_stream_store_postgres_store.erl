%%%-------------------------------------------------------------------
%% @doc Postgres stream store.
%%
%% SQL functions own append, idempotency, expected version, and read.
%% This module binds parameters and maps errors.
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
    dispose/1
]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(INT_MAX, 2147483647).
-define(CALL_TIMEOUT, infinity).

start(Settings) ->
    gen_server:start_link(?MODULE, Settings, []).

append_to_stream(Pid, StreamId, ExpectedVersion, Messages) ->
    call(Pid, {append, StreamId, ExpectedVersion, Messages}).

delete_stream(Pid, StreamId, ExpectedVersion) ->
    call(Pid, {delete_stream, StreamId, ExpectedVersion}).

delete_message(Pid, _StreamId, _MessageId) ->
    call(Pid, not_implemented).

set_stream_metadata(Pid, _StreamId, _Expected, _MaxAge, _MaxCount, _Meta) ->
    call(Pid, not_implemented).

read_stream_forwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream, StreamId, FromVersion, MaxCount, forward, Prefetch}).

read_stream_backwards(Pid, StreamId, FromVersion, MaxCount, Prefetch) ->
    call(Pid, {read_stream, StreamId, FromVersion, MaxCount, backward, Prefetch}).

read_all_forwards(Pid, _From, _Max, _Prefetch) ->
    call(Pid, not_implemented).

read_all_backwards(Pid, _From, _Max, _Prefetch) ->
    call(Pid, not_implemented).

read_head_position(Pid) ->
    call(Pid, read_head_position).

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

subscribe_to_stream(Pid, _Id, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    call(Pid, not_implemented).

subscribe_to_all(Pid, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    call(Pid, not_implemented).

dispose(Pid) ->
    gen_server:call(Pid, dispose, ?CALL_TIMEOUT).

call(Pid, Request) ->
    gen_server:call(Pid, Request, ?CALL_TIMEOUT).

init(Settings) ->
    {ok, Settings#{disposed => false}}.

handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    {reply, ok, State#{disposed => true}};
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

dispatch(not_implemented, _State) ->
    {error, not_implemented};
dispatch({append, StreamId, ExpectedVersion, Messages}, State) ->
    append(State, StreamId, ExpectedVersion, Messages);
dispatch({delete_stream, StreamId, ExpectedVersion}, State) ->
    do_delete_stream(State, StreamId, ExpectedVersion);
dispatch({read_stream, StreamId, FromVersion, MaxCount, Direction, Prefetch}, State) ->
    read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch);
dispatch(read_head_position, State) ->
    read_head(State);
dispatch(_Request, _State) ->
    {error, not_implemented}.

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
    case with_connection(State, fun(Conn) ->
        equery(Conn, "SELECT current_version, current_position FROM " ++ Sql, Params)
    end) of
        {ok, _, [{Version, Position}]} ->
            {ok, #append_result{current_version = Version, current_position = Position}};
        {error, _} = Error ->
            Error
    end.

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

delete_one(State, Conn, Info, ExpectedVersion) ->
    Deleted = sql_stream_store_postgres_stream_id:deleted(),
    Original = maps:get(id_original, Info),
    Message = {
        new_uuid(),
        ?STREAM_DELETED_TYPE,
        <<"{\"StreamId\":", (json_string(Original))/binary, "}">>,
        null
    },
    Params = [
        maps:get(id, Info),
        ExpectedVersion,
        utc_timestamp(State),
        false,
        maps:get(id, Deleted),
        maps:get(id_original, Deleted),
        Message
    ],
    Sql = function_sql(State, "delete_stream",
        "$1::char(42), $2::int, $3::timestamp, $4::boolean, $5::char(42), $6::varchar, $7::" ++
            schema(State) ++ ".new_stream_message"),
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

read_stream(State, StreamId, FromVersion, MaxCount, Direction, Prefetch) ->
    Info = sql_stream_store_postgres_stream_id:info(StreamId),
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
    Sql = schema(State) ++ ".read_head_position()",
    case with_connection(State, fun(Conn) ->
        epgsql:equery(Conn, "SELECT " ++ Sql, [])
    end) of
        {ok, _, [{null}]} ->
            {ok, ?POSITION_END};
        {ok, _, [{Position}]} when is_integer(Position) ->
            {ok, Position};
        {error, _} = Error ->
            Error
    end.

build_page(State, Info, FromVersion, Count, Direction, Prefetch, [InfoRows, MessageRows]) ->
    case InfoRows of
        [] ->
            {ok, stream_not_found_page(Info, FromVersion, Direction)};
        [InfoRow | _] ->
            {LastVersion, LastPosition, _MaxAge} = info_row(InfoRow),
            Raw = [decode_message(Row) || Row <- MessageRows],
            {PageMessages, IsEnd} = take_page(Raw, Count),
            Next = next_version(Direction, PageMessages, LastVersion),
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
                messages = PageMessages,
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

next_version(forward, [], LastVersion) ->
    LastVersion + 1;
next_version(forward, Messages, _LastVersion) ->
    (lists:last(Messages))#stream_message.stream_version + 1;
next_version(backward, [], _LastVersion) ->
    ?STREAM_VERSION_END;
next_version(backward, Messages, _LastVersion) ->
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
    Metadata = null_bin(element(7, Row)),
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

encode_message(#new_stream_message{
    message_id = MessageId,
    type = Type,
    json_data = JsonData,
    json_metadata = JsonMetadata
}) ->
    {MessageId, Type, JsonData, empty_json(JsonMetadata)}.

empty_json(<<>>) ->
    null;
empty_json(undefined) ->
    null;
empty_json(null) ->
    null;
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

json_string(Bin) ->
    Escaped = binary:replace(Bin, <<"\\">>, <<"\\\\">>, [global]),
    Escaped2 = binary:replace(Escaped, <<"\"">>, <<"\\\"">>, [global]),
    <<"\"", Escaped2/binary, "\"">>.

new_uuid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

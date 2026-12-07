%%%-------------------------------------------------------------------
%% @doc HTTP stream store.
%%
%% The gen_server owns the disposed flag. `checkout` is a short call.
%% The caller opens the socket after that call returns. HTTP inside
%% `gen_server:call` would deadlock a subscription callback that calls
%% the store again.
%%
%% `dispose/1` drops subscriptions and stops the notifier. It does not
%% stop the listener and it does not dispose the remote store. The
%% notifier stays `undefined` until a later phase subscribes.
%%
%% Delete stream and delete message are HTTP. A 404 on a stream read
%% is a page. `read_all_forwards` covers the delete cases. Metadata,
%% list, subscribe, and `read_all_backwards` stay `not_implemented`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_store).

-behaviour(gen_server).
-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    start_link/1,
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
-define(HAL_JSON, <<"application/hal+json">>).
-define(JSON, <<"application/json">>).
-define(EXPECTED, <<"SSS-ExpectedVersion">>).
-define(HEAD_POSITION, <<"sss-headposition">>).

-spec start_link(map()) -> {ok, pid()} | {error, badarg | term()}.
start_link(Options) when is_map(Options) ->
    case base_address(Options) of
        {ok, Base} ->
            gen_server:start_link(?MODULE, Options#{base_address => Base}, []);
        error ->
            {error, badarg}
    end;
start_link(_) ->
    {error, badarg}.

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

set_stream_metadata(Pid, _StreamId, _Expected, _MaxAge, _MaxCount, _Meta) ->
    not_implemented(Pid).

read_stream_forwards(Pid, StreamId, From, Max, Prefetch) ->
    read_stream(Pid, StreamId, From, Max, Prefetch, forward).

read_stream_backwards(Pid, StreamId, From, Max, Prefetch) ->
    read_stream(Pid, StreamId, From, Max, Prefetch, backward).

read_all_forwards(Pid, From, Max, Prefetch) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_read_all(From, Max, Prefetch, forward) of
                false ->
                    {error, badarg};
                true ->
                    do_read_all(Ctx, From, Max, Prefetch, forward)
            end
    end.

read_all_backwards(Pid, _From, _Max, _Prefetch) ->
    not_implemented(Pid).

read_head_position(Pid) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            do_head(Ctx)
    end.

read_stream_head_position(Pid, _StreamId) ->
    not_implemented(Pid).

read_stream_head_version(Pid, _StreamId) ->
    not_implemented(Pid).

get_stream_metadata(Pid, _StreamId) ->
    not_implemented(Pid).

list_streams(Pid, _Max, _Token) ->
    not_implemented(Pid).

list_streams(Pid, _Pattern, _Max, _Token) ->
    not_implemented(Pid).

subscribe_to_stream(Pid, _StreamId, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    not_implemented(Pid).

subscribe_to_all(Pid, _After, _Recv, _Drop, _CaughtUp, _Prefetch) ->
    not_implemented(Pid).

not_implemented(Pid) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, _Ctx} ->
            {error, not_implemented}
    end.

checkout(Pid) ->
    gen_server:call(Pid, checkout, ?CALL_TIMEOUT).

init(Options) ->
    {ok, #{
        disposed => false,
        base_address => maps:get(base_address, Options),
        get_utc_now => maps:get(get_utc_now, Options, undefined),
        log_name => maps:get(log_name, Options, undefined),
        subscriptions => [],
        notifier => undefined
    }}.

handle_call(Request, _From, #{disposed := true} = State) when Request =/= dispose ->
    {reply, {error, disposed}, State};
handle_call(dispose, _From, State) ->
    drop_subscriptions(State),
    {reply, ok, stop_notifier(State#{disposed => true, subscriptions => []})};
handle_call(checkout, _From, State) ->
    {reply, {ok, #{base_address => maps:get(base_address, State)}}, State};
handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    drop_subscriptions(State),
    _ = stop_notifier(State),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

drop_subscriptions(#{subscriptions := Subs}) ->
    lists:foreach(fun(Sub) ->
        sql_stream_store_subscription:dispose(Sub)
    end, Subs);
drop_subscriptions(_) ->
    ok.

stop_notifier(#{notifier := Pid} = State) when is_pid(Pid) ->
    sql_stream_store_notifier:stop(Pid),
    State#{notifier => undefined};
stop_notifier(State) ->
    State.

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
        is_boolean(Prefetch).

%% Space inside the id is rejected. A tab inside the id is not. Empty
%% and whitespace-only are rejected. The space check is the space
%% character only.
valid_stream_id(Id) when is_binary(Id), Id =/= <<>> ->
    not whitespace_only(Id) andalso binary:match(Id, <<" ">>) =:= nomatch;
valid_stream_id(_) ->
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

read_stream(Pid, StreamId, From, Max, Prefetch, Direction) ->
    case checkout(Pid) of
        {error, disposed} = Error ->
            Error;
        {ok, Ctx} ->
            case valid_read(StreamId, From, Max, Prefetch, Direction) of
                false ->
                    {error, badarg};
                true ->
                    do_read_stream(Ctx, StreamId, From, Max, Prefetch, Direction)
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
%% and `m` are not percent-encoded.
do_read_stream(#{base_address := Base}, StreamId, From, Max, Prefetch, Direction) ->
    Encoded = sql_stream_store_http_encode:encode_stream_id(StreamId),
    Path = iolist_to_binary([
        <<"streams/">>,
        Encoded,
        <<"?">>,
        read_query(Direction, From, Max, Prefetch)
    ]),
    Headers = [{<<"Accept">>, ?HAL_JSON}],
    case sql_stream_store_http_transport:request(Base, <<"GET">>, Path, Headers, <<>>) of
        {ok, #{status := 200, body := Body}} ->
            parse_stream_page(StreamId, Direction, Body, Prefetch);
        {ok, #{status := 404}} ->
            %% A missing stream is a page, not an error. From-version is
            %% the requested version. Do not parse the body. Do not throw.
            {ok, not_found_page(StreamId, From, Direction)};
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
do_read_all(#{base_address := Base}, From, Max, Prefetch, Direction) ->
    Path = iolist_to_binary([
        <<"stream?">>,
        read_query(Direction, From, Max, Prefetch)
    ]),
    Headers = [{<<"Accept">>, ?HAL_JSON}],
    case sql_stream_store_http_transport:request(Base, <<"GET">>, Path, Headers, <<>>) of
        {ok, #{status := 200, body := Body}} ->
            parse_all_page(Direction, Body, Prefetch);
        {ok, #{status := Status, body := Body}} when Status >= 400 ->
            {error, status_error(Status, Body)};
        {ok, _} ->
            {error, bad_response};
        {error, Reason} ->
            {error, Reason}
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
        read_next = fun() -> {error, not_implemented} end
    }.

%% The client already has the stream id. Do not require the body to
%% carry it. Embedded messages are position descending. Reverse a
%% forwards page. Do not reverse a backwards page.
parse_stream_page(StreamId, Direction, Body, Prefetch) ->
    case decode_object(Body) of
        {ok, Map} ->
            try build_page(StreamId, Direction, Map, Prefetch) of
                Page ->
                    {ok, Page}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

build_page(StreamId, Direction, Map, Prefetch) ->
    From = required_int(<<"fromStreamVersion">>, Map),
    Next = required_int(<<"nextStreamVersion">>, Map),
    LastVersion = required_int(<<"lastStreamVersion">>, Map),
    LastPosition = required_int(<<"lastStreamPosition">>, Map),
    IsEnd = required_bool(<<"isEnd">>, Map),
    Raw = embedded_messages(Map),
    Parsed = [parse_message(StreamId, Message, Prefetch) || Message <- Raw],
    Messages = case Direction of
        forward ->
            lists:reverse(Parsed);
        backward ->
            Parsed
    end,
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
        read_next = fun() -> {error, not_implemented} end
    }.

%% Forwards pages are reversed. Backwards pages are not. Embedded
%% messages are position descending. The message's own `streamId` is
%% the id. The page does not have one.
parse_all_page(Direction, Body, Prefetch) ->
    case decode_object(Body) of
        {ok, Map} ->
            try build_all_page(Direction, Map, Prefetch) of
                Page ->
                    {ok, Page}
            catch
                _:_ ->
                    {error, bad_response}
            end;
        error ->
            {error, bad_response}
    end.

build_all_page(Direction, Map, Prefetch) ->
    From = required_int(<<"fromPosition">>, Map),
    Next = required_int(<<"nextPosition">>, Map),
    IsEnd = required_bool(<<"isEnd">>, Map),
    Raw = embedded_messages(Map),
    Parsed = [parse_message(undefined, Message, Prefetch) || Message <- Raw],
    Messages = case Direction of
        forward ->
            lists:reverse(Parsed);
        backward ->
            Parsed
    end,
    #read_all_page{
        from_position = From,
        next_position = Next,
        is_end = IsEnd,
        direction = Direction,
        messages = Messages,
        read_next = fun() -> {error, not_implemented} end
    }.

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

parse_message(FallbackId, Map, _Prefetch) when is_map(Map) ->
    JsonData = payload_text(maps:find(<<"payload">>, Map)),
    JsonMeta = metadata_text(maps:find(<<"metadata">>, Map)),
    #stream_message{
        stream_id = message_stream_id(Map, FallbackId),
        message_id = required_bin(<<"messageId">>, Map),
        stream_version = required_int(<<"streamVersion">>, Map),
        position = required_int(<<"position">>, Map),
        created_utc = parse_utc(required_bin(<<"createdUtc">>, Map)),
        type = required_bin(<<"type">>, Map),
        json_metadata = JsonMeta,
        json_data = JsonData,
        get_json_data = fun() -> {ok, JsonData} end
    };
parse_message(_FallbackId, _Map, _Prefetch) ->
    error(bad_response).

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

%% Prefetch true: `payload` is an object. Re-encode compact. The fun
%% returns that text. An omitted payload is `undefined`, not a fun
%% that errors.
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

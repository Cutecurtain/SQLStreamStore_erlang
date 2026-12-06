%%%-------------------------------------------------------------------
%% @doc POST and DELETE `/streams/{streamId}`.
%%
%% Accept is required on POST before the body is read. DELETE does
%% not check Accept and does not pre-check `SSS-ExpectedVersion`.
%% The route segment is unescaped twice before the store. A bad `%`
%% is 500, type `UriFormatException`, and the store is not called.
%% A leading `$` is not pre-checked. The store returns that error.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_stream).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([append/2, delete/2]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(EMPTY_GUID, <<"00000000-0000-0000-0000-000000000000">>).
-define(EXPECTED_HEADER, <<"sss-expectedversion">>).

-spec append(binary(), map()) -> {integer(), map(), binary()}.
append(Segment, #{req := Req, state := #{store := Store}}) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            %% Body is read only after Accept has already passed.
            append_body(StreamId, read_body(Req), Req, Store)
    end.

-spec delete(binary(), map()) -> {integer(), map(), binary()}.
delete(Segment, #{req := Req, state := #{store := Store}}) ->
    case sql_stream_store_hal_parse:stream_id(Segment) of
        {error, uri_format} ->
            server_error(<<"UriFormatException">>);
        {ok, StreamId} ->
            %% No Accept check. No `< -3` pre-check. The store accepts
            %% `-4` on delete.
            Expected = expected_version(Req),
            case sql_stream_store:delete_stream(Store, StreamId, Expected) of
                ok ->
                    {204, #{}, <<>>};
                {error, Reason} ->
                    store_error(Reason, StreamId, Expected)
            end
    end.

append_body(StreamId, Body, Req, Store) ->
    case parse_append(Body) of
        {error, Response} ->
            Response;
        {ok, Messages} ->
            Expected = expected_version(Req),
            case Expected < ?EXPECTED_VERSION_NO_STREAM of
                true ->
                    %% Does not call the store.
                    bad_expected_version();
                false ->
                    case sql_stream_store:append_to_stream(Store, StreamId, Expected, Messages) of
                        {ok, Result} ->
                            appended(StreamId, Expected, Result, cowboy_req:path(Req));
                        {error, Reason} ->
                            store_error(Reason, StreamId, Expected)
                    end
            end
    end.

%% A JSON array is the batch. A JSON object is a one-element batch.
%% Anything else, including a string, number, null, or boolean, is
%% invalid. Parse failure, including empty and truncated bodies, has
%% no detail key. `[]` is a valid batch and is passed through.
parse_append(Body) ->
    try json:decode(Body) of
        List when is_list(List) ->
            parse_messages(List, 0, []);
        Map when is_map(Map) ->
            parse_messages([Map], 0, []);
        _ ->
            {error, invalid_json()}
    catch
        _:_ ->
            {error, json_reader()}
    end.

parse_messages([], _Index, Acc) ->
    {ok, lists:reverse(Acc)};
parse_messages([Item | Rest], Index, Acc) ->
    case parse_message(Item, Index) of
        {ok, Message} ->
            parse_messages(Rest, Index + 1, [Message | Acc]);
        {error, Response} ->
            {error, Response}
    end.

parse_message(Map, Index) when is_map(Map) ->
    case message_id(Map, Index) of
        {ok, MessageId} ->
            case type_field(Map, Index) of
                {ok, Type} ->
                    case json_data(Map, Index) of
                        {ok, Data} ->
                            case json_metadata(Map, Index) of
                                {ok, Meta} ->
                                    {ok, #new_stream_message{
                                        message_id = MessageId,
                                        type = Type,
                                        json_data = Data,
                                        json_metadata = Meta
                                    }};
                                {error, Response} ->
                                    {error, Response}
                            end;
                        {error, Response} ->
                            {error, Response}
                    end;
                {error, Response} ->
                    {error, Response}
            end;
        {error, Response} ->
            {error, Response}
    end;
parse_message(_Other, Index) ->
    {error, field(<<"messageId">>, Index, <<"was improperly formatted.">>)}.

message_id(Map, Index) ->
    case maps:find(<<"messageId">>, Map) of
        {ok, Bin} when is_binary(Bin) ->
            case sql_stream_store_hal_parse:parse_guid(Bin) of
                {ok, ?EMPTY_GUID} ->
                    {error, field(<<"messageId">>, Index, <<"was empty.">>)};
                {ok, Guid} ->
                    {ok, Guid};
                error ->
                    {error, field(<<"messageId">>, Index, <<"was improperly formatted.">>)}
            end;
        _ ->
            {error, field(<<"messageId">>, Index, <<"was improperly formatted.">>)}
    end.

%% Key present. `null` is not set. `""` is empty. A non-string is not
%% a type string, so it is not set. Do not let `""` through.
type_field(Map, Index) ->
    case maps:find(<<"type">>, Map) of
        error ->
            {error, field(<<"type">>, Index, <<"was not set.">>)};
        {ok, null} ->
            {error, field(<<"type">>, Index, <<"was not set.">>)};
        {ok, <<>>} ->
            {error, field(<<"type">>, Index, <<"was empty.">>)};
        {ok, Bin} when is_binary(Bin) ->
            {ok, Bin};
        {ok, _} ->
            {error, field(<<"type">>, Index, <<"was not set.">>)}
    end.

%% A JSON object. Missing, null, or any other JSON value is not set.
%% Do not return 500. Stored text is compact OTP JSON.
json_data(Map, Index) ->
    case maps:find(<<"jsonData">>, Map) of
        {ok, Data} when is_map(Data) ->
            {ok, iolist_to_binary(json:encode(Data))};
        _ ->
            {error, field(<<"jsonData">>, Index, <<"was not set.">>)}
    end.

%% A JSON object, or missing. Missing and JSON null become `<<>>`.
%% Any other value is improperly formatted. Do not return 500.
json_metadata(Map, Index) ->
    case maps:find(<<"jsonMetadata">>, Map) of
        error ->
            {ok, <<>>};
        {ok, null} ->
            {ok, <<>>};
        {ok, Meta} when is_map(Meta) ->
            {ok, iolist_to_binary(json:encode(Meta))};
        {ok, _} ->
            {error, field(<<"jsonMetadata">>, Index, <<"was improperly formatted.">>)}
    end.

%% int32, else any. Missing is any. A failed parse is not 400.
expected_version(Req) ->
    case cowboy_req:header(?EXPECTED_HEADER, Req) of
        undefined ->
            ?EXPECTED_VERSION_ANY;
        Value ->
            case sql_stream_store_hal_parse:int32(Value) of
                {ok, N} ->
                    N;
                error ->
                    ?EXPECTED_VERSION_ANY
            end
    end.

appended(StreamId, Expected, #append_result{current_version = Version, current_position = Position}, Path) ->
    Encoded = sql_stream_store_hal_parse:encode_stream_id(StreamId),
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"currentVersion">>, Version},
        {<<"currentPosition">>, Position},
        {<<"_links">>, sql_stream_store_hal_links:append_links(Path, Encoded)}
    ])),
    Headers0 = #{<<"content-type">> => ?HAL_JSON},
    case Expected of
        ?EXPECTED_VERSION_NO_STREAM ->
            %% Relative. Not absolute. The port is not in the handler.
            {201, Headers0#{<<"location">> => <<"../streams/", Encoded/binary>>}, Body};
        _ ->
            {200, Headers0, Body}
    end.

store_error(wrong_expected_version, StreamId, Expected) ->
    conflict(StreamId, Expected);
store_error(disposed, _StreamId, _Expected) ->
    server_error(<<"ObjectDisposedException">>);
store_error({badarg, _}, _StreamId, _Expected) ->
    server_error(<<"ArgumentException">>);
store_error(badarg, _StreamId, _Expected) ->
    server_error(<<"ArgumentException">>);
store_error(Reason, _StreamId, _Expected) ->
    server_error(type_name(Reason)).

%% HAL builds this from the id and the header. No trailing period.
%% The same sentence is used for delete. Do not ask the store for it.
conflict(StreamId, Expected) ->
    Detail = iolist_to_binary([
        <<"Append failed due to WrongExpectedVersion.Stream: ">>,
        StreamId,
        <<", Expected version: ">>,
        integer_to_binary(Expected)
    ]),
    problem(
        409,
        <<"WrongExpectedVersionException">>,
        <<"Wrong expected version.">>,
        Detail
    ).

bad_expected_version() ->
    Detail = iolist_to_binary([
        <<"Expected header 'SSS-ExpectedVersion' to have an expected version => ">>,
        integer_to_binary(?EXPECTED_VERSION_NO_STREAM),
        <<".">>
    ]),
    problem(400, <<"WrongExpectedVersionException">>, <<"Wrong expected version.">>, Detail).

invalid_json() ->
    problem(
        400,
        <<"InvalidAppendRequestException">>,
        <<"Bad format.">>,
        <<"Invalid json detected.">>
    ).

json_reader() ->
    problem(400, <<"JsonReaderException">>, <<"Bad format.">>).

field(Name, Index, Reason) ->
    Detail = iolist_to_binary([
        $',
        Name,
        <<"' at index ">>,
        integer_to_binary(Index),
        <<" ">>,
        Reason
    ]),
    problem(400, <<"InvalidAppendRequestException">>, <<"Bad format.">>, Detail).

problem(Status, Type, Title) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, Type},
        {<<"title">>, Title}
    ])),
    {Status, #{<<"content-type">> => ?HAL_JSON}, Body}.

problem(Status, Type, Title, Detail) ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, Type},
        {<<"title">>, Title},
        {<<"detail">>, Detail}
    ])),
    {Status, #{<<"content-type">> => ?HAL_JSON}, Body}.

server_error(Type) ->
    problem(500, Type, <<"Internal Server Error">>).

type_name(Reason) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
type_name(Reason) ->
    iolist_to_binary(io_lib:format("~0tp", [Reason])).

read_body(Req) ->
    read_body(Req, <<>>).

read_body(Req, Acc) ->
    case cowboy_req:read_body(Req) of
        {ok, Data, _Req1} ->
            <<Acc/binary, Data/binary>>;
        {more, Data, Req1} ->
            read_body(Req1, <<Acc/binary, Data/binary>>)
    end.

-module(postgres_bind_spike_SUITE).

%% Proves epgsql can bind CHAR(42) as bpchar and new_stream_message[].
%% Store code must not land until this passes.

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    char42_is_bpchar_and_padded/1,
    new_stream_message_array_round_trip/1,
    append_idempotent_with_padded_char/1
]).

-include_lib("epgsql/include/epgsql.hrl").

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [
        char42_is_bpchar_and_padded,
        new_stream_message_array_round_trip,
        append_idempotent_with_padded_char
    ].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_postgres_fixture:start(),
    Conn = maps:get(connection, Fixture),
    ok = create_schema(Conn),
    ok = register_codec(Conn),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_postgres_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

char42_is_bpchar_and_padded(Config) ->
    Conn = conn(Config),
    Guid = <<"00000000-0000-0000-0000-0000000000aa">>,
    Padded = pad_char42(Guid),
    42 = byte_size(Padded),
    {ok, _, [{TypeName}]} = epgsql:equery(
        Conn,
        "SELECT pg_typeof($1::char(42))::text",
        [Padded]
    ),
    true = is_binary(TypeName),
    true = binary:match(TypeName, <<"character">>) =/= nomatch,
    {ok, _, [{Stored, Length}]} = epgsql:equery(
        Conn,
        "SELECT $1::char(42), octet_length($1::char(42))",
        [Padded]
    ),
    42 = Length,
    Padded = Stored,
    %% Unpadded varchar is a different type. The store must not send it.
    {ok, _, [{VarcharType}]} = epgsql:equery(
        Conn,
        "SELECT pg_typeof($1::varchar)::text",
        [Guid]
    ),
    true = binary:match(VarcharType, <<"character varying">>) =/= nomatch,
    ok.

new_stream_message_array_round_trip(Config) ->
    Conn = conn(Config),
    MessageId = <<"00000000-0000-0000-0000-000000000001">>,
    Type = <<"type">>,
    JsonData = <<"{ \"data\": \"data\" }">>,
    JsonMetadata = <<"{ \"meta\": \"data\" }">>,
    Message = {MessageId, Type, JsonData, JsonMetadata},
    Sql = "SELECT $1::dbo.new_stream_message[]",
    {ok, _Cols, [{[Decoded]}]} = epgsql:equery(Conn, Sql, [[Message]]),
    {MessageId, Type, GotData, GotMeta} = Decoded,
    %% jsonb storage drops insignificant whitespace. Compare structurally.
    true = json:decode(JsonData) =:= json:decode(GotData),
    true = json:decode(JsonMetadata) =:= json:decode(GotMeta),
    {ok, _, [Row]} = epgsql:equery(Conn, Sql, [[]]),
    [] = element(1, Row),
    {ok, _, [{[{MessageId, Type, GotNullMeta, null}]}]} = epgsql:equery(
        Conn,
        Sql,
        [[{MessageId, Type, JsonData, null}]]
    ),
    true = json:decode(JsonData) =:= json:decode(GotNullMeta),
    ok.

append_idempotent_with_padded_char(Config) ->
    Conn = conn(Config),
    StreamId = <<"00000000-0000-0000-0000-0000000000aa">>,
    PaddedId = pad_char42(StreamId),
    MetadataId = pad_char42(hash_id(<<"$$00000000-0000-0000-0000-0000000000aa">>)),
    Message = {
        <<"00000000-0000-0000-0000-000000000001">>,
        <<"type">>,
        <<"{ \"data\": \"data\" }">>,
        <<"{ \"meta\": \"data\" }">>
    },
    Sql =
        "SELECT current_version, current_position FROM dbo.append_to_stream("
        "$1::char(42), $2::varchar, $3::char(42), $4::int, $5::timestamp, "
        "$6::dbo.new_stream_message[])",
    Params = [PaddedId, StreamId, MetadataId, -3, {{2020, 1, 2}, {3, 4, 5.0}}, [Message]],
    {ok, _, [{0, 0}]} = epgsql:equery(Conn, Sql, Params),
    {ok, _, [{0, 0}]} = epgsql:equery(Conn, Sql, Params),
    {ok, _, [{PaddedId}]} = epgsql:equery(
        Conn,
        "SELECT id FROM dbo.streams WHERE id = $1::char(42)",
        [PaddedId]
    ),
    %% Idempotent append above used the padded bpchar id. A varchar bind is a
    %% different type; the store must keep sending bpchar.
    {ok, _, [{<<"character varying">>}]} = epgsql:equery(
        Conn,
        "SELECT pg_typeof($1::varchar)::text",
        [StreamId]
    ),
    ok.

conn(Config) ->
    maps:get(connection, proplists:get_value(fixture, Config)).

create_schema(Conn) ->
    PrivDir = code:priv_dir(sql_stream_store_postgres),
    {ok, Script} = sql_stream_store_scripts:create_schema(PrivDir, <<"dbo">>),
    ok = exec(Conn, "CREATE SCHEMA IF NOT EXISTS dbo"),
    ok = exec(Conn, Script).

register_codec(Conn) ->
    {ok, Names} = epgsql:update_type_cache(Conn, [{sql_stream_store_postgres_codec, []}]),
    true = lists:member(new_stream_message, Names),
    {ok, _, [{_Oid}]} = epgsql:equery(
        Conn,
        "SELECT oid FROM pg_type WHERE typname = 'new_stream_message'",
        []
    ),
    ok.

exec(Conn, Sql) ->
    case epgsql:squery(Conn, Sql) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        Results when is_list(Results) ->
            case [Error || {error, _} = Error <- Results] of
                [] ->
                    ok;
                [{error, #error{message = Message}} | _] ->
                    error({sql, Message})
            end;
        {error, #error{message = Message}} ->
            error({sql, Message})
    end.

pad_char42(Bin) when is_binary(Bin), byte_size(Bin) >= 42 ->
    Bin;
pad_char42(Bin) when is_binary(Bin) ->
    Pad = 42 - byte_size(Bin),
    <<Bin/binary, (binary:copy(<<" ">>, Pad))/binary>>.

hash_id(Bin) ->
    Hash = crypto:hash(sha, Bin),
    hex(Hash).

hex(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $A + N - 10.

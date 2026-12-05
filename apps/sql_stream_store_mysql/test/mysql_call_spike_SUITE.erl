-module(mysql_call_spike_SUITE).

%% Proves the MySQL binds the store will need. Store, append, and
%% acceptance wrappers must not land until this passes.
%%
%% Findings the next session needs are logged with ct:pal.

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    schema_and_read_properties/1,
    char42_matches_without_padding/1,
    append_outs_message_id_and_read/1
]).

-define(GUID, <<"00112233-4455-6677-8899-aabbccddeeff">>).
-define(GUID_HEX, <<"33221100554477668899AABBCCDDEEFF">>).
-define(CREATED, {{2020, 1, 2}, {3, 4, 5}}).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        schema_and_read_properties,
        char42_matches_without_padding,
        append_outs_message_id_and_read
    ].

init_per_testcase(_Case, Config) ->
    ok = assert_splitter(),
    {sql_stream_store_mysql_fixture, start, []} = sql_stream_store_ct:store_factory(Config),
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    Conn = maps:get(connection, Fixture),
    ok = sql_stream_store_mysql_schema:create(Conn),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_mysql_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

schema_and_read_properties(Config) ->
    Conn = conn(Config),
    {ok, _Cols, [[Comment]]} = mysql:query(Conn, <<"CALL read_properties()">>),
    ct:pal("read_properties comment=~p", [Comment]),
    #{<<"version">> := 1} = json:decode(Comment),
    {ok, _, [[ReadCount]]} = mysql:query(
        Conn,
        <<"SELECT COUNT(*) FROM information_schema.routines "
          "WHERE routine_schema = DATABASE() AND routine_name = 'read'">>
    ),
    1 = ReadCount,
    {ok, _, [[ProcCount]]} = mysql:query(
        Conn,
        <<"SELECT COUNT(*) FROM information_schema.routines "
          "WHERE routine_schema = DATABASE() AND routine_type = 'PROCEDURE'">>
    ),
    ct:pal("installed procedures=~p", [ProcCount]),
    %% 29 scripts, minus Tables and ReadAllObsolete (a DROP only).
    28 = ProcCount,
    ok.

%% PAD SPACE collation. Record a miss; do not pad unless this misses.
char42_matches_without_padding(Config) ->
    Conn = conn(Config),
    StreamId = ?GUID,
    36 = byte_size(StreamId),
    ok = mysql:query(
        Conn,
        <<"INSERT INTO streams (id, id_original) VALUES (?, ?)">>,
        [StreamId, StreamId]
    ),
    {ok, _, [[Stored, CharLen, OctetLen, Matched]]} = mysql:query(
        Conn,
        <<"SELECT id, CHAR_LENGTH(id), OCTET_LENGTH(id), id = ? "
          "FROM streams WHERE id_original = ?">>,
        [StreamId, StreamId]
    ),
    ct:pal(
        "char42 stored=~p byte_size=~p char_length=~p octet_length=~p sql_match=~p",
        [Stored, byte_size(Stored), CharLen, OctetLen, Matched]
    ),
    %% 1 means the unpadded 36-character id matched CHAR(42). A padded
    %% value coming back is a read-shape finding, not a miss.
    1 = Matched,
    ok.

append_outs_message_id_and_read(Config) ->
    Conn = conn(Config),
    {ok, _, [[TimeZone]]} = mysql:query(Conn, <<"SELECT @@session.time_zone">>),
    ct:pal("session time_zone=~p", [TimeZone]),
    StreamId = ?GUID,
    MessageId = guid_to_binary16(StreamId),
    ?GUID_HEX = binary_to_hex(MessageId),
    ok = mysql:query(
        Conn,
        <<"INSERT INTO streams (id, id_original) VALUES (?, ?)">>,
        [StreamId, StreamId]
    ),
    case append_prepared(Conn, StreamId, MessageId) of
        {ok, Outs} ->
            ct:pal("message_id bind: prepared CALL accepted 16 raw bytes", []),
            assert_append(Conn, StreamId, MessageId, Outs);
        {error, Reason} ->
            ct:pal("message_id bind: prepared CALL failed: ~p", [Reason]),
            ct:pal("message_id bind: retrying with text protocol X'...'", []),
            {ok, Outs} = append_text(Conn, StreamId, MessageId),
            assert_append(Conn, StreamId, MessageId, Outs)
    end.

assert_append(Conn, StreamId, MessageId, Outs) ->
    ct:pal("append outs=~p", [Outs]),
    [0, Position, Exists] = Outs,
    true = is_integer(Position),
    true = Position > 0,
    %% BOOLEAN comes back as 0/1, not the atom true. 0 means not exists.
    0 = Exists,
    {ok, _, [[Hex, Created]]} = mysql:query(
        Conn,
        <<"SELECT HEX(message_id), created_utc FROM messages">>
    ),
    ct:pal("HEX(message_id)=~p created_utc=~p", [Hex, Created]),
    ?GUID_HEX = Hex,
    ?CREATED = normalize_dt(Created),
    {ok, ResultSets} = mysql:query(
        Conn,
        <<"CALL `read_stream_forwards`(?, ?, ?)">>,
        [StreamId, 10, 0]
    ),
    ct:pal("read_stream_forwards result sets=~p", [ResultSets]),
    [{_HeaderCols, HeaderRows}, {_MessageCols, MessageRows}] = ResultSets,
    1 = length(HeaderRows),
    1 = length(MessageRows),
    ct:pal("read message_id term=~p", [lists:nth(2, hd(MessageRows))]),
    MessageId = lists:nth(2, hd(MessageRows)),
    ok.

append_prepared(Conn, StreamId, MessageId) ->
    ok = mysql:query(Conn, <<"START TRANSACTION">>),
    true = mysql:in_transaction(Conn),
    Call =
        <<"CALL append_to_stream_expected_version("
          "?, ?, ?, ?, ?, ?, ?, "
          "@_current_version, @_current_position, @_message_exists)">>,
    Params = [StreamId, -1, ?CREATED, MessageId, <<"type">>, <<"{\"a\":1}">>, null],
    case mysql:query(Conn, Call, Params) of
        {error, Reason} ->
            ok = rollback(Conn),
            {error, Reason};
        CallResult ->
            ct:pal("prepared CALL result=~p", [CallResult]),
            finish_append(Conn, prepared)
    end.

append_text(Conn, StreamId, MessageId) ->
    ok = mysql:query(Conn, <<"START TRANSACTION">>),
    true = mysql:in_transaction(Conn),
    Hex = binary_to_hex(MessageId),
    Sql = iolist_to_binary([
        "CALL append_to_stream_expected_version(",
        mysql:encode(Conn, StreamId),
        ", ",
        mysql:encode(Conn, -1),
        ", ",
        mysql:encode(Conn, ?CREATED),
        ", X'",
        Hex,
        "', ",
        mysql:encode(Conn, <<"type">>),
        ", ",
        mysql:encode(Conn, <<"{\"a\":1}">>),
        ", ",
        mysql:encode(Conn, null),
        ", @_current_version, @_current_position, @_message_exists)"
    ]),
    case mysql:query(Conn, Sql) of
        {error, Reason} ->
            ok = rollback(Conn),
            error({text_call, Reason});
        CallResult ->
            ct:pal("text CALL result=~p", [CallResult]),
            finish_append(Conn, text)
    end.

%% User variables are session state. Read them on this connection,
%% still inside the transaction, before COMMIT.
finish_append(Conn, How) ->
    true = mysql:in_transaction(Conn),
    case mysql:query(
        Conn,
        <<"SELECT @_current_version, @_current_position, @_message_exists">>
    ) of
        {ok, _, [Outs]} ->
            case mysql:query(Conn, <<"SELECT HEX(message_id) FROM messages">>) of
                {ok, _, [[?GUID_HEX]]} ->
                    ok = mysql:query(Conn, <<"COMMIT">>),
                    {ok, Outs};
                {ok, _, [[Other]]} ->
                    ok = rollback(Conn),
                    {error, {hex_mismatch, How, Other}};
                {error, Reason} ->
                    ok = rollback(Conn),
                    {error, Reason}
            end;
        {error, Reason} ->
            ok = rollback(Conn),
            {error, Reason}
    end.

rollback(Conn) ->
    case mysql:query(Conn, <<"ROLLBACK">>) of
        ok ->
            ok;
        {error, _} ->
            ok
    end.

conn(Config) ->
    maps:get(connection, proplists:get_value(fixture, Config)).

assert_splitter() ->
    Names = sql_stream_store_mysql_schema:script_names(),
    30 = length(Names),
    "Tables" = hd(Names),
    "ReadObsolete" = lists:nth(13, Names),
    "ReadAllObsolete" = lists:nth(18, Names),
    "SetStreamMetadata" = lists:last(Names),
    [Drop, Create] = split_script("AppendToStreamExpectedVersion"),
    true = starts_with(Drop, <<"DROP PROCEDURE">>),
    true = starts_with(Create, <<"CREATE PROCEDURE">>),
    true = binary:match(Create, <<";">>) =/= nomatch,
    true = binary:match(Create, <<"BEGIN">>) =/= nomatch,
    true = binary:match(Create, <<"END IF;">>) =/= nomatch,
    [Tables, Messages] = split_script("Tables"),
    true = starts_with(Tables, <<"CREATE TABLE">>),
    true = starts_with(Messages, <<"CREATE TABLE">>),
    [<<"DROP PROCEDURE IF EXISTS read_all;">>] = split_script("ReadAllObsolete"),
    [ReadDrop, ReadCreate] = split_script("ReadObsolete"),
    true = binary:match(ReadDrop, <<"`read`">>) =/= nomatch,
    true = binary:match(ReadCreate, <<"CREATE PROCEDURE `read`">>) =/= nomatch,
    [DeleteDrop, DeleteCreate] = split_script("DeleteStream"),
    true = starts_with(DeleteDrop, <<"DROP PROCEDURE">>),
    %% Nested BEGIN and END IF semicolons stay in the CREATE.
    2 = length(binary:matches(DeleteCreate, <<"BEGIN">>)),
    true = binary:match(DeleteCreate, <<"END IF;">>) =/= nomatch,
    ok.

split_script(Name) ->
    PrivDir = code:priv_dir(sql_stream_store_mysql),
    {ok, Sql} = file:read_file(filename:join(PrivDir, Name ++ ".sql")),
    sql_stream_store_mysql_schema:split(Sql).

starts_with(Bin, Prefix) ->
    binary:match(Bin, Prefix) =:= {0, byte_size(Prefix)}.

%% Guid.ToByteArray / MySqlGuidFormat.Binary16.
%% Data1, Data2, Data3 little-endian. Data4 as stored.
guid_to_binary16(Dashed) ->
    Hex = binary:replace(Dashed, <<"-">>, <<>>, [global]),
    <<D1:4/binary, D2:2/binary, D3:2/binary, D4:8/binary>> = decode_hex(Hex),
    <<(reverse_bytes(D1))/binary, (reverse_bytes(D2))/binary, (reverse_bytes(D3))/binary, D4/binary>>.

decode_hex(Hex) ->
    << <<(hex_val(A) * 16 + hex_val(B))>> || <<A, B>> <= Hex >>.

hex_val(C) when C >= $0, C =< $9 ->
    C - $0;
hex_val(C) when C >= $a, C =< $f ->
    C - $a + 10;
hex_val(C) when C >= $A, C =< $F ->
    C - $A + 10.

reverse_bytes(Bin) ->
    list_to_binary(lists:reverse(binary_to_list(Bin))).

binary_to_hex(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $A + N - 10.

normalize_dt({{Y, M, D}, {H, Mi, S}}) when is_float(S) ->
    {{Y, M, D}, {H, Mi, trunc(S)}};
normalize_dt(Dt) ->
    Dt.

-module(sqlite_call_spike_SUITE).

%% Call spike for SqliteStreamStore. No append logic and no store
%% callbacks. Each case fails the suite if its assertion fails.
%% Do not rewrite SQL, pad an id, or reformat a GUID to hide a miss.

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    tables_sql_installs/1,
    parameterized_stream_id/1,
    transaction_rollback/1,
    explicit_position_zero/1,
    position_sentinel_head/1,
    dashed_message_id/1,
    text_id_no_padding/1,
    long_text_round_trip/1,
    created_utc_round_trip/1,
    literal_true/1,
    two_connections/1
]).

-define(GUID, <<"00112233-4455-6677-8899-aabbccddeeff">>).
-define(CREATED, <<"2020-01-02 03:04:05.1234567">>).
-define(POSITION_ID, <<"6583F4F2509CC360B4733EF3CE440C8415DAB520">>).
-define(TRUE_SQL,
    <<"SELECT CASE WHEN @includeJsonData = true THEN messages.json_data ELSE null END "
      "FROM messages">>
).

suite() ->
    [{timetrap, {minutes, 3}}].

all() ->
    [
        tables_sql_installs,
        parameterized_stream_id,
        transaction_rollback,
        explicit_position_zero,
        position_sentinel_head,
        dashed_message_id,
        text_id_no_padding,
        long_text_round_trip,
        created_utc_round_trip,
        literal_true,
        two_connections
    ].

init_per_testcase(_Case, Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_sqlite_fixture, start, []} = Factory,
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    Conn = maps:get(connection, Fixture),
    [[Version]] = esqlite3:q(Conn, "SELECT sqlite_version()"),
    [[Journal]] = esqlite3:q(Conn, "PRAGMA journal_mode"),
    [[ForeignKeys]] = esqlite3:q(Conn, "PRAGMA foreign_keys"),
    [[Busy]] = esqlite3:q(Conn, "PRAGMA busy_timeout"),
    ct:pal("sqlite_version=~s journal_mode=~s foreign_keys=~p busy_timeout=~p", [
        Version, Journal, ForeignKeys, Busy
    ]),
    <<"wal">> = Journal,
    1 = ForeignKeys,
    30000 = Busy,
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_sqlite_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

%% Tables.sql is one batch. CREATE TABLE IF NOT EXISTS is what makes
%% the second call succeed. No schema version is written.
tables_sql_installs(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_sqlite_fixture, start, []} = Factory,
    Conn = conn(Config),
    Sql = tables_sql(),
    nomatch = binary:match(Sql, <<"GO">>),
    nomatch = binary:match(Sql, <<"DELIMITER">>),
    First = esqlite3:exec(Conn, Sql),
    ct:pal("tables_sql_first=~p", [First]),
    ok = First,
    [[<<"ix_id_original">>], [<<"messages">>], [<<"streams">>]] = schema_names(Conn),
    Second = esqlite3:exec(Conn, Sql),
    ct:pal("tables_sql_second=~p", [Second]),
    ok = Second,
    [[<<"ix_id_original">>], [<<"messages">>], [<<"streams">>]] = schema_names(Conn),
    [] = esqlite3:q(Conn,
        "SELECT name FROM sqlite_master "
        "WHERE name LIKE '%version%' OR name LIKE '%schema%'"),
    ok.

%% The statement text still contains `@streamId`. Named bind must see
%% that name. Do not rewrite it to `?`.
parameterized_stream_id(Config) ->
    Sql = "SELECT @streamId",
    nomatch = string:find(Sql, "?"),
    true = string:find(Sql, "@streamId") =/= nomatch,
    Result = esqlite3:q(conn(Config), Sql, [{<<"@streamId">>, <<"stream-1">>}]),
    ct:pal("parameterized_stream_id=~p", [Result]),
    [[<<"stream-1">>]] = Result.

%% Several statements, one connection, one transaction. get_autocommit
%% stays false between them. Rollback removes the rows.
transaction_rollback(Config) ->
    Conn = conn(Config),
    true = esqlite3:get_autocommit(Conn),
    ok = esqlite3:exec(Conn, "CREATE TABLE spike_tx(id integer NOT NULL, note text NOT NULL)"),
    ok = esqlite3:exec(Conn, "BEGIN"),
    false = esqlite3:get_autocommit(Conn),
    [] = esqlite3:q(Conn,
        "INSERT INTO spike_tx(id, note) VALUES (@id, @note)",
        [{<<"@id">>, 1}, {<<"@note">>, <<"a">>}]),
    Between = esqlite3:get_autocommit(Conn),
    ct:pal("autocommit_between_statements=~p", [Between]),
    false = Between,
    [] = esqlite3:q(Conn,
        "INSERT INTO spike_tx(id, note) VALUES (@id, @note)",
        [{<<"@id">>, 2}, {<<"@note">>, <<"b">>}]),
    false = esqlite3:get_autocommit(Conn),
    [[2]] = esqlite3:q(Conn, "SELECT COUNT(*) FROM spike_tx"),
    ok = esqlite3:exec(Conn, "ROLLBACK"),
    true = esqlite3:get_autocommit(Conn),
    [[0]] = esqlite3:q(Conn, "SELECT COUNT(*) FROM spike_tx"),
    ct:pal("rollback_removed_rows=true", []),
    ok.

%% Bind [position] 0, then 1. AUTOINCREMENT must not assign 1 to the
%% first row. The column is quoted the way Tables.sql quotes it.
explicit_position_zero(Config) ->
    Conn = conn(Config),
    ok = install(Conn),
    Internal = insert_stream(Conn, <<"s">>, <<"s">>),
    Created = <<"2020-01-02 03:04:05.0000000">>,
    ok = insert_message(Conn, Internal, <<"00000000-0000-0000-0000-000000000001">>,
        0, 0, Created, <<"t">>, <<"{}">>),
    [[First]] = esqlite3:q(Conn, "SELECT [position] FROM messages"),
    ct:pal("position_values=~p last_insert_rowid=~p", [[First], esqlite3:last_insert_rowid(Conn)]),
    0 = First,
    ok = insert_message(Conn, Internal, <<"00000000-0000-0000-0000-000000000002">>,
        1, 1, Created, <<"t">>, <<"{}">>),
    Positions = [P || [P] <- esqlite3:q(Conn, "SELECT [position] FROM messages ORDER BY [position]")],
    ct:pal("position_values=~p", [Positions]),
    [0, 1] = Positions.

%% `$position` is a streams row. id is uppercase SHA1 hex of the UTF-8
%% bytes, no dashes. position starts at -1, then += 1, and that column
%% is the head. Do not subtract 1. Do not read last_insert_rowid().
position_sentinel_head(Config) ->
    {ok, _} = application:ensure_all_started(crypto),
    Conn = conn(Config),
    ok = install(Conn),
    IdOriginal = <<"$position">>,
    Id = sha1_upper(IdOriginal),
    ct:pal("position_id=~s", [Id]),
    ?POSITION_ID = Id,
    nomatch = binary:match(Id, <<"-">>),
    40 = byte_size(Id),
    [] = esqlite3:q(Conn,
        "INSERT INTO streams (id, id_original, version, position) "
        "VALUES (@id, @idOriginal, @version, @position)",
        [
            {<<"@id">>, Id},
            {<<"@idOriginal">>, IdOriginal},
            {<<"@version">>, -1},
            {<<"@position">>, -1}
        ]),
    [[Id, IdOriginal, -1, -1]] = esqlite3:q(Conn,
        "SELECT id, id_original, position, version FROM streams "
        "WHERE id_original = @idOriginal",
        [{<<"@idOriginal">>, IdOriginal}]),
    [] = esqlite3:q(Conn,
        "UPDATE streams SET position = position + 1 WHERE id_original = @idOriginal",
        [{<<"@idOriginal">>, IdOriginal}]),
    [[Head]] = esqlite3:q(Conn,
        "SELECT position FROM streams WHERE id_original = @idOriginal",
        [{<<"@idOriginal">>, IdOriginal}]),
    ct:pal("position_values=~p head=~p", [[-1, Head], Head]),
    0 = Head.

%% Store the dashed string. If the round-trip changes case, stop.
%% Do not parse it to a GUID and reformat.
dashed_message_id(Config) ->
    Conn = conn(Config),
    ok = install(Conn),
    Internal = insert_stream(Conn, ?GUID, ?GUID),
    ok = insert_message(Conn, Internal, ?GUID, 0, 0, ?CREATED, <<"t">>, <<"{}">>),
    [[Stored]] = esqlite3:q(Conn, "SELECT event_id FROM messages"),
    ct:pal("event_id=~p", [Stored]),
    ?GUID = Stored.

%% streams.id is text. Send the raw 36-character id. Do not pad to
%% CHAR(42). Do not call the Postgres stream-id module.
text_id_no_padding(Config) ->
    Conn = conn(Config),
    ok = install(Conn),
    36 = byte_size(?GUID),
    [] = esqlite3:q(Conn,
        "INSERT INTO streams (id, id_original) VALUES (@id, @idOriginal)",
        [{<<"@id">>, ?GUID}, {<<"@idOriginal">>, ?GUID}]),
    Result = esqlite3:q(Conn,
        "SELECT id, length(id), CASE WHEN id = @id THEN 1 ELSE 0 END "
        "FROM streams WHERE id_original = @idOriginal",
        [{<<"@id">>, ?GUID}, {<<"@idOriginal">>, ?GUID}]),
    ct:pal("text_id=~p", [Result]),
    [[?GUID, 36, 1]] = Result.

%% json_data is text. Bind more than 8000 characters and read the same
%% bytes back.
long_text_round_trip(Config) ->
    Conn = conn(Config),
    ok = install(Conn),
    Long = binary:copy(<<"a">>, 9000),
    true = byte_size(Long) > 8000,
    Internal = insert_stream(Conn, <<"long">>, <<"long">>),
    ok = insert_message(Conn, Internal, ?GUID, 0, 0, ?CREATED, <<"t">>, Long),
    [[Stored]] = esqlite3:q(Conn, "SELECT json_data FROM messages"),
    ct:pal("json_data_length=~p prefix=~p", [byte_size(Stored), binary:part(Stored, 0, 8)]),
    Long = Stored.

%% Bind yyyy-MM-dd HH:mm:ss.FFFFFFF. No T, no Z. Kind is unspecified;
%% the fixture clock is UTC. Read the same text back. If it shifts, stop.
%% Do not call datetime('now').
created_utc_round_trip(Config) ->
    Conn = conn(Config),
    ok = install(Conn),
    Internal = insert_stream(Conn, <<"clock">>, <<"clock">>),
    ok = insert_message(Conn, Internal, ?GUID, 0, 0, ?CREATED, <<"t">>, <<"{}">>),
    [[Type, Stored]] = esqlite3:q(Conn, "SELECT typeof(created_utc), created_utc FROM messages"),
    ct:pal("created_utc=~s typeof=~s", [Stored, Type]),
    ?CREATED = Stored,
    {{2020, 1, 2}, {3, 4, 5}, 1234567} = parse_created(Stored),
    nomatch = binary:match(Stored, <<"T">>),
    nomatch = binary:match(Stored, <<"Z">>).

%% Leave the literal `true`. It is true when the parameter is 1.
%% Record sqlite_version(). Needs SQLite >= 3.23. Do not rewrite true to 1.
literal_true(Config) ->
    Conn = conn(Config),
    [[Version]] = esqlite3:q(Conn, "SELECT sqlite_version()"),
    ct:pal("sqlite_version=~s", [Version]),
    ok = require_sqlite_version(Version),
    true = binary:match(?TRUE_SQL, <<"@includeJsonData = true">>) =/= nomatch,
    nomatch = binary:match(?TRUE_SQL, <<"@includeJsonData = 1">>),
    ok = install(Conn),
    Internal = insert_stream(Conn, <<"json">>, <<"json">>),
    Payload = <<"{\"k\":1}">>,
    ok = insert_message(Conn, Internal, ?GUID, 0, 0, ?CREATED, <<"t">>, Payload),
    Result = esqlite3:q(Conn, ?TRUE_SQL, [{<<"@includeJsonData">>, 1}]),
    ct:pal("includeJsonData_true=~p", [Result]),
    [[Payload]] = Result.

%% WAL, no shared cache, first. A second connection must see a committed
%% row. Record whether shared cache was required. Do not use :memory:.
two_connections(Config) ->
    Conn = conn(Config),
    Path = maps:get(path, fixture(Config)),
    true = filelib:is_regular(Path),
    nomatch = string:find(Path, ":memory:"),
    nomatch = string:find(Path, "mode=memory"),
    [[<<"wal">>]] = esqlite3:q(Conn, "PRAGMA journal_mode"),
    ok = esqlite3:exec(Conn, "CREATE TABLE spike_visible(note text NOT NULL)"),
    ok = esqlite3:exec(Conn, "BEGIN"),
    false = esqlite3:get_autocommit(Conn),
    ok = esqlite3:exec(Conn, "INSERT INTO spike_visible(note) VALUES ('committed')"),
    false = esqlite3:get_autocommit(Conn),
    ok = esqlite3:exec(Conn, "COMMIT"),
    true = esqlite3:get_autocommit(Conn),
    Private = read_note(Path, committed),
    ct:pal("private_cache_read=~p", [Private]),
    case Private of
        ok ->
            ct:pal("shared_cache_needed=false", []),
            ok;
        Other ->
            ct:pal("private_cache_miss=~p", [Other]),
            try_shared_cache(Path)
    end.

try_shared_cache(Path) ->
    Uri = "file:" ++ Path ++ "?cache=shared",
    nomatch = string:find(Uri, "mode=memory"),
    nomatch = string:find(Uri, ":memory:"),
    case sql_stream_store_sqlite_fixture:open_connection(Uri) of
        {ok, Writer} ->
            try shared_round_trip(Uri, Writer) of
                ok ->
                    ct:pal("shared_cache_needed=true", []),
                    ok;
                Other ->
                    ct:fail({two_connections, shared_cache, Other})
            after
                _ = esqlite3:close(Writer)
            end;
        {error, Reason} ->
            ct:fail({two_connections, shared_cache_open, Reason})
    end.

shared_round_trip(Uri, Writer) ->
    case esqlite3:exec(Writer, "INSERT INTO spike_visible(note) VALUES ('shared')") of
        ok ->
            read_note(Uri, shared);
        {error, Reason} ->
            {error, Reason}
    end.

read_note(Path, Which) ->
    Sql = case Which of
        committed ->
            "SELECT note FROM spike_visible WHERE note = 'committed'";
        shared ->
            "SELECT note FROM spike_visible WHERE note = 'shared'"
    end,
    case sql_stream_store_sqlite_fixture:open_connection(Path) of
        {ok, Conn} ->
            try esqlite3:q(Conn, Sql) of
                [[<<"committed">>]] when Which =:= committed ->
                    ok;
                [[<<"shared">>]] when Which =:= shared ->
                    ok;
                Other ->
                    {error, Other}
            after
                _ = esqlite3:close(Conn)
            end;
        {error, Reason} ->
            {error, Reason}
    end.

schema_names(Conn) ->
    esqlite3:q(Conn,
        "SELECT name FROM sqlite_master "
        "WHERE name IN ('streams', 'messages', 'ix_id_original') "
        "ORDER BY name").

install(Conn) ->
    esqlite3:exec(Conn, tables_sql()).

tables_sql() ->
    {ok, Sql} = file:read_file(tables_path()),
    Sql.

tables_path() ->
    case application:load(sql_stream_store_sqlite) of
        ok ->
            ok;
        {error, {already_loaded, sql_stream_store_sqlite}} ->
            ok
    end,
    filename:join(code:priv_dir(sql_stream_store_sqlite), "Tables.sql").

insert_stream(Conn, Id, Original) ->
    [] = esqlite3:q(Conn,
        "INSERT INTO streams (id, id_original, version, position) "
        "VALUES (@id, @idOriginal, @version, @position)",
        [
            {<<"@id">>, Id},
            {<<"@idOriginal">>, Original},
            {<<"@version">>, -1},
            {<<"@position">>, -1}
        ]),
    [[Internal]] = esqlite3:q(Conn,
        "SELECT id_internal FROM streams WHERE id = @id",
        [{<<"@id">>, Id}]),
    Internal.

insert_message(Conn, Internal, EventId, StreamVersion, Position, Created, Type, Json) ->
    case esqlite3:q(Conn,
        "INSERT INTO messages ("
        "event_id, stream_id_internal, stream_version, [position], "
        "created_utc, type, json_data) "
        "VALUES (@eventId, @streamIdInternal, @streamVersion, @position, "
        "@createdUtc, @type, @jsonData)",
        [
            {<<"@eventId">>, EventId},
            {<<"@streamIdInternal">>, Internal},
            {<<"@streamVersion">>, StreamVersion},
            {<<"@position">>, Position},
            {<<"@createdUtc">>, Created},
            {<<"@type">>, Type},
            {<<"@jsonData">>, Json}
        ]) of
        [] ->
            ok;
        {error, Reason} ->
            {error, Reason}
    end.

sha1_upper(Bin) ->
    hex_upper(crypto:hash(sha, Bin)).

hex_upper(Hash) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Hash >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $A + N - 10.

parse_created(<<Y:4/binary, "-", Mo:2/binary, "-", D:2/binary, " ",
                H:2/binary, ":", Mi:2/binary, ":", S:2/binary, ".", F:7/binary>>) ->
    {{bin_int(Y), bin_int(Mo), bin_int(D)}, {bin_int(H), bin_int(Mi), bin_int(S)}, bin_int(F)}.

bin_int(Bin) ->
    list_to_integer(binary_to_list(Bin)).

require_sqlite_version(Version) ->
    Text = case Version of
        Bin when is_binary(Bin) ->
            binary_to_list(Bin);
        List when is_list(List) ->
            List
    end,
    case string:split(Text, ".", all) of
        [MajorS, MinorS | _] ->
            Major = list_to_integer(MajorS),
            Minor = list_to_integer(MinorS),
            case Major > 3 orelse (Major =:= 3 andalso Minor >= 23) of
                true ->
                    ok;
                false ->
                    ct:fail({sqlite_version, Text, older_than, "3.23"})
            end;
        _ ->
            ct:fail({sqlite_version, Text})
    end.

fixture(Config) ->
    proplists:get_value(fixture, Config).

conn(Config) ->
    maps:get(connection, fixture(Config)).

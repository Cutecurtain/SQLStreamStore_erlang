-module(mssql_call_spike_SUITE).

%% Call spike for MsSqlStreamStoreV3. No append logic and no store
%% callbacks. Each case fails the suite if its assertion fails.
%%
%% OTP odbc has no table-valued parameter type. `@newMessages` is bound
%% by DECLARE/INSERT in the same batch as the unchanged script. That
%% wrapper is recorded here; it is not an edit of the SQL file.

-compile({nowarn_deprecated_function, [
    {odbc, sql_query, 3},
    {odbc, param_query, 4},
    {odbc, describe_table, 2},
    {odbc, disconnect, 1}
]}).

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    create_schema_and_version/1,
    parameterized_stream_id/1,
    read_stream_forward_missing/1,
    new_stream_messages/1,
    no_rights_append/1,
    char42_unpadded/1,
    nvarchar_max_round_trip/1,
    created_utc_round_trip/1
]).

-define(GUID, "00112233-4455-6677-8899-aabbccddeeff").
-define(GUID2, "11112233-4455-6677-8899-aabbccddeeff").
-define(CREATED, {{2020, 1, 2}, {3, 4, 5}}).
-define(DENIED_PREFIX, "The EXECUTE permission was denied on the object 'NewStreamMessages'").

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        create_schema_and_version,
        parameterized_stream_id,
        read_stream_forward_missing,
        new_stream_messages,
        no_rights_append,
        char42_unpadded,
        nvarchar_max_round_trip,
        created_utc_round_trip
    ].

init_per_testcase(_Case, Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_mssql_fixture, start, []} = Factory,
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    ct:pal("connection_string=~s", [maps:get(connection_string, Fixture)]),
    ct:pal("encrypt_no_required=true", []),
    ct:pal("max_long_column_size=~p", [maps:get(max_long_column_size, Fixture)]),
    ct:pal("tvp_bind=declare_insert_wrapper", []),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_mssql_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

%% CreateSchema is one batch. The first call surfaces SQLSTATE 01000
%% native 1945, the index key-length warning. The objects are still
%% created. A second call must not fail. GetSchemaVersion must return 3.
create_schema_and_version(Config) ->
    Conn = conn(Config),
    Sql = script("CreateSchema"),
    true = binary:match(Sql, <<"GO">>) =:= nomatch,
    First = query(Conn, Sql),
    ct:pal("create_schema_first=~p", [First]),
    Objects = query(Conn, "SELECT name FROM sys.tables WHERE name IN ('Streams', 'Messages')"),
    ct:pal("create_schema_tables=~p", [Objects]),
    2 = length(selected_rows(Objects)),
    Type = query(Conn, "SELECT name FROM sys.table_types WHERE name = 'NewStreamMessages'"),
    ct:pal("create_schema_type=~p", [Type]),
    1 = length(selected_rows(Type)),
    Second = query(Conn, Sql),
    ct:pal("create_schema_second=~p", [Second]),
    true = second_schema_ok(Second),
    Version = query(Conn, script("GetSchemaVersion")),
    ct:pal("get_schema_version=~p", [Version]),
    case version_number(Version) of
        3 ->
            ok;
        Other ->
            ct:fail({get_schema_version, Other})
    end.

%% The file still contains `@streamId`. A parameterized sp_executesql
%% batch sees that name. The marker is not rewritten to `?`.
parameterized_stream_id(Config) ->
    File = script("ReadStreamForward"),
    {ok, OnDisk} = file:read_file(script_path("ReadStreamForward")),
    File = OnDisk,
    true = binary:match(File, <<"@streamId">>) =/= nomatch,
    Sql = "EXEC sp_executesql N'SELECT @streamId', N'@streamId CHAR(42)', @streamId = ?",
    Result = param(conn(Config), Sql, [{{sql_varchar, 36}, [?GUID]}]),
    ct:pal("sp_executesql_stream_id=~p", [Result]),
    {selected, _, [{Value}]} = Result,
    ?GUID = string:trim(to_list(Value)).

%% ReadStreamForward, unchanged, via sp_executesql. A missing stream
%% must return both result sets, and the header row must be present
%% with a null first column.
read_stream_forward_missing(Config) ->
    ok = ensure_schema(conn(Config)),
    Batch = exec_batch("ReadStreamForward",
        "@streamId CHAR(42), @count INT, @streamVersion INT",
        "@streamId = '" ++ ?GUID ++ "', @count = 10, @streamVersion = 0"),
    Result = query(conn(Config), Batch),
    ct:pal("read_stream_forward_missing=~p", [summarize(Result)]),
    case result_sets(Result) of
        [Header, _Messages] ->
            ct:pal("read_stream_header=~p", [Header]),
            case Header of
                [{null, _, _, _} | _] ->
                    ok;
                [{Null, _, _, _} | _] when Null =:= null ->
                    ok;
                Other ->
                    ct:fail({header_row, Other})
            end;
        Other ->
            ct:fail({read_stream_forward, Other})
    end.

%% DECLARE/INSERT omits StreamVersion. Identity must be 0 then 1.
%% The id is read back as a string, not raw bytes.
new_stream_messages(Config) ->
    ok = ensure_schema(conn(Config)),
    Batch =
        "DECLARE @newMessages dbo.NewStreamMessages; "
        "INSERT INTO @newMessages (Id, Created, [Type], JsonData, JsonMetadata) "
        "VALUES ('" ++ ?GUID ++ "', '2020-01-02T03:04:05', N'type', N'{}', NULL), "
        "('" ++ ?GUID2 ++ "', '2020-01-02T03:04:05', N'type', N'{}', NULL); "
        "SELECT StreamVersion, LOWER(CONVERT(varchar(36), Id)) "
        "FROM @newMessages ORDER BY StreamVersion;",
    Result = query(conn(Config), Batch),
    ct:pal("new_stream_messages=~p", [Result]),
    Rows = selected_rows(Result),
    ct:pal("identity_values=~p", [Rows]),
    [{0, ?GUID}, {1, ?GUID2}] = Rows,
    StringBind = param(conn(Config),
        "SELECT LOWER(CONVERT(varchar(36), CAST(? AS UNIQUEIDENTIFIER)))",
        [{{sql_varchar, 36}, [?GUID]}]),
    ct:pal("uniqueidentifier_string=~p", [StringBind]),
    {selected, _, [{?GUID}]} = StringBind,
    Raw = query(conn(Config),
        "DECLARE @id UNIQUEIDENTIFIER = '" ++ ?GUID ++ "'; SELECT @id"),
    ct:pal("uniqueidentifier_raw=~p", [Raw]),
    ok.

%% The whole batch runs as the user with no grants. The server message
%% must start with the live permission-test prefix.
no_rights_append(Config) ->
    ok = ensure_schema(conn(Config)),
    User = "can_not_append",
    ok = sql_stream_store_mssql_fixture:create_user(fixture(Config), User),
    Password = sql_stream_store_mssql_fixture:password(User),
    Database = maps:get(database, fixture(Config)),
    {ok, UserConn, UserString} =
        sql_stream_store_mssql_container:connect(Database, User, Password),
    ct:pal("no_rights_connection_string=~s", [UserString]),
    try
        Result = query(UserConn, denied_append_batch()),
        ct:pal("no_rights_append=~p", [Result]),
        Message = server_message(error_message(Result)),
        ct:pal("no_rights_server_message=~s", [Message]),
        true = lists:prefix(?DENIED_PREFIX, Message)
    after
        sql_stream_store_mssql_container:disconnect(UserConn)
    end.

%% Send the raw 36-character id. Do not pad. Record a miss; do not pad
%% to make equality succeed.
char42_unpadded(Config) ->
    ok = ensure_schema(conn(Config)),
    36 = length(?GUID),
    Insert = "INSERT INTO dbo.Streams (Id, IdOriginal) VALUES (?, N'" ++ ?GUID ++ "')",
    {updated, 1} = param(conn(Config), Insert, [{{sql_varchar, 36}, [?GUID]}]),
    Result = param(conn(Config),
        "SELECT Id, LEN(Id), DATALENGTH(Id), CASE WHEN Id = ? THEN 1 ELSE 0 END "
        "FROM dbo.Streams WHERE IdOriginal = N'" ++ ?GUID ++ "'",
        [{{sql_varchar, 36}, [?GUID]}]
    ),
    ct:pal("char42=~p", [Result]),
    {selected, _, [{Stored, Len, DataLength, Matched}]} = Result,
    Label = case Matched of
        1 -> "match";
        _ -> "miss"
    end,
    ct:pal("char42_match=~s stored=~p len=~p datalength=~p", [Label, Stored, Len, DataLength]),
    ok.

%% Bind more than 8000 characters. Driver 18 describes the naked
%% NVARCHAR(max) column as {sql_wvarchar, 0}, which stock OTP odbc
%% reads as garbage. The scripts cast that column to ntext. This case
%% checks that cast, not the naked column.
nvarchar_max_round_trip(Config) ->
    Conn = conn(Config),
    Long = lists:duplicate(9000, $a),
    ok = query_ok(Conn, "CREATE TABLE dbo.spike_long (v NVARCHAR(max))"),
    Describe = odbc:describe_table(Conn, "dbo.spike_long"),
    ct:pal("nvarchar_max_describe=~p", [Describe]),
    Insert = param(Conn, "INSERT INTO dbo.spike_long (v) VALUES (?)", [
        {{sql_wlongvarchar, 9000}, [utf16(Long)]}
    ]),
    ct:pal("nvarchar_max_insert=~p", [Insert]),
    {updated, 1} = Insert,
    Stored = query(Conn, "SELECT LEN(v), DATALENGTH(v) FROM dbo.spike_long"),
    ct:pal("nvarchar_max_stored=~p", [Stored]),
    Read = query(Conn, "SELECT CAST(v AS ntext) FROM dbo.spike_long"),
    ct:pal("nvarchar_max_read=~p", [summarize_long(Read)]),
    case long_text(Read) of
        Long ->
            ct:pal("nvarchar_max_length=~p", [length(Long)]),
            ok;
        _Other ->
            ct:fail({nvarchar_max, summarize_long(Read)})
    end.

created_utc_round_trip(Config) ->
    Result = param(conn(Config),
        "DECLARE @c DATETIME = ?; SELECT @c, CONVERT(varchar(30), @c, 121);",
        [{sql_timestamp, [?CREATED]}]
    ),
    ct:pal("created_utc=~p", [Result]),
    {selected, _, [{?CREATED, "2020-01-02 03:04:05.000"}]} = Result,
    ok.

ensure_schema(Conn) ->
    case query(Conn, script("CreateSchema")) of
        {error, {"01000", 1945, Message}} ->
            ct:pal("create_schema_warning=~s", [Message]),
            ok;
        {updated, _} ->
            ok;
        List when is_list(List) ->
            ok;
        {error, Reason} ->
            ct:fail({create_schema, Reason})
    end.

second_schema_ok({updated, _}) ->
    true;
second_schema_ok(List) when is_list(List) ->
    lists:all(fun({updated, _}) -> true; (_) -> false end, List);
second_schema_ok(_) ->
    false.

version_number({selected, _, Rows}) ->
    case [to_list(Value) || {Name, Value} <- rows_as_pairs(Rows), to_list(Name) =:= "version"] of
        ["3" | _] ->
            3;
        [Other | _] ->
            Other;
        [] ->
            missing
    end;
version_number(Other) ->
    Other.

rows_as_pairs(Rows) ->
    [pair(Row) || Row <- Rows].

pair({A, B}) ->
    {A, B};
pair([A, B]) ->
    {A, B}.

denied_append_batch() ->
    Escaped = binary:replace(script("AppendStreamExpectedVersionAny"), <<"'">>, <<"''">>, [global]),
    lists:flatten([
        "DECLARE @newMessages dbo.NewStreamMessages; ",
        "INSERT INTO @newMessages (Id, Created, [Type], JsonData, JsonMetadata) ",
        "VALUES ('", ?GUID, "', '2020-01-02T03:04:05', N'type', N'{}', NULL); ",
        "EXEC sp_executesql N'", binary_to_list(Escaped), "', ",
        "N'@streamId CHAR(42), @streamIdOriginal NVARCHAR(1000), ",
        "@newMessages dbo.NewStreamMessages READONLY, @hasMessages INT', ",
        "@streamId = '", ?GUID, "', @streamIdOriginal = N'", ?GUID,
        "', @newMessages = @newMessages, @hasMessages = 1;"
    ]).

exec_batch(Name, Decl, Assignments) ->
    Escaped = binary:replace(script(Name), <<"'">>, <<"''">>, [global]),
    lists:flatten([
        "EXEC sp_executesql N'", binary_to_list(Escaped), "', N'", Decl, "', ",
        Assignments
    ]).

script(Name) ->
    sql_stream_store_mssql_scripts:read(Name).

script_path(Name) ->
    filename:join(code:priv_dir(sql_stream_store_mssql), Name ++ ".sql").

fixture(Config) ->
    proplists:get_value(fixture, Config).

conn(Config) ->
    maps:get(connection, fixture(Config)).

query(Conn, Sql) when is_binary(Sql) ->
    query(Conn, binary_to_list(Sql));
query(Conn, Sql) ->
    odbc:sql_query(Conn, Sql, sql_stream_store_mssql_container:command_timeout()).

param(Conn, Sql, Params) ->
    odbc:param_query(Conn, Sql, Params, sql_stream_store_mssql_container:command_timeout()).

query_ok(Conn, Sql) ->
    case query(Conn, Sql) of
        {updated, _} ->
            ok;
        List when is_list(List) ->
            ok;
        {error, Reason} ->
            {error, Reason}
    end.

selected_rows({selected, _, Rows}) ->
    Rows;
selected_rows(List) when is_list(List) ->
    lists:append([Rows || {selected, _, Rows} <- List]);
selected_rows(_) ->
    [].

result_sets({selected, _, Rows}) ->
    [Rows];
result_sets(List) when is_list(List) ->
    [Rows || {selected, _, Rows} <- List];
result_sets(Other) ->
    Other.

error_message({error, {_State, _Native, Message}}) ->
    Message;
error_message({error, Message}) ->
    Message;
error_message(Other) ->
    error({expected_error, Other}).

server_message(Message) ->
    Text = to_list(Message),
    case string:find(Text, "[SQL Server]") of
        nomatch ->
            Text;
        Found ->
            string:slice(Found, length("[SQL Server]"))
    end.

to_list(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            binary_to_list(Bin)
    end;
to_list(List) when is_list(List) ->
    List;
to_list(Other) ->
    Other.

utf16(String) ->
    unicode:characters_to_binary(String, utf8, {utf16, little}).

long_text({selected, _, [{Value}]}) ->
    decode_long(Value);
long_text(List) when is_list(List) ->
    case selected_rows(List) of
        [{Value}] ->
            decode_long(Value);
        Other ->
            Other
    end;
long_text(Other) ->
    Other.

decode_long(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            {binary, byte_size(Bin)}
    end;
decode_long(List) when is_list(List) ->
    List;
decode_long(Other) ->
    Other.

summarize({error, Reason}) ->
    {error, Reason};
summarize({selected, Cols, Rows}) ->
    {selected, length(Cols), length(Rows)};
summarize(List) when is_list(List) ->
    [summarize(Item) || Item <- List];
summarize(Other) ->
    Other.

summarize_long({selected, _, [{Value}]}) ->
    {selected, size_of(Value), prefix_of(Value)};
summarize_long(Other) ->
    summarize(Other).

size_of(Bin) when is_binary(Bin) ->
    byte_size(Bin);
size_of(List) when is_list(List) ->
    length(List);
size_of(_) ->
    0.

prefix_of(Bin) when is_binary(Bin) ->
    binary:part(Bin, 0, min(8, byte_size(Bin)));
prefix_of(List) when is_list(List) ->
    lists:sublist(List, 8);
prefix_of(Other) ->
    Other.

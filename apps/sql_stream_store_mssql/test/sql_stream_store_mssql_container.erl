%%%-------------------------------------------------------------------
%% @doc Docker CLI wrapper matching `SqlServerContainer`.
%%
%% Image `mcr.microsoft.com/mssql/server:2017-latest`, name
%% `sql-stream-store-tests-mssql`, host port 11433 to container port
%% 1433, `ACCEPT_EULA=Y`, `SA_PASSWORD=E@syP@ssw0rd`, user `sa`.
%% Reuses a running container for the rest of this test run. The run
%% removes it when Common Test finishes. Does not remap the port. Does
%% not pool fixtures. Does not set `MultipleActiveResultSets`.
%%
%% Connect retries are Polly `WaitAndRetryAsync(30, 500ms)`: one
%% attempt plus 30 retries. Create-database retries are
%% `WaitAndRetryAsync(3, 1s)`. Command timeout is 30 seconds.
%% `LoginTimeout` is not a valid connection-string attribute; the
%% odbc `{timeout, Milliseconds}` option is used instead.
%%
%% ODBC Driver 18 defaults to `Encrypt=yes`. Microsoft.Data.SqlClient
%% 2.1.2 defaults to encrypt off. The first real connect omits
%% `Encrypt`. That failed with SQLSTATE 08001:
%% `SSL Provider: certificate verify failed:self-signed certificate`.
%% Later connects set `Encrypt=no`. No certificate is installed.
%% The smoke connection string was:
%% `Driver={ODBC Driver 18 for SQL Server};Server=127.0.0.1,11433;Uid=sa;Pwd={E@syP@ssw0rd};Database={sss-v3-...};Encrypt=no`.
%%
%% An odbc connection is owned by the process that called
%% `odbc:connect`. Callers must connect and query in the same process.
%% This module does not spawn a helper and hand the reference out.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_container).

%% OTP 29 deprecates the whole odbc module. The plan requires it.
-compile({nowarn_deprecated_function, [
    {odbc, connect, 2},
    {odbc, disconnect, 1},
    {odbc, sql_query, 2},
    {odbc, sql_query, 3}
]}).

-export([
    ensure_started/0,
    remove_if_used/0,
    create_database/1,
    drop_database/1,
    connect/1,
    connect/3,
    disconnect/1,
    max_long_column_size/0,
    command_timeout/0
]).

-define(IMAGE, "mcr.microsoft.com/mssql/server:2017-latest").
-define(NAME, "sql-stream-store-tests-mssql").
-define(HOST_PORT, 11433).
-define(CONTAINER_PORT, 1433).
-define(HOST, "127.0.0.1").
-define(USER, "sa").
-define(PASSWORD, "E@syP@ssw0rd").
-define(DRIVER, "ODBC Driver 18 for SQL Server").
%% Command timeout default. Also the odbc connect timeout: LoginTimeout
%% in the connection string is SQLSTATE 01S00.
-define(COMMAND_TIMEOUT_MS, 30000).
%% OTP odbc caps SQL_WLONGVARCHAR bind buffers to this column size.
%% Driver 18 describes NVARCHAR(max) as SQL_WVARCHAR with size 0, so the
%% stock port does not apply the cap. script/odbcserver-driver18.patch
%% does, when CI builds odbcserver. 0 means the historical 8001-byte default.
-define(MAX_LONG_COLUMN_SIZE, 100000).
%% Polly WaitAndRetryAsync(30, 500ms): initial attempt plus 30 retries.
-define(READY_RETRIES, 30).
-define(READY_INTERVAL_MS, 500).
%% Polly WaitAndRetryAsync(3, 1s).
-define(CREATE_RETRIES, 3).
-define(CREATE_INTERVAL_MS, 1000).
-define(ENCRYPT_KEY, {?MODULE, encrypt}).
-define(USED, {?MODULE, used}).

-spec ensure_started() -> ok | {error, term()}.
ensure_started() ->
    case ensure_odbc() of
        ok ->
            case port_conflict() of
                ok ->
                    ensure_started_1();
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

-spec create_database(string()) -> ok | {error, term()}.
create_database(Name) ->
    case valid_database_name(Name) of
        true ->
            create_database(Name, ?CREATE_RETRIES + 1);
        false ->
            {error, {invalid_database_name, Name}}
    end.

-spec drop_database(string()) -> ok | {error, term()}.
drop_database(Name) ->
    case valid_database_name(Name) of
        true ->
            drop_database_1(Name);
        false ->
            {error, {invalid_database_name, Name}}
    end.

%% Connect from the calling process. The reference is only usable there.
-spec connect(master | string()) -> {ok, pid(), string()} | {error, term()}.
connect(Database) ->
    connect(Database, ?USER, ?PASSWORD).

%% Same connect, as a login other than sa. The caller owns the reference.
-spec connect(master | string(), string(), string()) ->
    {ok, pid(), string()} | {error, term()}.
connect(Database, User, Password) ->
    case ensure_odbc() of
        ok ->
            connect(Database, User, Password, encrypt_mode());
        {error, _} = Error ->
            Error
    end.

-spec max_long_column_size() -> non_neg_integer().
max_long_column_size() ->
    ?MAX_LONG_COLUMN_SIZE.

-spec command_timeout() -> pos_integer().
command_timeout() ->
    ?COMMAND_TIMEOUT_MS.

-spec disconnect(pid()) -> ok.
disconnect(Conn) ->
    try odbc:disconnect(Conn) of
        ok ->
            ok;
        {error, _} ->
            ok
    catch
        _:_ ->
            ok
    end.

create_database(Name, 1) ->
    case create_database_once(Name) of
        ok ->
            ok;
        {error, Reason} ->
            {error, {create_database, Name, Reason}}
    end;
create_database(Name, Attempts) when Attempts > 1 ->
    case create_database_once(Name) of
        ok ->
            ok;
        {error, _} ->
            timer:sleep(?CREATE_INTERVAL_MS),
            create_database(Name, Attempts - 1)
    end.

create_database_once(Name) ->
    case connect(master) of
        {ok, Conn, _} ->
            try
                query_result(odbc:sql_query(Conn, create_sql(Name), ?COMMAND_TIMEOUT_MS))
            after
                disconnect(Conn)
            end;
        {error, _} = Error ->
            Error
    end.

%% Same batch as `SqlServerContainer.CreateDatabase`. Names are always
%% bracketed. The file scripts are not involved.
create_sql(Name) ->
    Bracket = "[" ++ Name ++ "]",
    "CREATE DATABASE " ++ Bracket ++ "\n" ++
        "ALTER DATABASE " ++ Bracket ++ " SET SINGLE_USER\n" ++
        "ALTER DATABASE " ++ Bracket ++ " SET COMPATIBILITY_LEVEL=110\n" ++
        "ALTER DATABASE " ++ Bracket ++ " SET MULTI_USER".

drop_database_1(Name) ->
    case connect(master) of
        {ok, Conn, _} ->
            Query = "DROP DATABASE [" ++ Name ++ "]",
            try
                query_result(odbc:sql_query(Conn, Query, ?COMMAND_TIMEOUT_MS))
            after
                disconnect(Conn)
            end;
        {error, Reason} ->
            {error, {drop_database, Name, Reason}}
    end.

query_result({updated, _}) ->
    ok;
query_result(Results) when is_list(Results) ->
    case lists:all(fun is_updated/1, Results) of
        true ->
            ok;
        false ->
            {error, {unexpected_result, Results}}
    end;
query_result({error, Reason}) ->
    {error, Reason};
query_result(Other) ->
    {error, {unexpected_result, Other}}.

is_updated({updated, _}) ->
    true;
is_updated(_) ->
    false.

connect(Database, User, Password, Mode) ->
    String = connection_string(Database, User, Password, Mode),
    case odbc:connect(String, connect_options()) of
        {ok, Ref} ->
            {ok, Ref, String};
        {error, Reason} when Mode =:= default ->
            case tls_error(Reason) of
                true ->
                    ok = remember_encrypt_no(),
                    log_tls_fallback(Reason, connection_string(Database, User, Password, no)),
                    connect(Database, User, Password, no);
                false ->
                    {error, {connect, String, Reason}}
            end;
        {error, Reason} ->
            {error, {connect, String, Reason}}
    end.

connect_options() ->
    [
        {timeout, ?COMMAND_TIMEOUT_MS},
        {extended_errors, on},
        {max_long_column_size, ?MAX_LONG_COLUMN_SIZE}
    ].

connection_string(Database, User, Password, Mode) ->
    "Driver={" ++ ?DRIVER ++ "};Server=" ++ ?HOST ++ "," ++
        integer_to_list(?HOST_PORT) ++ ";Uid=" ++ User ++
        ";Pwd={" ++ Password ++ "};" ++ database_attribute(Database) ++
        encrypt_attribute(Mode).

database_attribute(master) ->
    "Database=master";
database_attribute(Name) when is_list(Name) ->
    "Database={" ++ Name ++ "}".

encrypt_attribute(default) ->
    "";
encrypt_attribute(no) ->
    ";Encrypt=no".

encrypt_mode() ->
    persistent_term:get(?ENCRYPT_KEY, default).

remember_encrypt_no() ->
    persistent_term:put(?ENCRYPT_KEY, no),
    ok.

log_tls_fallback(Reason, String) ->
    try
        ct:pal(
            "mssql tls fallback reason=~p connection_string=~s",
            [Reason, String]
        )
    catch
        _:_ ->
            ok
    end.

tls_error({_SqlState, _Native, Message}) ->
    tls_text(Message);
tls_error(Reason) ->
    tls_text(Reason).

tls_text(Text) when is_binary(Text) ->
    tls_text(binary_to_list(Text));
tls_text(Text) when is_list(Text) ->
    case io_lib:printable_list(Text) of
        true ->
            Lower = string:lowercase(Text),
            contains(Lower, "ssl") orelse
                contains(Lower, "certificate") orelse
                contains(Lower, "encrypt") orelse
                contains(Lower, "tls");
        false ->
            false
    end;
tls_text(_) ->
    false.

contains(Text, Needle) ->
    string:find(Text, Needle) =/= nomatch.

valid_database_name(Name) when is_list(Name) ->
    re:run(Name, "^sss-v3-[0-9a-f]{32}$", [{capture, none}]) =:= match;
valid_database_name(_) ->
    false.

ensure_odbc() ->
    case application:ensure_all_started(odbc) of
        {ok, _} ->
            ok;
        {error, Reason} ->
            {error, {odbc, Reason}}
    end.

%% Stop and delete the container if this VM started or reused it.
%% A missing container is already gone. Do not fail the run for that.
-spec remove_if_used() -> ok.
remove_if_used() ->
    case persistent_term:get(?USED, false) of
        true ->
            remove();
        false ->
            ok
    end.

ensure_started_1() ->
    mark_used(),
    case container_state() of
        running ->
            wait_until_ready();
        restarting ->
            wait_until_ready();
        missing ->
            start_new();
        _Stopped ->
            start_existing()
    end.

start_existing() ->
    case docker(["start", ?NAME]) of
        {ok, _} ->
            case container_state() of
                exited ->
                    {error, {container_exited, logs()}};
                _ ->
                    wait_until_ready()
            end;
        {error, _} = Error ->
            Error
    end.

start_new() ->
    case docker([
        "run",
        "-d",
        "--name",
        ?NAME,
        "-p",
        port_mapping(),
        "-e",
        "ACCEPT_EULA=Y",
        "-e",
        "SA_PASSWORD=" ++ ?PASSWORD,
        ?IMAGE
    ]) of
        {ok, _} ->
            case container_state() of
                exited ->
                    {error, {container_exited, logs()}};
                _ ->
                    wait_until_ready()
            end;
        {error, {docker_exit, _, Output}} = Error ->
            case port_taken(Output) of
                true ->
                    {error, {port_in_use, ?HOST_PORT, Output}};
                false ->
                    case string:find(Output, "already in use") of
                        nomatch ->
                            Error;
                        _ ->
                            case container_state() of
                                missing ->
                                    Error;
                                _ ->
                                    ensure_started_1()
                            end
                    end
            end;
        {error, _} = Error ->
            Error
    end.

%% Running containers publishing 11433, other than this one, own the port.
%% Stop rather than remap.
port_conflict() ->
    case docker([
        "ps",
        "--filter",
        "publish=" ++ integer_to_list(?HOST_PORT),
        "--format",
        "{{.Names}}"
    ]) of
        {ok, Output} ->
            case lines(Output) -- [?NAME] of
                [] ->
                    ok;
                Other ->
                    {error, {port_in_use, ?HOST_PORT, Other}}
            end;
        {error, _} = Error ->
            Error
    end.

port_taken(Output) ->
    string:find(Output, "port is already allocated") =/= nomatch orelse
        string:find(Output, "address already in use") =/= nomatch.

container_state() ->
    case docker(["inspect", "-f", "{{.State.Status}}", ?NAME]) of
        {ok, Output} ->
            case string:trim(Output) of
                "running" ->
                    running;
                "restarting" ->
                    restarting;
                "exited" ->
                    exited;
                "" ->
                    missing;
                _ ->
                    stopped
            end;
        {error, _} ->
            missing
    end.

wait_until_ready() ->
    wait_until_ready(?READY_RETRIES + 1).

wait_until_ready(Attempts) ->
    case container_state() of
        exited ->
            {error, {container_exited, logs()}};
        _ when Attempts > 1 ->
            case probe_connect() of
                ok ->
                    ok;
                {error, _} ->
                    timer:sleep(?READY_INTERVAL_MS),
                    wait_until_ready(Attempts - 1)
            end;
        _ ->
            case probe_connect() of
                ok ->
                    ok;
                {error, Reason} ->
                    {error, {mssql_not_ready, Reason, logs()}}
            end
    end.

probe_connect() ->
    case connect(master) of
        {ok, Conn, _} ->
            disconnect(Conn);
        {error, _} = Error ->
            Error
    end.

logs() ->
    case docker(["logs", "--tail", "120", ?NAME]) of
        {ok, Output} ->
            Output;
        {error, {docker_exit, _, Output}} ->
            Output;
        {error, Reason} ->
            lists:flatten(io_lib:format("~p", [Reason]))
    end.

mark_used() ->
    persistent_term:put(?USED, true).

remove() ->
    case docker(["rm", "-f", ?NAME]) of
        {ok, _} ->
            persistent_term:erase(?USED),
            ok;
        {error, docker_not_found} ->
            ok;
        {error, {docker_exit, _, Output}} ->
            case container_missing(Output) of
                true ->
                    persistent_term:erase(?USED),
                    ok;
                false ->
                    error({remove_container, ?NAME, Output})
            end;
        {error, docker_socket} ->
            error({remove_container, ?NAME, docker_socket});
        {error, {docker_socket, Output}} ->
            error({remove_container, ?NAME, Output});
        {error, Reason} ->
            error({remove_container, ?NAME, Reason})
    end.

container_missing(Output) ->
    string:find(Output, "No such container") =/= nomatch orelse
        string:find(Output, "No such object") =/= nomatch.

port_mapping() ->
    integer_to_list(?HOST_PORT) ++ ":" ++ integer_to_list(?CONTAINER_PORT).

lines(Output) ->
    [Line || Line <- string:split(string:trim(Output), "\n", all), Line =/= ""].

docker(Args) ->
    case os:find_executable("docker") of
        false ->
            {error, docker_not_found};
        Docker ->
            Port = open_port(
                {spawn_executable, Docker},
                [binary, exit_status, stderr_to_stdout, {args, Args}]
            ),
            classify(collect(Port, []))
    end.

classify({error, {docker_exit, _Status, Output}} = Error) ->
    case socket_error(Output) of
        true ->
            {error, {docker_socket, Output}};
        false ->
            Error
    end;
classify(Other) ->
    Other.

socket_error(Output) when is_list(Output) ->
    string:find(Output, "permission denied") =/= nomatch orelse
        string:find(Output, "Cannot connect to the Docker daemon") =/= nomatch orelse
        string:find(Output, "dial unix") =/= nomatch orelse
        string:find(Output, "docker.sock") =/= nomatch;
socket_error(_) ->
    false.

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} ->
            collect(Port, [Data | Acc]);
        {Port, {exit_status, 0}} ->
            {ok, binary_to_list(iolist_to_binary(lists:reverse(Acc)))};
        {Port, {exit_status, Status}} ->
            {error, {docker_exit, Status, binary_to_list(iolist_to_binary(lists:reverse(Acc)))}}
    after 1200000 ->
        port_close(Port),
        {error, docker_timeout}
    end.

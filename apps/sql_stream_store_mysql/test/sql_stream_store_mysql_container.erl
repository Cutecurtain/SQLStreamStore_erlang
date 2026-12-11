%%%-------------------------------------------------------------------
%% @doc Docker CLI wrapper matching `MySqlContainer`.
%%
%% Image `mysql:5.6`, name `sql-stream-store-tests-mysql`, port 3306,
%% `MYSQL_ALLOW_EMPTY_PASSWORD=1`, user `root`, no password. Reuses a
%% running container for the rest of this test run. The run removes it
%% when Common Test finishes. Once it accepts connections, sets
%% `max_connections` to 1024. Does not remap the port.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mysql_container).

-export([
    ensure_started/0,
    remove_if_used/0,
    create_database/0,
    create_database/1,
    drop_database/1,
    connect/1,
    connection_opts/1
]).

-define(IMAGE, "mysql:5.6").
-define(NAME, "sql-stream-store-tests-mysql").
-define(PORT, 3306).
-define(USER, "root").
-define(HOST, "127.0.0.1").
%% C# retries 30 times, 500 ms apart. The 5.6 entrypoint often needs
%% longer than that on a cold start, so allow about twice as long.
-define(READY_ATTEMPTS, 60).
-define(READY_INTERVAL_MS, 500).
-define(USED, {?MODULE, used}).

-spec ensure_started() -> ok | {error, term()}.
ensure_started() ->
    case port_conflict() of
        ok ->
            ensure_started_1();
        {error, _} = Error ->
            Error
    end.

-spec create_database() -> string().
create_database() ->
    create_database(database_name()).

-spec create_database(string()) -> string().
create_database(Name) ->
    {ok, Conn} = connect(undefined),
    Query = "CREATE DATABASE `" ++ Name ++ "`",
    try
        case mysql:query(Conn, Query) of
            ok ->
                Name;
            {error, Reason} ->
                error({create_database, Name, Reason})
        end
    after
        stop_connection(Conn)
    end.

-spec drop_database(string()) -> ok.
drop_database(Name) ->
    {ok, Conn} = connect(undefined),
    Query = "DROP DATABASE IF EXISTS `" ++ Name ++ "`",
    try
        case mysql:query(Conn, Query) of
            ok ->
                ok;
            {error, Reason} ->
                error({drop_database, Name, Reason})
        end
    after
        stop_connection(Conn)
    end.

-spec connect(string() | undefined) -> {ok, pid()} | {error, term()}.
connect(Database) ->
    mysql:start_link(connection_opts(Database)).

-spec connection_opts(string() | undefined) -> list().
connection_opts(Database) ->
    Base = [
        {host, ?HOST},
        {port, ?PORT},
        {user, ?USER},
        {password, ""},
        {connect_timeout, 5000},
        {query_timeout, 5000}
    ],
    case Database of
        undefined ->
            Base;
        Name ->
            [{database, Name} | Base]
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
        stopped ->
            case docker(["start", ?NAME]) of
                {ok, _} ->
                    wait_until_ready();
                {error, _} = Error ->
                    Error
            end;
        missing ->
            start_new()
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
        "MYSQL_ALLOW_EMPTY_PASSWORD=1",
        ?IMAGE
    ]) of
        {ok, _} ->
            wait_until_ready();
        {error, {docker_exit, _, Output}} = Error ->
            case port_taken(Output) of
                true ->
                    {error, {port_in_use, ?PORT, Output}};
                false ->
                    case string:find(Output, "already in use") of
                        nomatch ->
                            Error;
                        _ ->
                            ensure_started_1()
                    end
            end;
        {error, _} = Error ->
            Error
    end.

%% Running containers publishing 3306, other than this one, own the port.
%% Stop rather than remap.
port_conflict() ->
    case docker(["ps", "--filter", "publish=" ++ integer_to_list(?PORT), "--format", "{{.Names}}"]) of
        {ok, Output} ->
            case lines(Output) -- [?NAME] of
                [] ->
                    ok;
                Other ->
                    {error, {port_in_use, ?PORT, Other}}
            end;
        {error, _} = Error ->
            Error
    end.

port_taken(Output) ->
    string:find(Output, "port is already allocated") =/= nomatch orelse
        string:find(Output, "address already in use") =/= nomatch.

container_state() ->
    case docker(["inspect", "-f", "{{.State.Running}}", ?NAME]) of
        {ok, Output} ->
            case string:trim(Output) of
                "true" ->
                    running;
                "false" ->
                    stopped;
                _ ->
                    missing
            end;
        {error, _} ->
            missing
    end.

wait_until_ready() ->
    wait_until_ready(?READY_ATTEMPTS).

wait_until_ready(0) ->
    Logs = docker(["logs", "--tail", "40", ?NAME]),
    {error, {mysql_not_ready, Logs}};
wait_until_ready(Attempts) ->
    case probe_connect() of
        ok ->
            set_max_connections();
        {error, _} when Attempts > 1 ->
            timer:sleep(?READY_INTERVAL_MS),
            wait_until_ready(Attempts - 1);
        {error, Reason} ->
            Logs = docker(["logs", "--tail", "40", ?NAME]),
            {error, {mysql_not_ready, Reason, Logs}}
    end.

set_max_connections() ->
    case probe_query("SET GLOBAL max_connections = 1024") of
        ok ->
            ok;
        {error, Reason} ->
            {error, {max_connections, Reason}}
    end.

probe_connect() ->
    probe(fun() ->
        case connect(undefined) of
            {ok, Conn} ->
                stop_connection(Conn);
            {error, Reason} ->
                {error, Reason}
        end
    end).

probe_query(Query) ->
    probe(fun() ->
        case connect(undefined) of
            {ok, Conn} ->
                try mysql:query(Conn, Query) of
                    ok ->
                        ok;
                    {ok, _, _} ->
                        ok;
                    {error, Reason} ->
                        {error, Reason}
                after
                    stop_connection(Conn)
                end;
            {error, Reason} ->
                {error, Reason}
        end
    end).

probe(Fun) ->
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn(fun() ->
        Result =
            try Fun() of
                ok ->
                    ok;
                {error, Reason} ->
                    {error, Reason};
                Other ->
                    {error, Other}
            catch
                Class:Reason ->
                    {error, {Class, Reason}}
            end,
        Parent ! {Ref, Result}
    end),
    Mon = monitor(process, Pid),
    receive
        {Ref, Result} ->
            demonitor(Mon, [flush]),
            Result;
        {'DOWN', Mon, process, Pid, Reason} ->
            {error, Reason}
    after 10000 ->
        exit(Pid, kill),
        demonitor(Mon, [flush]),
        {error, connect_timeout}
    end.

stop_connection(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

database_name() ->
    "test_" ++ binary_to_list(hex(crypto:strong_rand_bytes(16))).

hex(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $a + N - 10.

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
        {error, Reason} ->
            error({remove_container, ?NAME, Reason})
    end.

container_missing(Output) ->
    string:find(Output, "No such container") =/= nomatch orelse
        string:find(Output, "No such object") =/= nomatch.

port_mapping() ->
    integer_to_list(?PORT) ++ ":" ++ integer_to_list(?PORT).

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
            collect(Port, [])
    end.

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} ->
            collect(Port, [Data | Acc]);
        {Port, {exit_status, 0}} ->
            {ok, binary_to_list(iolist_to_binary(lists:reverse(Acc)))};
        {Port, {exit_status, Status}} ->
            {error, {docker_exit, Status, binary_to_list(iolist_to_binary(lists:reverse(Acc)))}}
    after 300000 ->
        port_close(Port),
        {error, docker_timeout}
    end.

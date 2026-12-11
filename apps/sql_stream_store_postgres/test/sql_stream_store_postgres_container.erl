%%%-------------------------------------------------------------------
%% @doc Docker CLI wrapper matching `PostgresContainer`.
%%
%% Image `postgres:10.4-alpine`, name `sql-stream-store-tests-postgres`,
%% port 5432, command `-N 500`. Reuses a running container for the rest
%% of this test run. The run removes it when Common Test finishes. A
%% fresh container sets `POSTGRES_HOST_AUTH_METHOD=trust` so it boots
%% without a password.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_container).

-export([
    ensure_started/0,
    remove_if_used/0,
    create_database/0,
    create_database/1,
    drop_database/1,
    connect/1,
    connection_opts/1
]).

-define(IMAGE, "postgres:10.4-alpine").
-define(NAME, "sql-stream-store-tests-postgres").
-define(PORT, 5432).
-define(USER, "postgres").
-define(HOST, "127.0.0.1").
-define(READY_ATTEMPTS, 60).
-define(READY_INTERVAL_MS, 500).
-define(USED, {?MODULE, used}).

-spec ensure_started() -> ok | {error, term()}.
ensure_started() ->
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

-spec create_database() -> string().
create_database() ->
    create_database(database_name()).

-spec create_database(string()) -> string().
create_database(Name) ->
    {ok, Conn} = connect("postgres"),
    Query = "CREATE DATABASE " ++ Name,
    try
        case epgsql:squery(Conn, Query) of
            ok ->
                Name;
            {ok, _} ->
                Name;
            {ok, _, _} ->
                Name;
            {error, Reason} ->
                error({create_database, Name, Reason})
        end
    after
        epgsql:close(Conn)
    end.

-spec drop_database(string()) -> ok.
drop_database(Name) ->
    {ok, Conn} = connect("postgres"),
    try
        _ = epgsql:equery(
            Conn,
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = $1 AND pid <> pg_backend_pid()",
            [Name]
        ),
        case epgsql:squery(Conn, "DROP DATABASE IF EXISTS " ++ Name) of
            ok ->
                ok;
            {ok, _} ->
                ok;
            {ok, _, _} ->
                ok;
            {error, Reason} ->
                error({drop_database, Name, Reason})
        end
    after
        epgsql:close(Conn)
    end.

-spec connect(string()) -> {ok, pid()} | {error, term()}.
connect(Database) ->
    epgsql:connect(connection_opts(Database)).

-spec connection_opts(string()) -> map().
connection_opts(Database) ->
    #{
        host => ?HOST,
        username => ?USER,
        database => Database,
        port => ?PORT,
        timeout => 5000
    }.

start_new() ->
    case docker([
        "run",
        "-d",
        "--name",
        ?NAME,
        "-p",
        port_mapping(),
        "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        ?IMAGE,
        "-N",
        "500"
    ]) of
        {ok, _} ->
            wait_until_ready();
        {error, {docker_exit, _, Output}} = Error ->
            case string:find(Output, "already in use") of
                nomatch ->
                    Error;
                _ ->
                    ensure_started()
            end;
        {error, _} = Error ->
            Error
    end.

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
    {error, {postgres_not_ready, Logs}};
wait_until_ready(Attempts) ->
    %% epgsql crashes with {error, closed} while the entrypoint restarts
    %% postgres, and that exit is linked to the caller. Probe from a
    %% short-lived process so the suite can retry.
    case probe_connect("postgres") of
        ok ->
            ok;
        {error, _} when Attempts > 1 ->
            timer:sleep(?READY_INTERVAL_MS),
            wait_until_ready(Attempts - 1);
        {error, Reason} ->
            Logs = docker(["logs", "--tail", "40", ?NAME]),
            {error, {postgres_not_ready, Reason, Logs}}
    end.

probe_connect(Database) ->
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn(fun() ->
        Result =
            try connect(Database) of
                {ok, Conn} ->
                    epgsql:close(Conn),
                    ok;
                {error, Reason} ->
                    {error, Reason}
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

-module(in_memory_smoke_SUITE).

%% Phase 0 only. Not an acceptance wrapper. The factory in Config must
%% be this app's fixture. If the root hook wins, the match fails and
%% the case stops. Do not edit the hook or the root config.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    factory_is_in_memory/1,
    start_returns_live_store/1,
    second_instance_does_not_see_first/1,
    dispose_then_read_all_is_disposed/1,
    set_utc_now_visible_on_next_append/1,
    no_file_and_no_schema/1,
    set_disable_deletion_tracking_not_supported/1
]).

-define(SCHEMA_EXPORTS, [
    create_schema_if_not_exists,
    drop_all,
    check_schema,
    get_schema_creation_script,
    grant_read,
    grant_append
]).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [
        factory_is_in_memory,
        start_returns_live_store,
        second_instance_does_not_see_first,
        dispose_then_read_all_is_disposed,
        set_utc_now_visible_on_next_append,
        no_file_and_no_schema,
        set_disable_deletion_tracking_not_supported
    ].

init_per_testcase(no_file_and_no_schema, Config) ->
    assert_factory(Config),
    Before = snapshot(),
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{files_before, Before}, {fixture, Fixture} | Config];
init_per_testcase(_Case, Config) ->
    assert_factory(Config),
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Must succeed when the case already disposed the store.
end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            ok;
        Fixture ->
            ok = sql_stream_store_in_memory_fixture:stop(Fixture)
    end,
    Config.

factory_is_in_memory(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    case Factory of
        {sql_stream_store_in_memory_fixture, start, []} ->
            ok;
        {sql_stream_store_postgres_fixture, _, _} ->
            ct:fail("root Postgres factory won; not editing the hook or root config");
        Other ->
            ct:fail({unexpected_factory, Other})
    end.

start_returns_live_store(_Config) ->
    {ok, Fixture} = sql_stream_store_in_memory_fixture:start(),
    try
        sql_stream_store_in_memory_fixture = maps:get(fixture, Fixture),
        {store, sql_stream_store_in_memory_store, Pid} = maps:get(store, Fixture),
        true = is_pid(Pid),
        true = is_process_alive(Pid),
        0 = maps:get(min_position, Fixture),
        500 = maps:get(max_subscription_count, Fixture)
    after
        ok = sql_stream_store_in_memory_fixture:stop(Fixture)
    end.

second_instance_does_not_see_first(Config) ->
    Fixture = fixture(Config),
    Store = store(Fixture),
    Get = maps:get(get_utc_now, Fixture),
    Before = Get(),
    MessageId = <<"11111111-1111-1111-1111-111111111111">>,
    {ok, #append_result{current_version = 0, current_position = 0}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream-1">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(MessageId)]
        ),
    After = Get(),
    {ok, #read_stream_page{status = success, messages = [Read]}} =
        sql_stream_store:read_stream_forwards(Store, <<"stream-1">>, 0, 10, true),
    MessageId = Read#stream_message.message_id,
    <<"stream-1">> = Read#stream_message.stream_id,
    0 = Read#stream_message.stream_version,
    0 = Read#stream_message.position,
    true = is_integer(Read#stream_message.created_utc),
    true = Read#stream_message.created_utc >= Before,
    true = Read#stream_message.created_utc =< After,
    {ok, Fixture2} = sql_stream_store_in_memory_fixture:start(),
    try
        {store, sql_stream_store_in_memory_store, Pid2} = maps:get(store, Fixture2),
        {store, _, Pid1} = Store,
        true = is_process_alive(Pid2),
        true = Pid2 =/= Pid1,
        {ok, #read_stream_page{
            stream_id = <<"stream-1">>,
            status = stream_not_found,
            from_stream_version = 0,
            next_stream_version = -1,
            last_stream_version = -1,
            last_stream_position = -1,
            is_end = true,
            messages = []
        }} = sql_stream_store:read_stream_forwards(
            maps:get(store, Fixture2),
            <<"stream-1">>,
            0,
            10,
            true
        )
    after
        ok = sql_stream_store_in_memory_fixture:stop(Fixture2)
    end.

dispose_then_read_all_is_disposed(Config) ->
    Fixture = fixture(Config),
    Store = store(Fixture),
    {store, sql_stream_store_in_memory_store, Pid} = Store,
    ok = sql_stream_store:dispose(Store),
    false = is_process_alive(Pid),
    false = lists:keymember(Pid, 2, supervisor:which_children(sql_stream_store_in_memory_store_sup)),
    {error, disposed} = sql_stream_store:read_all_forwards(Store, 0, 10, true),
    ok = sql_stream_store:dispose(Store),
    false = is_process_alive(Pid).

set_utc_now_visible_on_next_append(Config) ->
    Fixture = fixture(Config),
    StartedAt = (maps:get(get_utc_now, Fixture))(),
    %% Not the time at start. A timestamp captured only in init fails.
    Fixed = 1600000000000000,
    true = is_integer(Fixed),
    true = Fixed =/= StartedAt,
    ok = sql_stream_store_acceptance:set_utc_now(Config, fun() -> Fixed end),
    Fixed = (maps:get(get_utc_now, Fixture))(),
    MessageId = <<"22222222-2222-2222-2222-222222222222">>,
    {ok, _} = sql_stream_store:append_to_stream(
        store(Fixture),
        <<"stream-clock">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(MessageId)]
    ),
    {ok, #read_stream_page{status = success, messages = [Read]}} =
        sql_stream_store:read_stream_forwards(
            store(Fixture),
            <<"stream-clock">>,
            0,
            10,
            true
        ),
    MessageId = Read#stream_message.message_id,
    Fixed = Read#stream_message.created_utc.

no_file_and_no_schema(Config) ->
    Fixture = fixture(Config),
    false = maps:is_key(path, Fixture),
    false = maps:is_key(connection, Fixture),
    assert_no_schema_exports(),
    Before = proplists:get_value(files_before, Config),
    Before = snapshot(),
    {store, sql_stream_store_in_memory_store, Pid} = store(Fixture),
    assert_no_port(Pid),
    {ok, Extra} = sql_stream_store_in_memory_fixture:start(),
    try
        false = maps:is_key(path, Extra),
        false = maps:is_key(connection, Extra),
        {store, sql_stream_store_in_memory_store, ExtraPid} = maps:get(store, Extra),
        true = is_process_alive(ExtraPid),
        assert_no_port(ExtraPid),
        Before = snapshot()
    after
        ok = sql_stream_store_in_memory_fixture:stop(Extra)
    end.

%% The case fails if the setter returns. Do not skip it.
set_disable_deletion_tracking_not_supported(Config) ->
    try sql_stream_store_acceptance:set_disable_deletion_tracking(Config, true) of
        Returned ->
            error({setter_returned, Returned})
    catch
        error:not_supported ->
            ok
    end,
    try sql_stream_store_in_memory_fixture:disable_deletion_tracking() of
        Returned2 ->
            error({getter_returned, Returned2})
    catch
        error:not_supported ->
            ok
    end,
    %% Not a boolean flag. `false` here would hide a wired-up suite.
    false = maps:is_key(disable_deletion_tracking, fixture(Config)).

assert_factory(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_in_memory_fixture, start, []} = Factory.

fixture(Config) ->
    proplists:get_value(fixture, Config).

store(Fixture) ->
    maps:get(store, Fixture).

message(MessageId) ->
    #new_stream_message{
        message_id = MessageId,
        type = <<"type">>,
        json_data = <<"{\"data\": \"data\"}">>,
        json_metadata = <<"{\"meta\": \"data\"}">>
    }.

assert_no_schema_exports() ->
    Names = [Name || {Name, _Arity} <- sql_stream_store_in_memory_store:module_info(exports)],
    [] = [Name || Name <- ?SCHEMA_EXPORTS, lists:member(Name, Names)].

assert_no_port(Pid) ->
    {links, Links} = process_info(Pid, links),
    [] = [Link || Link <- Links, is_port(Link)].

%% start does not create a file. Compare the app tree and the project
%% root's regular files around start. There is no path to open.
snapshot() ->
    Root = project_root(),
    App = filename:join([Root, "apps", "sql_stream_store_in_memory"]),
    true = filelib:is_dir(App),
    lists:usort(regular_files(App) ++ top_regular_files(Root)).

regular_files(Dir) ->
    filelib:fold_files(Dir, ".*", true, fun(File, Acc) -> [File | Acc] end, []).

top_regular_files(Dir) ->
    {ok, Names} = file:list_dir(Dir),
    [filename:join(Dir, Name) || Name <- Names, filelib:is_regular(filename:join(Dir, Name))].

project_root() ->
    project_root(filename:absname(".")).

project_root(Dir) ->
    Config = filename:join(Dir, "rebar.config"),
    Apps = filename:join(Dir, "apps"),
    case filelib:is_regular(Config) andalso filelib:is_dir(Apps) of
        true ->
            Dir;
        false ->
            Parent = filename:dirname(Dir),
            true = Parent =/= Dir,
            project_root(Parent)
    end.

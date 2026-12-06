-module(in_memory_isolation_SUITE).

%% Not an acceptance wrapper. No schema version, no grant, no file.
%% Each `start` is a new process. A second instance must not see the
%% first. Disposing one must not dispose the other. A store started
%% after another was disposed starts at head -1 with its own root.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    second_instance_does_not_see_first_streams/1,
    disposing_first_does_not_dispose_second/1,
    store_after_dispose_starts_at_head_minus_one_with_own_root/1
]).

-define(ROOT_STREAM_ID, <<"<in-memory-root-message>">>).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [
        second_instance_does_not_see_first_streams,
        disposing_first_does_not_dispose_second,
        store_after_dispose_starts_at_head_minus_one_with_own_root
    ].

init_per_testcase(_Case, Config) ->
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

second_instance_does_not_see_first_streams(Config) ->
    Fixture = fixture(Config),
    Store = store(Fixture),
    MessageId = <<"11111111-1111-1111-1111-111111111111">>,
    {ok, #append_result{current_version = 0, current_position = 0}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream-1">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(MessageId)]
        ),
    {ok, Fixture2} = sql_stream_store_in_memory_fixture:start(),
    try
        Store2 = store(Fixture2),
        {store, sql_stream_store_in_memory_store, Pid2} = Store2,
        {store, sql_stream_store_in_memory_store, Pid1} = Store,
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
        }} = sql_stream_store:read_stream_forwards(Store2, <<"stream-1">>, 0, 10, true),
        {ok, #read_all_page{messages = All}} =
            sql_stream_store:read_all_forwards(Store2, 0, 10, true),
        false = lists:any(fun(Read) -> Read#stream_message.message_id =:= MessageId end, All),
        false = lists:any(fun(Read) -> Read#stream_message.stream_id =:= ?ROOT_STREAM_ID end, All),
        {ok, #read_stream_page{status = success, messages = [Read]}} =
            sql_stream_store:read_stream_forwards(Store, <<"stream-1">>, 0, 10, true),
        MessageId = Read#stream_message.message_id,
        <<"stream-1">> = Read#stream_message.stream_id
    after
        ok = sql_stream_store_in_memory_fixture:stop(Fixture2)
    end.

disposing_first_does_not_dispose_second(Config) ->
    Store = store(fixture(Config)),
    {ok, Fixture2} = sql_stream_store_in_memory_fixture:start(),
    try
        Store2 = store(Fixture2),
        {store, sql_stream_store_in_memory_store, Pid2} = Store2,
        MessageId = <<"22222222-2222-2222-2222-222222222222">>,
        {ok, #append_result{}} =
            sql_stream_store:append_to_stream(
                Store2,
                <<"stream-2">>,
                ?EXPECTED_VERSION_NO_STREAM,
                [message(MessageId)]
            ),
        ok = sql_stream_store:dispose(Store),
        {error, disposed} = sql_stream_store:read_all_forwards(Store, 0, 10, true),
        {ok, #read_stream_page{status = success, messages = [Read]}} =
            sql_stream_store:read_stream_forwards(Store2, <<"stream-2">>, 0, 10, true),
        MessageId = Read#stream_message.message_id,
        {ok, #append_result{}} =
            sql_stream_store:append_to_stream(
                Store2,
                <<"stream-2">>,
                0,
                [message(<<"33333333-3333-3333-3333-333333333333">>)]
            ),
        true = is_process_alive(Pid2)
    after
        ok = sql_stream_store_in_memory_fixture:stop(Fixture2)
    end.

store_after_dispose_starts_at_head_minus_one_with_own_root(Config) ->
    Store = store(fixture(Config)),
    {store, sql_stream_store_in_memory_store, Pid} = Store,
    %% Two messages. Head is 1, so it is not -1 and not the next store's 0.
    {ok, #append_result{current_position = 0}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream-a">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(<<"44444444-4444-4444-4444-444444444444">>)]
        ),
    {ok, #append_result{current_position = 1}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream-a">>,
            0,
            [message(<<"55555555-5555-5555-5555-555555555555">>)]
        ),
    {ok, FirstHead} = sql_stream_store:read_head_position(Store),
    true = FirstHead =/= -1,
    true = FirstHead =/= 0,
    RootId = root_message_id(Pid),
    ok = sql_stream_store:dispose(Store),
    {error, disposed} = sql_stream_store:read_all_forwards(Store, 0, 10, true),
    {ok, Fixture2} = sql_stream_store_in_memory_fixture:start(),
    try
        Store2 = store(Fixture2),
        {store, sql_stream_store_in_memory_store, Pid2} = Store2,
        {ok, -1} = sql_stream_store:read_head_position(Store2),
        {ok, #read_all_page{
            from_position = 0,
            next_position = 0,
            is_end = true,
            messages = []
        }} = sql_stream_store:read_all_forwards(Store2, 0, 10, true),
        true = root_message_id(Pid2) =/= RootId,
        {ok, #append_result{current_position = 0}} =
            sql_stream_store:append_to_stream(
                Store2,
                <<"stream-b">>,
                ?EXPECTED_VERSION_NO_STREAM,
                [message(<<"66666666-6666-6666-6666-666666666666">>)]
            ),
        {ok, 0} = sql_stream_store:read_head_position(Store2),
        true = 0 =/= FirstHead,
        {error, disposed} = sql_stream_store:read_all_forwards(Store, 0, 10, true)
    after
        ok = sql_stream_store_in_memory_fixture:stop(Fixture2)
    end.

%% First all-stream node. Not exported. The root is not a public read.
root_message_id(Pid) ->
    #{all_stream := [Root | _]} = sys:get_state(Pid),
    #stream_message{
        stream_id = ?ROOT_STREAM_ID,
        message_id = MessageId,
        stream_version = -1,
        position = -1
    } = Root,
    MessageId.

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

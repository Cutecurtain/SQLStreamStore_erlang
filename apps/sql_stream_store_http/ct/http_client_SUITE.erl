%%%-------------------------------------------------------------------
%% @doc Phase 0. Socket client, prefix stripper, and fixture spikes.
%%
%% One new in-memory store, one HAL listener, one stripper, and one
%% client per testcase. Does not use `sql_stream_store_ct_hook` and
%% does not set `store_factory`. If a request hits Postgres, stop.
%% @end
%%%-------------------------------------------------------------------

-module(http_client_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    append_through_client_is_visible_on_this_in_memory_store_only/1,
    no_follow_head_stream_returns_relative_308/1,
    read_head_position_empty_store_follows_308_and_keeps_head/1,
    append_and_read_slash_id_round_trips_as_percent_252f/1,
    append_percent_id_is_uri_format_exception_and_is_not_stored/1,
    two_fixtures_do_not_share_a_store/1,
    disposing_the_client_does_not_dispose_the_store_and_does_not_connect/1,
    disposing_the_store_does_not_dispose_the_client/1,
    base_address_without_trailing_slash_is_badarg/1,
    prefix_is_one_or_two_segments_and_generator_produces_both/1,
    application_start_does_not_listen_or_connect/1
]).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [
        append_through_client_is_visible_on_this_in_memory_store_only,
        no_follow_head_stream_returns_relative_308,
        read_head_position_empty_store_follows_308_and_keeps_head,
        append_and_read_slash_id_round_trips_as_percent_252f,
        append_percent_id_is_uri_format_exception_and_is_not_stored,
        two_fixtures_do_not_share_a_store,
        disposing_the_client_does_not_dispose_the_store_and_does_not_connect,
        disposing_the_store_does_not_dispose_the_client,
        base_address_without_trailing_slash_is_badarg,
        prefix_is_one_or_two_segments_and_generator_produces_both,
        application_start_does_not_listen_or_connect
    ].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

%% Client, stripper, listener, store. An already-disposed store must
%% not fail this.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(fixture(Config)),
    Config.

append_through_client_is_visible_on_this_in_memory_store_only(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    {store, sql_stream_store_in_memory_store, StorePid} = InMemory,
    true = is_process_alive(StorePid),
    false = proplists:get_value(store_factory, Config) =:= {sql_stream_store_http_fixture, start, []},
    Id = <<"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1">>,
    {ok, #append_result{current_version = 0, current_position = 0}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"smoke">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(Id, <<"{}">>)]
        ),
    {ok, #read_stream_page{
        status = success,
        stream_id = <<"smoke">>,
        messages = [Read]
    }} = sql_stream_store:read_stream_forwards(InMemory, <<"smoke">>, 0, 10, true),
    Id = Read#stream_message.message_id,
    <<"smoke">> = Read#stream_message.stream_id,
    <<"type">> = Read#stream_message.type,
    {ok, OtherPid} = sql_stream_store_in_memory_store:start(#{
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    Other = sql_stream_store:store(sql_stream_store_in_memory_store, OtherPid),
    try
        OtherId = <<"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa2">>,
        {ok, #append_result{}} = sql_stream_store:append_to_stream(
            Other,
            <<"other-store">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(OtherId, <<"{\"n\":2}">>)]
        ),
        {ok, #read_stream_page{status = stream_not_found, messages = []}} =
            sql_stream_store:read_stream_forwards(InMemory, <<"other-store">>, 0, 10, true),
        {ok, #read_stream_page{messages = [Still]}} =
            sql_stream_store:read_stream_forwards(InMemory, <<"smoke">>, 0, 10, true),
        Id = Still#stream_message.message_id
    after
        ok = sql_stream_store:dispose(Other)
    end.

no_follow_head_stream_returns_relative_308(Config) ->
    Fixture = fixture(Config),
    Base = sql_stream_store_http_fixture:base_address(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    {ok, #{status := 308, headers := Headers}} =
        sql_stream_store_http_transport:request(
            Base,
            <<"HEAD">>,
            <<"stream">>,
            [{<<"Accept">>, <<"application/hal+json">>}],
            <<>>,
            #{follow => false}
        ),
    Location = header(<<"location">>, Headers),
    <<"stream?d=b&p=-1&m=20">> = Location,
    nomatch = binary:match(string:lowercase(Location), <<"http">>),
    nomatch = binary:match(Location, <<":">>),
    [{<<"HEAD">>, Target}] = sql_stream_store_http_fixture:stripper_log(Fixture),
    Target = <<Prefix/binary, "/stream">>.

read_head_position_empty_store_follows_308_and_keeps_head(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    {ok, -1} = sql_stream_store:read_head_position(Store),
    [{<<"HEAD">>, First}, {<<"HEAD">>, Second}] =
        sql_stream_store_http_fixture:stripper_log(Fixture),
    First = <<Prefix/binary, "/stream">>,
    Second = <<Prefix/binary, "/stream?d=b&p=-1&m=20">>,
    nomatch = binary:match(First, <<"GET">>),
    nomatch = binary:match(Second, <<"GET">>).

append_and_read_slash_id_round_trips_as_percent_252f(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    Id = <<"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb1">>,
    {ok, #append_result{current_version = 0}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream/id">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(Id, <<"{\"k\":1}">>)]
    ),
    {ok, #read_stream_page{messages = [ClientRead]}} =
        sql_stream_store:read_stream_forwards(Store, <<"stream/id">>, 0, 10, true),
    <<"stream/id">> = ClientRead#stream_message.stream_id,
    Id = ClientRead#stream_message.message_id,
    {ok, Data} = sql_stream_store:get_json_data(ClientRead),
    true = is_binary(Data),
    #{} = json:decode(Data),
    {ok, #read_stream_page{
        status = success,
        stream_id = <<"stream/id">>,
        messages = [Stored]
    }} = sql_stream_store:read_stream_forwards(InMemory, <<"stream/id">>, 0, 10, true),
    <<"stream/id">> = Stored#stream_message.stream_id,
    Id = Stored#stream_message.message_id,
    Log = sql_stream_store_http_fixture:stripper_log(Fixture),
    true = lists:any(fun({_Method, Target}) ->
        binary:match(Target, <<"stream%252fid">>) =/= nomatch
    end, Log),
    false = lists:any(fun({_Method, Target}) ->
        binary:match(Target, <<"stream/id">>) =/= nomatch orelse
            binary:match(Target, <<"stream%2fid">>) =/= nomatch
    end, Log).

append_percent_id_is_uri_format_exception_and_is_not_stored(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    Id = <<"cccccccc-cccc-cccc-cccc-ccccccccccc1">>,
    {error, {http_status, 500, <<"UriFormatException">>}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream%id">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(Id, <<"{}">>)]
        ),
    {ok, #read_stream_page{status = stream_not_found, messages = []}} =
        sql_stream_store:read_stream_forwards(InMemory, <<"stream%id">>, 0, 10, true),
    Log = sql_stream_store_http_fixture:stripper_log(Fixture),
    Percent = [
        Target
     || {_Method, Target} <- Log,
        binary:match(Target, <<"stream%25id">>) =/= nomatch
    ],
    [_One] = Percent.

two_fixtures_do_not_share_a_store(Config) ->
    FixtureA = fixture(Config),
    {ok, FixtureB} = sql_stream_store_http_fixture:start(),
    try
        StoreA = sql_stream_store_http_fixture:store(FixtureA),
        InMemoryB = sql_stream_store_http_fixture:in_memory(FixtureB),
        Id = <<"dddddddd-dddd-dddd-dddd-ddddddddddd1">>,
        {ok, #append_result{}} = sql_stream_store:append_to_stream(
            StoreA,
            <<"only-a">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(Id, <<"{}">>)]
        ),
        {ok, #read_stream_page{status = stream_not_found, messages = []}} =
            sql_stream_store:read_stream_forwards(InMemoryB, <<"only-a">>, 0, 10, true),
        {store, sql_stream_store_in_memory_store, PidA} =
            sql_stream_store_http_fixture:in_memory(FixtureA),
        {store, sql_stream_store_in_memory_store, PidB} = InMemoryB,
        true = PidA =/= PidB
    after
        ok = sql_stream_store_http_fixture:stop(FixtureB)
    end.

disposing_the_client_does_not_dispose_the_store_and_does_not_connect(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    {store, sql_stream_store_in_memory_store, StorePid} = InMemory,
    Before = sql_stream_store_http_fixture:stripper_count(Fixture),
    ok = sql_stream_store:dispose(Store),
    true = is_process_alive(StorePid),
    Id = <<"eeeeeeee-eeee-eeee-eeee-eeeeeeeeeee1">>,
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        InMemory,
        <<"after-client-dispose">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(Id, <<"{}">>)]
    ),
    {error, disposed} = sql_stream_store:append_to_stream(
        Store,
        <<"nope">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"eeeeeeee-eeee-eeee-eeee-eeeeeeeeeee2">>, <<"{}">>)]
    ),
    Before = sql_stream_store_http_fixture:stripper_count(Fixture),
    ok = sql_stream_store:dispose(Store).

disposing_the_store_does_not_dispose_the_client(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    {store, sql_stream_store_http_store, ClientPid} = Store,
    ok = sql_stream_store:dispose(InMemory),
    true = is_process_alive(ClientPid),
    Result = sql_stream_store:append_to_stream(
        Store,
        <<"after-store-dispose">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"ffffffff-ffff-ffff-ffff-fffffffffff1">>, <<"{}">>)]
    ),
    true = Result =/= {error, disposed},
    {error, _} = Result.

base_address_without_trailing_slash_is_badarg(_Config) ->
    {error, badarg} = sql_stream_store_http_store:start_link(#{
        base_address => <<"http://127.0.0.1:9">>
    }),
    {error, badarg} = sql_stream_store_http_store:start_link(#{}).

prefix_is_one_or_two_segments_and_generator_produces_both(Config) ->
    Prefix = sql_stream_store_http_fixture:prefix(fixture(Config)),
    <<"/">> = binary:part(Prefix, 0, 1),
    true = Prefix =/= <<"/">>,
    Count = sql_stream_store_http_stripper:segment_count(Prefix),
    true = Count =:= 1 orelse Count =:= 2,
    Counts = [
        sql_stream_store_http_stripper:segment_count(sql_stream_store_http_stripper:random_prefix())
     || _ <- lists:seq(1, 80)
    ],
    true = lists:member(1, Counts),
    true = lists:member(2, Counts),
    false = lists:any(fun(N) -> N =/= 1 andalso N =/= 2 end, Counts).

application_start_does_not_listen_or_connect(Config) ->
    Fixture = fixture(Config),
    Before = sql_stream_store_http_fixture:stripper_count(Fixture),
    StoreBefore = supervisor:which_children(sql_stream_store_http_store_sup),
    FanoutBefore = supervisor:which_children(sql_stream_store_http_fanout_sup),
    {ok, _} = application:ensure_all_started(sql_stream_store_http),
    Root = supervisor:which_children(sql_stream_store_http_sup),
    true = lists:all(fun({_, Pid, supervisor, _}) -> is_pid(Pid) end, Root),
    {workers, 0} = lists:keyfind(workers, 1, supervisor:count_children(sql_stream_store_http_sup)),
    StoreBefore = supervisor:which_children(sql_stream_store_http_store_sup),
    FanoutBefore = supervisor:which_children(sql_stream_store_http_fanout_sup),
    Before = sql_stream_store_http_fixture:stripper_count(Fixture).

fixture(Config) ->
    proplists:get_value(fixture, Config).

message(Id, JsonData) ->
    #new_stream_message{
        message_id = Id,
        type = <<"type">>,
        json_data = JsonData,
        json_metadata = undefined
    }.

header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    case [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1] of
        [Value] ->
            Value;
        [] ->
            error({missing_header, Name, Headers})
    end.

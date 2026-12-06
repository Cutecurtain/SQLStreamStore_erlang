-module(sqlite_deletion_tracking_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_deletion_tracking_is_disabled_deleted_message_should_not_be_tracked'/1,
    'When_deletion_tracking_is_disabled_deleted_stream_should_not_be_tracked'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, deletion_tracking}].

groups() ->
    [{deletion_tracking, [sequence], sql_stream_store_acceptance_deletion_tracking:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_sqlite_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_deletion_tracking_is_disabled_deleted_message_should_not_be_tracked'(Config) ->
    sql_stream_store_acceptance_deletion_tracking:'When_deletion_tracking_is_disabled_deleted_message_should_not_be_tracked'(Config).

'When_deletion_tracking_is_disabled_deleted_stream_should_not_be_tracked'(Config) ->
    sql_stream_store_acceptance_deletion_tracking:'When_deletion_tracking_is_disabled_deleted_stream_should_not_be_tracked'(Config).

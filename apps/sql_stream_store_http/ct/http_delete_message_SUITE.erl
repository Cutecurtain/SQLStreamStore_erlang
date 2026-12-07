%%%-------------------------------------------------------------------
%% @doc Delete-message wrappers. Assertions stay in the acceptance module.
%%
%% The percent row is not exported and not skipped. `all/0` is this
%% module's arity-1 exports, not the acceptance `all/0`.
%% @end
%%%-------------------------------------------------------------------

-module(http_delete_message_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_delete_message_then_message_should_be_removed_from_stream'/1,
    'When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream'/1,
    'When_delete_message_that_does_not_exist_then_nothing_should_happen'/1,
    'When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number'/1,
    'When_delete_a_messages_from_stream_with_then_can_read_all_forwards'/1,
    'When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards'/1,
    'When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards'/1,
    'When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_delete_message:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('When_delete_message_then_message_should_be_removed_from_stream').
?WRAP('When_delete_message_then_deleted_message_should_be_appended_to_deleted_stream').
?WRAP('When_delete_message_that_does_not_exist_then_nothing_should_happen').
?WRAP('When_delete_last_message_in_stream_and_append_then_it_should_have_subsequent_version_number').
?WRAP('When_delete_a_messages_from_stream_with_then_can_read_all_forwards').
?WRAP('When_delete_all_messages_from_stream_with_1_messages_then_can_read_all_forwards').
?WRAP('When_delete_all_messages_from_stream_with_multiple_messages_then_can_read_all_forwards').
?WRAP('When_delete_stream_message_with_url_encodable_characters_then_should_not_throw__slash').

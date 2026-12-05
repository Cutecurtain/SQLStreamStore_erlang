%%%-------------------------------------------------------------------
%% @doc Deletion-tracking acceptance cases. One function per live C# Fact.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_deletion_tracking).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'When_deletion_tracking_is_disabled_deleted_message_should_not_be_tracked'/1,
    'When_deletion_tracking_is_disabled_deleted_stream_should_not_be_tracked'/1
]).

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_deletion_tracking_is_disabled_deleted_message_should_not_be_tracked'(Config) ->
    ok = ?A:set_disable_deletion_tracking(Config, true),
    [Message] = ?A:messages([1]),
    {ok, _} = ?A:append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, [Message]),
    ok = sql_stream_store:delete_message(
        ?A:store(Config),
        <<"stream">>,
        Message#new_stream_message.message_id
    ),
    {ok, Page} = ?A:read_backwards(Config, "$deleted", ?STREAM_VERSION_END, 1),
    0 = length(Page#read_stream_page.messages).

'When_deletion_tracking_is_disabled_deleted_stream_should_not_be_tracked'(Config) ->
    ok = ?A:set_disable_deletion_tracking(Config, true),
    {ok, _} = ?A:append(Config, "stream", ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1])),
    ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream">>, ?EXPECTED_VERSION_ANY),
    {ok, Page} = ?A:read_backwards(Config, "$deleted", ?STREAM_VERSION_END, 1),
    0 = length(Page#read_stream_page.messages).

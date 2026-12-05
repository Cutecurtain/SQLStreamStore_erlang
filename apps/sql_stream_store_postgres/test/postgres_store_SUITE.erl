-module(postgres_store_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2, append_and_read/1]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [append_and_read].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_postgres_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

append_and_read(Config) ->
    Store = maps:get(store, proplists:get_value(fixture, Config)),
    Messages = [
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000001">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        },
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000002">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        }
    ],
    {ok, #append_result{current_version = 1}} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages),
    {ok, #append_result{current_version = 1}} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages),
    {error, wrong_expected_version} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, [
            #new_stream_message{
                message_id = <<"00000000-0000-0000-0000-000000000003">>,
                type = <<"type">>,
                json_data = ?DEFAULT_JSON_DATA,
                json_metadata = ?DEFAULT_JSON_METADATA
            }
        ]),
    {ok, Page} = sql_stream_store:read_stream_forwards(
        Store,
        <<"stream-1">>,
        ?STREAM_VERSION_START,
        10,
        true
    ),
    success = Page#read_stream_page.status,
    2 = length(Page#read_stream_page.messages),
    <<"stream-1">> = (hd(Page#read_stream_page.messages))#stream_message.stream_id,
    ok.

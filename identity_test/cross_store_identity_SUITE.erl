%%%-------------------------------------------------------------------
%% @doc One stream, every store.
%%
%% Not part of default `rebar3 ct`. Run:
%%
%%   rebar3 as identity ct --dir identity_test --suite cross_store_identity_SUITE
%%
%% The same messages, the same metadata, and the same clock are written
%% to in-memory, SQLite, Postgres, MySQL, and MSSQL. The public read-back
%% must be the same value: ids, versions, positions, types, timestamps,
%% and JSON. Postgres `jsonb` may insert spaces; the decoded value is
%% what has to match, and the metadata message id is the hash of the
%% text this process built, not of the reformatted read-back.
%% @end
%%%-------------------------------------------------------------------

-module(cross_store_identity_SUITE).

-include_lib("common_test/include/ct.hrl").

%% Field order matches sql_stream_store.hrl. This suite is compiled outside
%% the apps, so it cannot use include_lib.
-define(EXPECTED_VERSION_NO_STREAM, -3).
-define(EXPECTED_VERSION_ANY, -2).

-record(new_stream_message, {
    message_id :: binary(),
    type :: binary(),
    json_data :: binary(),
    json_metadata :: binary()
}).

-record(stream_message, {
    stream_id :: binary(),
    message_id :: binary(),
    stream_version :: integer(),
    position :: integer(),
    created_utc :: integer(),
    type :: binary(),
    json_metadata :: binary() | undefined,
    json_data :: binary() | undefined,
    get_json_data :: fun(() -> {ok, binary() | undefined}) | undefined
}).

-record(append_result, {
    current_version :: integer(),
    current_position :: integer()
}).

-record(read_stream_page, {
    stream_id :: binary(),
    status :: success | stream_not_found,
    from_stream_version :: integer(),
    next_stream_version :: integer(),
    last_stream_version :: integer(),
    last_stream_position :: integer(),
    direction :: forward | backward,
    is_end :: boolean(),
    messages :: [#stream_message{}],
    read_next :: fun(() -> {ok, #read_stream_page{}} | {error, term()}) | undefined
}).

-record(read_all_page, {
    from_position :: integer(),
    next_position :: integer(),
    is_end :: boolean(),
    direction :: forward | backward,
    messages :: [#stream_message{}],
    read_next :: fun(() -> {ok, #read_all_page{}} | {error, term()}) | undefined
}).

-record(stream_metadata, {
    stream_id :: binary(),
    metadata_stream_version :: integer(),
    max_age :: integer() | undefined,
    max_count :: integer() | undefined,
    metadata_json :: binary() | undefined
}).

-record(set_stream_metadata_result, {
    current_version :: integer()
}).

-export([suite/0, all/0, init_per_suite/1, end_per_suite/1]).
-export([same_stream_on_every_store/1]).

-define(CLOCK, 1700000000000000).
-define(STREAM, <<"orders/42">>).

suite() ->
    [{timetrap, {minutes, 20}}].

all() ->
    [same_stream_on_every_store].

init_per_suite(Config) ->
    ok = compile_support(),
    ok = start_apps(),
    Config.

end_per_suite(Config) ->
    %% This profile replaces root ct_opts, so the hook's terminate does
    %% not run. Remove the containers this suite started.
    sql_stream_store_ct_hook:remove_used_containers(),
    Config.

same_stream_on_every_store(_Config) ->
    %% Fixtures use start_link. Start them in this process so the link
    %% outlives the call. The suite process exits after init_per_suite.
    case start_stores() of
        {ok, Stores} ->
            try
                compare_stores(Stores)
            after
                stop_stores(Stores)
            end;
        {error, Started, Reason} ->
            stop_stores(Started),
            ct:fail({store_start, Reason})
    end.

compare_stores(Stores) ->
    Messages = [
        message(1, random_json(), random_json()),
        message(2, random_json(), random_json()),
        message(3, random_json(), random_json())
    ],
    Tail = [message(4, random_json(), random_json())],
    MaxAge = 3600,
    MaxCount = 17,
    MetaJson = random_json(),
    ct:pal("payloads ~p tail ~p meta ~p", [Messages, Tail, MetaJson]),
    Snapshots = [
        {Name, write_one(Name, Store, Messages, Tail, MaxAge, MaxCount, MetaJson)}
        || {Name, Store, _Stop, _Fixture} <- Stores
    ],
    ExpectedMetaId = sql_stream_store_metadata:message_id(
        <<"$$", ?STREAM/binary>>,
        ?EXPECTED_VERSION_ANY,
        sql_stream_store_metadata:json(?STREAM, MaxAge, MaxCount, MetaJson)
    ),
    [{_FirstName, Expected} | Rest] = Snapshots,
    lists:foreach(
        fun({Name, Got}) ->
            case Got of
                Expected ->
                    ok;
                _ ->
                    ct:pal("~s differs~nexpected ~p~ngot ~p", [Name, Expected, Got]),
                    ct:fail({stream_differs, Name})
            end
        end,
        Rest
    ),
    ExpectedMetaId = maps:get(metadata_message_id, Expected),
    4 = length(maps:get(user_messages, Expected)),
    ok.

write_one(Name, Store, Messages, Tail, MaxAge, MaxCount, MetaJson) ->
    try
        write_and_read(Store, Messages, Tail, MaxAge, MaxCount, MetaJson)
    catch
        Class:Reason:Stack ->
            ct:pal("~s failed ~p:~p~n~p", [Name, Class, Reason, Stack]),
            erlang:raise(Class, {store_failed, Name, Reason}, Stack)
    end.

write_and_read(Store, Messages, Tail, MaxAge, MaxCount, MetaJson) ->
    {ok, FirstAppend} = sql_stream_store:append_to_stream(
        Store,
        ?STREAM,
        ?EXPECTED_VERSION_NO_STREAM,
        Messages
    ),
    {ok, SecondAppend} = sql_stream_store:append_to_stream(Store, ?STREAM, 2, Tail),
    {ok, MetaResult} = sql_stream_store:set_stream_metadata(
        Store,
        ?STREAM,
        ?EXPECTED_VERSION_ANY,
        MaxAge,
        MaxCount,
        MetaJson
    ),
    {ok, UserPage} = sql_stream_store:read_stream_forwards(Store, ?STREAM, 0, 20, true),
    {ok, MetaPage} = sql_stream_store:read_stream_forwards(
        Store,
        <<"$$", ?STREAM/binary>>,
        0,
        20,
        true
    ),
    {ok, AllPage} = sql_stream_store:read_all_forwards(Store, 0, 20, true),
    {ok, Head} = sql_stream_store:read_head_position(Store),
    {ok, Meta} = sql_stream_store:get_stream_metadata(Store, ?STREAM),
    [MetaMessage] = MetaPage#read_stream_page.messages,
    %% MySQL append `current_position` is the raw 1-based `streams.position`.
    %% The plan says not to convert it. Message positions from reads are
    %% already public and are what this snapshot compares.
    #{
        first_version => FirstAppend#append_result.current_version,
        second_version => SecondAppend#append_result.current_version,
        metadata_version => MetaResult#set_stream_metadata_result.current_version,
        head_position => Head,
        user_messages => [message_view(Message) || Message <- UserPage#read_stream_page.messages],
        metadata_message_id => MetaMessage#stream_message.message_id,
        metadata_message => message_view(MetaMessage),
        all_messages => [message_view(Message) || Message <- AllPage#read_all_page.messages],
        metadata => metadata_view(Meta)
    }.

message(Number, JsonData, JsonMetadata) ->
    #new_stream_message{
        message_id = message_id(Number),
        type = <<"order-placed">>,
        json_data = JsonData,
        json_metadata = JsonMetadata
    }.

message_id(Number) ->
    Suffix = integer_to_binary(Number),
    Pad = 12 - byte_size(Suffix),
    <<"11111111-2222-3333-4444-", (binary:copy(<<"0">>, Pad))/binary, Suffix/binary>>.

message_view(#stream_message{} = Message) ->
    {ok, Data} = sql_stream_store:get_json_data(Message),
    #{
        stream_id => Message#stream_message.stream_id,
        message_id => Message#stream_message.message_id,
        stream_version => Message#stream_message.stream_version,
        position => Message#stream_message.position,
        created_utc => Message#stream_message.created_utc,
        type => Message#stream_message.type,
        json_data => json_view(Data),
        json_metadata => json_view(Message#stream_message.json_metadata)
    }.

metadata_view(#stream_metadata{} = Meta) ->
    #{
        stream_id => Meta#stream_metadata.stream_id,
        metadata_stream_version => Meta#stream_metadata.metadata_stream_version,
        max_age => Meta#stream_metadata.max_age,
        max_count => Meta#stream_metadata.max_count,
        metadata_json => json_view(Meta#stream_metadata.metadata_json)
    }.

%% `undefined` is SQL NULL. A JSON value is the decoded term, so a
%% jsonb space does not hide a different object and does not fail a
%% store that keeps the original bytes.
json_view(undefined) ->
    undefined;
json_view(<<>>) ->
    empty;
json_view(Bin) when is_binary(Bin) ->
    json:decode(Bin).

random_json() ->
    iolist_to_binary(json:encode(#{
        <<"n">> => rand:uniform(1_000_000_000),
        <<"label">> => random_text(),
        <<"flag">> => rand:uniform(2) =:= 1,
        <<"amount">> => rand:uniform(10_000),
        <<"tags">> => [random_text(), null, rand:uniform(50)],
        <<"nested">> => #{
            <<"note">> => <<"line\nquote\"slash\\">>,
            <<"ok">> => false
        }
    })).

random_text() ->
    Bytes = crypto:strong_rand_bytes(12),
    iolist_to_binary(["r-", base64:encode(Bytes), "-", <<16#C3, 16#A4>>]).

compile_support() ->
    Root = project_root(),
    Out = filename:join([Root, "_build", "identity", "fixtures"]),
    ok = filelib:ensure_dir(filename:join(Out, "keep")),
    true = code:add_patha(Out),
    lists:foreach(
        fun(Rel) ->
            File = filename:join(Root, Rel),
            case compile:file(File, [debug_info, return, {outdir, Out}, nowarn_deprecated_function]) of
                {ok, _, _} ->
                    ok;
                Error ->
                    ct:fail({compile, File, Error})
            end
        end,
        [
            "apps/sql_stream_store_in_memory/test/sql_stream_store_in_memory_fixture.erl",
            "apps/sql_stream_store_sqlite/test/sql_stream_store_sqlite_fixture.erl",
            "apps/sql_stream_store_postgres/test/sql_stream_store_postgres_container.erl",
            "apps/sql_stream_store_postgres/test/sql_stream_store_postgres_fixture.erl",
            "apps/sql_stream_store_mysql/test/sql_stream_store_mysql_container.erl",
            "apps/sql_stream_store_mysql/test/sql_stream_store_mysql_fixture.erl",
            "apps/sql_stream_store_mssql/test/sql_stream_store_mssql_container.erl",
            "apps/sql_stream_store_mssql/test/sql_stream_store_mssql_fixture.erl"
        ]
    ).

project_root() ->
    project_root(filename:absname("")).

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

start_apps() ->
    lists:foreach(
        fun(App) ->
            {ok, _} = application:ensure_all_started(App)
        end,
        [
            sql_stream_store_in_memory,
            sql_stream_store_sqlite,
            sql_stream_store_postgres,
            sql_stream_store_mysql,
            sql_stream_store_mssql
        ]
    ).

start_stores() ->
    Specs = [
        {in_memory, fun sql_stream_store_in_memory_fixture:start/0, fun sql_stream_store_in_memory_fixture:stop/1},
        {sqlite, fun sql_stream_store_sqlite_fixture:start/0, fun sql_stream_store_sqlite_fixture:stop/1},
        {postgres, fun sql_stream_store_postgres_fixture:start/0, fun sql_stream_store_postgres_fixture:stop/1},
        {mysql, fun sql_stream_store_mysql_fixture:start/0, fun sql_stream_store_mysql_fixture:stop/1},
        {mssql, fun sql_stream_store_mssql_fixture:start/0, fun sql_stream_store_mssql_fixture:stop/1}
    ],
    start_stores(Specs, []).

start_stores([], Acc) ->
    {ok, lists:reverse(Acc)};
start_stores([{Name, Start, Stop} | Rest], Acc) ->
    case Start() of
        {ok, Fixture} ->
            ok = set_clock(Fixture),
            Store = maps:get(store, Fixture),
            start_stores(Rest, [{Name, Store, Stop, Fixture} | Acc]);
        {error, Reason} ->
            {error, Acc, {Name, Reason}}
    end.

set_clock(Fixture) ->
    Set = maps:get(set_utc_now, Fixture),
    Set(fun() -> ?CLOCK end).

stop_stores(Stores) ->
    lists:foreach(
        fun
            ({_Name, _Store, Stop, Fixture}) ->
                try Stop(Fixture) catch _:_ -> ok end;
            (_) ->
                ok
        end,
        Stores
    ).

%%%-------------------------------------------------------------------
%% @doc Port of `AllJsonSchemasTests`.
%%
%% Not HTTP. Reads the six JSON files in `priv/schema`. No listener.
%% First three bytes are not `EF BB BF`. `$schema` equals
%% `http://json-schema.org/draft-07/schema#`. `metadata.schema.json`
%% does not have `$schema` first. Parse. Do not prefix-match the file.
%% @end
%%%-------------------------------------------------------------------

-module(all_json_schemas_SUITE).

-export([suite/0, all/0, init_per_suite/1, end_per_suite/1]).
-export([
    byte_order_mark_not_present/1,
    json_schema_is_compatible_with_markdown_generator/1
]).

-define(SCHEMA, <<"http://json-schema.org/draft-07/schema#">>).
-define(BOM, <<16#EF, 16#BB, 16#BF>>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        byte_order_mark_not_present,
        json_schema_is_compatible_with_markdown_generator
    ].

%% Load so `code:priv_dir/1` can see the copied files. Do not bind a port.
init_per_suite(Config) ->
    ok = load_app(),
    Config.

end_per_suite(Config) ->
    Config.

schemas() ->
    [
        "append.schema.json",
        "delete-stream.schema.json",
        "find.schema.json",
        "delete-message.schema.json",
        "metadata.schema.json",
        "feed-browser.schema.json"
    ].

byte_order_mark_not_present(_Config) ->
    lists:foreach(
        fun(Name) ->
            row(Name, fun() ->
                Bin = read(Name),
                <<First:3/binary, _/binary>> = Bin,
                false = First =:= ?BOM
            end)
        end,
        schemas()
    ).

json_schema_is_compatible_with_markdown_generator(_Config) ->
    lists:foreach(
        fun(Name) ->
            row(Name, fun() ->
                Bin = read(Name),
                {object, Pairs} = sql_stream_store_hal_json:decode(Bin),
                {<<"$schema">>, ?SCHEMA} = lists:keyfind(<<"$schema">>, 1, Pairs),
                assert_not_prefix(Name, Pairs)
            end)
        end,
        schemas()
    ).

%% A prefix match of `"$schema"` would miss this file. The value is
%% still the draft-07 URI, after `title` and `type`.
assert_not_prefix("metadata.schema.json", [{First, _} | _]) ->
    true = First =/= <<"$schema">>;
assert_not_prefix(_Name, _Pairs) ->
    ok.

read(Name) ->
    Path = filename:join([priv_dir(), "schema", Name]),
    {ok, Bin} = file:read_file(Path),
    Bin.

priv_dir() ->
    case code:priv_dir(sql_stream_store_hal) of
        {error, Reason} ->
            error({priv_dir, Reason});
        Dir ->
            Dir
    end.

load_app() ->
    case application:load(sql_stream_store_hal) of
        ok ->
            ok;
        {error, {already_loaded, sql_stream_store_hal}} ->
            ok
    end.

row(Name, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("schema ~s failed ~p:~p", [Name, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.

%%%-------------------------------------------------------------------
%% @doc Loads SQL scripts and substitutes `__schema__`.
%%
%% Load order matches `Scripts.CreateSchema`. The SQL files themselves
%% are not modified.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_scripts).

-export([
    load_order/0,
    read_script/2,
    read_script/3,
    create_schema/1,
    create_schema/2
]).

-spec load_order() -> [string()].
load_order() ->
    [
        "Tables",
        "AppendToStream",
        "DeleteStream",
        "DeleteStreamMessages",
        "EnforceIdempotentAppend",
        "ListStreams",
        "ListStreamsStartingWith",
        "ListStreamsEndingWith",
        "Read",
        "ReadAll",
        "ReadJsonData",
        "ReadHeadPosition",
        "ReadStreamHeadPosition",
        "ReadStreamHeadVersion",
        "ReadSchemaVersion",
        "ReadStreamVersionOfMessageId",
        "Scavenge",
        "SetStreamMetadata"
    ].

-spec read_script(file:filename_all(), string() | atom() | binary()) ->
    {ok, binary()} | {error, term()}.
read_script(PrivDir, Name) ->
    read_script(PrivDir, Name, <<"public">>).

-spec read_script(
    file:filename_all(),
    string() | atom() | binary(),
    binary() | atom() | string()
) -> {ok, binary()} | {error, term()}.
read_script(PrivDir, Name, Schema) ->
    Filename = script_filename(Name),
    Path = filename:join(PrivDir, Filename),
    case file:read_file(Path) of
        {ok, Bin} ->
            {ok, binary:replace(Bin, <<"__schema__">>, schema_to_binary(Schema), [global])};
        {error, Reason} ->
            {error, {script_not_found, Name, Path, Reason}}
    end.

-spec create_schema(file:filename_all()) -> {ok, binary()} | {error, term()}.
create_schema(PrivDir) ->
    create_schema(PrivDir, <<"public">>).

-spec create_schema(file:filename_all(), binary() | atom() | string()) ->
    {ok, binary()} | {error, term()}.
create_schema(PrivDir, Schema) ->
    Loaded = [read_script(PrivDir, Name, Schema) || Name <- load_order()],
    case [Error || {error, _} = Error <- Loaded] of
        [Error | _] ->
            Error;
        [] ->
            Scripts = [Bin || {ok, Bin} <- Loaded],
            {ok, iolist_to_binary(lists:join(<<"\n">>, Scripts))}
    end.

script_filename(Name) when is_atom(Name) ->
    atom_to_list(Name) ++ ".sql";
script_filename(Name) when is_binary(Name) ->
    binary_to_list(Name) ++ ".sql";
script_filename(Name) when is_list(Name) ->
    Name ++ ".sql".

schema_to_binary(Schema) when is_binary(Schema) ->
    Schema;
schema_to_binary(Schema) when is_atom(Schema) ->
    atom_to_binary(Schema, utf8);
schema_to_binary(Schema) when is_list(Schema) ->
    unicode:characters_to_binary(Schema).

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").

schema_substitution_test() ->
    Dir = filename:join(
        "/tmp/opencode",
        "sss-scripts-" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    ok = file:make_dir(Dir),
    Path = filename:join(Dir, "Tables.sql"),
    ok = file:write_file(Path, <<"__schema__.streams __schema__">>),
    ?assertEqual({ok, <<"dbo.streams dbo">>}, read_script(Dir, "Tables", <<"dbo">>)),
    ok = file:delete(Path),
    ok = file:del_dir(Dir).

load_order_test() ->
    ?assertEqual(18, length(load_order())),
    ?assertEqual("Tables", hd(load_order())),
    ?assertEqual("SetStreamMetadata", lists:last(load_order())).

missing_script_test() ->
    {error, {script_not_found, "Tables", _, enoent}} =
        read_script("/tmp/opencode/sss-scripts-missing", "Tables", <<"dbo">>),
    ok.

-endif.

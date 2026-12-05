%%%-------------------------------------------------------------------
%% @doc Loads MSSQL script files. Does not install them.
%%
%% `Scripts.cs` does `text.Replace("dbo", Schema)`. The replace is
%% ordinal and case-sensitive. `DBO` is left alone. Schema `dbo` is a
%% no-op. The file text is not rewritten, and `@name` is not turned
%% into `?`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_scripts).

-export([read/1, read/2]).

-spec read(string() | atom()) -> binary().
read(Name) ->
    read(Name, "dbo").

-spec read(string() | atom(), string() | binary()) -> binary().
read(Name, Schema) ->
    Path = filename:join(priv_dir(), script_file(Name)),
    case file:read_file(Path) of
        {ok, Bin} ->
            binary:replace(Bin, <<"dbo">>, schema_to_binary(Schema), [global]);
        {error, Reason} ->
            error({script_not_found, Name, Path, Reason})
    end.

priv_dir() ->
    case code:priv_dir(sql_stream_store_mssql) of
        {error, bad_name} ->
            error({priv_dir, sql_stream_store_mssql});
        Dir ->
            Dir
    end.

script_file(Name) when is_atom(Name) ->
    atom_to_list(Name) ++ ".sql";
script_file(Name) when is_list(Name) ->
    Name ++ ".sql".

schema_to_binary(Schema) when is_binary(Schema) ->
    Schema;
schema_to_binary(Schema) when is_list(Schema) ->
    list_to_binary(Schema).

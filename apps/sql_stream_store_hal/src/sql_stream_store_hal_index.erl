%%%-------------------------------------------------------------------
%% @doc Index snapshot built once at listener start.
%%
%% Provider and versions are frozen here. A later append must not
%% rebuild them. Links are not this snapshot.
%%
%% The provider map is explicit. Do not chop 11 characters off an
%% Erlang module name. An unknown module is its name, as a string.
%% Do not throw.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_index).

-export([build/2]).

-spec build(sql_stream_store:store(), map()) -> map().
build({store, Module, _State}, Options) when is_map(Options) ->
    ServerName = to_binary(maps:get(server_name, Options, <<"Server">>)),
    #{
        provider => provider(Module, Options),
        versions => #{
            <<"streamStore">> => to_binary(maps:get(stream_store_version, Options, <<"unknown">>)),
            ServerName => to_binary(maps:get(server_version, Options, <<"unknown">>))
        }
    }.

provider(Module, Options) ->
    case maps:get(provider, Options, undefined) of
        undefined ->
            default_provider(Module);
        Provider ->
            to_binary(Provider)
    end.

default_provider(sql_stream_store_in_memory_store) -> <<"InMemory">>;
default_provider(sql_stream_store_postgres_store) -> <<"Postgres">>;
default_provider(sql_stream_store_mysql_store) -> <<"MySql">>;
default_provider(sql_stream_store_mssql_store) -> <<"MsSql">>;
default_provider(sql_stream_store_sqlite_store) -> <<"Sqlite">>;
default_provider(Module) when is_atom(Module) ->
    atom_to_binary(Module, utf8);
default_provider(Module) ->
    to_binary(Module).

to_binary(Value) when is_binary(Value) ->
    Value;
to_binary(Value) when is_atom(Value) ->
    atom_to_binary(Value, utf8);
to_binary(Value) when is_list(Value) ->
    case unicode:characters_to_binary(Value) of
        Binary when is_binary(Binary) ->
            Binary;
        _ ->
            iolist_to_binary(io_lib:format("~ts", [Value]))
    end;
to_binary(Value) ->
    iolist_to_binary(io_lib:format("~0tp", [Value])).

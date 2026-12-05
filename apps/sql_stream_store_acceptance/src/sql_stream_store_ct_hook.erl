%%%-------------------------------------------------------------------
%% @doc Common Test hook that injects `store_factory` into suite config.
%%
%% The store suite sets the factory, the same way `CreateFixture` does.
%% Suites do not know which store they are running against.
%%
%% Root `ct_opts` install one factory for the whole run. An application
%% `rebar.config` may declare its own. For a suite compiled into that
%% application, the app factory wins. Otherwise the hook options are
%% used, so the root Postgres factory still applies to Postgres suites.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_ct_hook).

-export([init/2, pre_init_per_suite/3, terminate/1]).

init(_Id, Opts) ->
    {ok, #{store_factory => proplists:get_value(store_factory, Opts)}}.

pre_init_per_suite(Suite, Config, #{store_factory := Default} = State) ->
    Factory = suite_store_factory(Suite, Default),
    {[{store_factory, Factory} | proplists:delete(store_factory, Config)], State}.

terminate(_State) ->
    ok.

suite_store_factory(Suite, Default) ->
    case app_store_factory(Suite) of
        {ok, Factory} ->
            Factory;
        error ->
            Default
    end.

app_store_factory(Suite) ->
    case code:which(Suite) of
        Path when is_list(Path) ->
            case app_name(Path) of
                undefined ->
                    error;
                App ->
                    read_app_factory(project_root(Path), App)
            end;
        _ ->
            error
    end.

app_name(Path) ->
    app_name_1(filename:split(Path)).

app_name_1(["_build", _Profile, "lib", App | _]) ->
    App;
app_name_1([_ | Rest]) ->
    app_name_1(Rest);
app_name_1([]) ->
    undefined.

project_root(Path) ->
    project_root_1(filename:dirname(Path)).

project_root_1(Dir) ->
    Config = filename:join(Dir, "rebar.config"),
    Apps = filename:join(Dir, "apps"),
    case filelib:is_regular(Config) andalso filelib:is_dir(Apps) of
        true ->
            Dir;
        false ->
            Parent = filename:dirname(Dir),
            case Parent =:= Dir of
                true ->
                    undefined;
                false ->
                    project_root_1(Parent)
            end
    end.

read_app_factory(undefined, _App) ->
    error;
read_app_factory(Root, App) ->
    File = filename:join([Root, "apps", App, "rebar.config"]),
    case file:consult(File) of
        {ok, Terms} ->
            factory_from_terms(Terms);
        {error, _} ->
            error
    end.

factory_from_terms(Terms) ->
    case proplists:get_value(ct_opts, Terms) of
        Opts when is_list(Opts) ->
            factory_from_hooks(proplists:get_value(ct_hooks, Opts, []));
        _ ->
            error
    end.

factory_from_hooks(Hooks) when is_list(Hooks) ->
    Factories = [Factory || Hook <- Hooks, {store_factory, Factory} <- hook_opts(Hook)],
    case Factories of
        [Factory | _] ->
            {ok, Factory};
        [] ->
            error
    end;
factory_from_hooks(_) ->
    error.

hook_opts({sql_stream_store_ct_hook, Opts}) when is_list(Opts) ->
    Opts;
hook_opts({sql_stream_store_ct_hook, Opts, _Priority}) when is_list(Opts) ->
    Opts;
hook_opts(_) ->
    [].

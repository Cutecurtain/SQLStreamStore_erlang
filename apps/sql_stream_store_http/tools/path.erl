%%%-------------------------------------------------------------------
%% @doc Local `path` dependency resource.
%%
%% This rebar3 build registers git, hg, and hex, not `path`. The test
%% profile still declares path deps, which is the plan. `rebar.config.script`
%% loads this module before deps are fetched. `code:which(path)` is how
%% rebar3 finds an unregistered resource type. Do not fetch this from hex.
%% @end
%%%-------------------------------------------------------------------

-module(path).

-export([lock/2, download/3, needs_update/2, make_vsn/1]).

lock(_Dir, {path, Rel}) ->
    {path, Rel};
lock(_Dir, Source) ->
    Source.

download(TmpDir, {path, Rel}, _State) ->
    Source = filename:absname(Rel),
    case filelib:is_dir(Source) of
        true ->
            copy_tree(Source, TmpDir),
            {ok, true};
        false ->
            {error, {path_missing, Source}}
    end;
download(_TmpDir, Source, _State) ->
    {error, {bad_path_source, Source}}.

needs_update(_Dir, _Source) ->
    false.

make_vsn(_Dir) ->
    {plain, "1.0.0"}.

copy_tree(Source, Dest) ->
    ok = filelib:ensure_dir(filename:join(Dest, "x")),
    {ok, Names} = file:list_dir(Source),
    lists:foreach(fun(Name) ->
        copy_entry(Source, Dest, Name)
    end, Names).

copy_entry(_Source, _Dest, Name)
    when Name =:= "_build"; Name =:= ".git"; Name =:= "_checkouts"; Name =:= "test" ->
    ok;
copy_entry(Source, Dest, Name) ->
    From = filename:join(Source, Name),
    To = filename:join(Dest, Name),
    case filelib:is_dir(From) of
        true ->
            copy_tree(From, To);
        false ->
            ok = filelib:ensure_dir(To),
            {ok, _} = file:copy(From, To)
    end.

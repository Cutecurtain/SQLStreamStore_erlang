%%%-------------------------------------------------------------------
%% @doc Helpers for acceptance suites that read `store_factory` from
%% Common Test config.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_ct).

-export([store_factory/1, start_fixture/1]).

store_factory(Config) ->
    case proplists:get_value(store_factory, Config) of
        undefined ->
            error({missing_store_factory, Config});
        Factory ->
            Factory
    end.

start_fixture(Config) ->
    call(store_factory(Config)).

call({Module, Function, Args}) when is_atom(Module), is_atom(Function), is_list(Args) ->
    apply(Module, Function, Args);
call(Fun) when is_function(Fun, 0) ->
    Fun().

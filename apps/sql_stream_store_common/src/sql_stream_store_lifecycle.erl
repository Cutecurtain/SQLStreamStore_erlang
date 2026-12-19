%%%-------------------------------------------------------------------
%% @doc Disposed-pid table for store processes that exit on dispose.
%%
%% The table is created by the application supervisor, which owns it.
%% A later call sees the pid and returns `{error, disposed}` without
%% the process. A pid that was never disposed still exits `noproc`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_lifecycle).

-export([
    ensure_table/1,
    mark/2,
    is_disposed/2,
    call/3,
    call/4,
    dispose/2,
    start_linked/3
]).

-spec ensure_table(atom()) -> ok.
ensure_table(Name) when is_atom(Name) ->
    case ets:whereis(Name) of
        undefined ->
            ets:new(Name, [named_table, public, set]),
            ok;
        _Tid ->
            ok
    end.

-spec mark(atom(), pid()) -> ok.
mark(Name, Pid) when is_pid(Pid) ->
    true = ets:insert(Name, {Pid, true}),
    ok.

-spec is_disposed(atom(), pid()) -> boolean().
is_disposed(Name, Pid) when is_pid(Pid) ->
    try ets:lookup(Name, Pid) of
        [] ->
            false;
        [_ | _] ->
            true
    catch
        error:badarg ->
            false
    end.

-spec call(atom(), pid(), term()) -> term().
call(Name, Pid, Request) ->
    call(Name, Pid, Request, infinity).

-spec call(atom(), pid(), term(), timeout()) -> term().
call(Name, Pid, Request, Timeout) ->
    case is_disposed(Name, Pid) of
        true ->
            {error, disposed};
        false ->
            try gen_server:call(Pid, Request, Timeout)
            catch
                exit:Reason ->
                    case is_disposed(Name, Pid) of
                        true ->
                            {error, disposed};
                        false ->
                            exit(Reason)
                    end
            end
    end.

%% Caller stays linked. The supervisor is the owner. A normal stop does
%% not kill the caller.
-spec start_linked(atom(), atom(), list()) -> {ok, pid()} | {error, term()}.
start_linked(App, Sup, Args) when is_atom(App), is_atom(Sup), is_list(Args) ->
    case application:ensure_all_started(App) of
        {ok, _} ->
            case supervisor:start_child(Sup, Args) of
                {ok, Pid} = Ok ->
                    link(Pid),
                    Ok;
                Error ->
                    Error
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% Second dispose of a dead pid is `ok`. A live pid runs `dispose` and
%% is expected to stop itself with reason `normal`.
-spec dispose(atom(), pid()) -> ok.
dispose(Name, Pid) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            try gen_server:call(Pid, dispose, infinity) of
                ok ->
                    ok
            catch
                exit:_ ->
                    case is_disposed(Name, Pid) orelse not is_process_alive(Pid) of
                        true ->
                            ok;
                        false ->
                            ok
                    end
            end;
        false ->
            ok
    end.

%%%-------------------------------------------------------------------
%% @doc Stream store behaviour and dispatch API.
%%
%% A store handle is `{store, Module, State}`. `State` must be shared
%% mutable state (usually a pid): `dispose/1` is observed by later calls
%% on the same handle, matching `IStreamStore.Dispose`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store).

-include("sql_stream_store.hrl").

-export([
    store/2,
    append_to_stream/4,
    delete_stream/3,
    delete_message/3,
    set_stream_metadata/6,
    read_stream_forwards/5,
    read_stream_backwards/5,
    read_all_forwards/4,
    read_all_backwards/4,
    read_head_position/1,
    read_stream_head_position/2,
    read_stream_head_version/2,
    get_stream_metadata/2,
    list_streams/3,
    list_streams/4,
    subscribe_to_stream/7,
    subscribe_to_all/6,
    dispose/1,
    dispose_subscription/1,
    await_started/1,
    await_started/2,
    subscription_last_version/1,
    subscription_last_position/1,
    set_max_count_per_read/2,
    get_json_data/1,
    read_next/1,
    list_next/1
]).

-export_type([
    store/0,
    stream_id/0,
    message_id/0,
    pattern/0,
    dropped_reason/0
]).

-type store() :: {store, module(), term()}.
-type stream_id() :: binary().
-type message_id() :: binary().
-type pattern() :: {starts_with, binary()} | {ends_with, binary()}.
-type dropped_reason() :: disposed | subscriber_error | stream_store_error.
-type subscription() :: #stream_subscription{} | #all_stream_subscription{}.
%% Callbacks match C# minus the cancellation token: subscription, then message.
-type message_received() :: fun((subscription(), #stream_message{}) -> any()).
-type all_message_received() :: fun((subscription(), #stream_message{}) -> any()).
-type subscription_dropped() ::
    fun((subscription(), dropped_reason(), term()) -> any()) | undefined.
-type has_caught_up() :: fun((boolean()) -> any()) | undefined.

-callback append_to_stream(
    term(),
    stream_id(),
    integer(),
    [#new_stream_message{}]
) -> {ok, #append_result{}} | {error, wrong_expected_version | disposed | term()}.

-callback delete_stream(term(), stream_id(), integer()) ->
    ok | {error, wrong_expected_version | disposed | term()}.

-callback delete_message(term(), stream_id(), message_id()) ->
    ok | {error, disposed | term()}.

-callback set_stream_metadata(
    term(),
    stream_id(),
    integer(),
    integer() | undefined,
    integer() | undefined,
    binary() | undefined
) -> {ok, #set_stream_metadata_result{}} | {error, wrong_expected_version | disposed | term()}.

-callback read_stream_forwards(term(), stream_id(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_stream_page{}} | {error, disposed | term()}.

-callback read_stream_backwards(term(), stream_id(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_stream_page{}} | {error, disposed | term()}.

-callback read_all_forwards(term(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_all_page{}} | {error, disposed | term()}.

-callback read_all_backwards(term(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_all_page{}} | {error, disposed | term()}.

-callback read_head_position(term()) ->
    {ok, integer()} | {error, disposed | term()}.

-callback read_stream_head_position(term(), stream_id()) ->
    {ok, integer()} | {error, disposed | term()}.

-callback read_stream_head_version(term(), stream_id()) ->
    {ok, integer()} | {error, disposed | term()}.

-callback get_stream_metadata(term(), stream_id()) ->
    {ok, #stream_metadata{}} | {error, disposed | term()}.

-callback list_streams(term(), non_neg_integer(), binary() | undefined) ->
    {ok, #list_streams_page{}} | {error, disposed | term()}.

-callback list_streams(term(), pattern(), non_neg_integer(), binary() | undefined) ->
    {ok, #list_streams_page{}} | {error, disposed | term()}.

-callback subscribe_to_stream(
    term(),
    stream_id(),
    integer() | undefined,
    message_received(),
    subscription_dropped(),
    has_caught_up(),
    boolean()
) -> {ok, #stream_subscription{}} | {error, disposed | term()}.

-callback subscribe_to_all(
    term(),
    integer() | undefined,
    all_message_received(),
    subscription_dropped(),
    has_caught_up(),
    boolean()
) -> {ok, #all_stream_subscription{}} | {error, disposed | term()}.

-callback dispose(term()) -> ok.

-spec store(module(), term()) -> store().
store(Module, State) when is_atom(Module) ->
    {store, Module, State}.

-spec append_to_stream(store(), stream_id(), integer(), [#new_stream_message{}]) ->
    {ok, #append_result{}} | {error, term()}.
append_to_stream(Store, StreamId, ExpectedVersion, Messages) ->
    dispatch(append_to_stream, Store, [StreamId, ExpectedVersion, Messages]).

-spec delete_stream(store(), stream_id(), integer()) -> ok | {error, term()}.
delete_stream(Store, StreamId, ExpectedVersion) ->
    dispatch(delete_stream, Store, [StreamId, ExpectedVersion]).

-spec delete_message(store(), stream_id(), message_id()) -> ok | {error, term()}.
delete_message(Store, StreamId, MessageId) ->
    dispatch(delete_message, Store, [StreamId, MessageId]).

-spec set_stream_metadata(
    store(),
    stream_id(),
    integer(),
    integer() | undefined,
    integer() | undefined,
    binary() | undefined
) -> {ok, #set_stream_metadata_result{}} | {error, term()}.
set_stream_metadata(Store, StreamId, ExpectedVersion, MaxAge, MaxCount, MetadataJson) ->
    dispatch(set_stream_metadata, Store, [
        StreamId,
        ExpectedVersion,
        MaxAge,
        MaxCount,
        MetadataJson
    ]).

-spec read_stream_forwards(store(), stream_id(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_stream_page{}} | {error, term()}.
read_stream_forwards(Store, StreamId, FromVersion, MaxCount, Prefetch) ->
    dispatch(read_stream_forwards, Store, [StreamId, FromVersion, MaxCount, Prefetch]).

-spec read_stream_backwards(store(), stream_id(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_stream_page{}} | {error, term()}.
read_stream_backwards(Store, StreamId, FromVersion, MaxCount, Prefetch) ->
    dispatch(read_stream_backwards, Store, [StreamId, FromVersion, MaxCount, Prefetch]).

-spec read_all_forwards(store(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_all_page{}} | {error, term()}.
read_all_forwards(Store, FromPosition, MaxCount, Prefetch) ->
    dispatch(read_all_forwards, Store, [FromPosition, MaxCount, Prefetch]).

-spec read_all_backwards(store(), integer(), non_neg_integer(), boolean()) ->
    {ok, #read_all_page{}} | {error, term()}.
read_all_backwards(Store, FromPosition, MaxCount, Prefetch) ->
    dispatch(read_all_backwards, Store, [FromPosition, MaxCount, Prefetch]).

-spec read_head_position(store()) -> {ok, integer()} | {error, term()}.
read_head_position(Store) ->
    dispatch(read_head_position, Store, []).

-spec read_stream_head_position(store(), stream_id()) -> {ok, integer()} | {error, term()}.
read_stream_head_position(Store, StreamId) ->
    dispatch(read_stream_head_position, Store, [StreamId]).

-spec read_stream_head_version(store(), stream_id()) -> {ok, integer()} | {error, term()}.
read_stream_head_version(Store, StreamId) ->
    dispatch(read_stream_head_version, Store, [StreamId]).

-spec get_stream_metadata(store(), stream_id()) -> {ok, #stream_metadata{}} | {error, term()}.
get_stream_metadata(Store, StreamId) ->
    dispatch(get_stream_metadata, Store, [StreamId]).

-spec list_streams(store(), non_neg_integer(), binary() | undefined) ->
    {ok, #list_streams_page{}} | {error, term()}.
list_streams(Store, MaxCount, ContinuationToken) ->
    dispatch(list_streams, Store, [MaxCount, ContinuationToken]).

-spec list_streams(store(), pattern(), non_neg_integer(), binary() | undefined) ->
    {ok, #list_streams_page{}} | {error, term()}.
list_streams(Store, Pattern, MaxCount, ContinuationToken) ->
    dispatch(list_streams, Store, [Pattern, MaxCount, ContinuationToken]).

-spec subscribe_to_stream(
    store(),
    stream_id(),
    integer() | undefined,
    message_received(),
    subscription_dropped(),
    has_caught_up(),
    boolean()
) -> {ok, #stream_subscription{}} | {error, term()}.
subscribe_to_stream(
    Store,
    StreamId,
    ContinueAfterVersion,
    MessageReceived,
    SubscriptionDropped,
    HasCaughtUp,
    Prefetch
) ->
    dispatch(subscribe_to_stream, Store, [
        StreamId,
        ContinueAfterVersion,
        MessageReceived,
        SubscriptionDropped,
        HasCaughtUp,
        Prefetch
    ]).

-spec subscribe_to_all(
    store(),
    integer() | undefined,
    all_message_received(),
    subscription_dropped(),
    has_caught_up(),
    boolean()
) -> {ok, #all_stream_subscription{}} | {error, term()}.
subscribe_to_all(
    Store,
    ContinueAfterPosition,
    MessageReceived,
    SubscriptionDropped,
    HasCaughtUp,
    Prefetch
) ->
    dispatch(subscribe_to_all, Store, [
        ContinueAfterPosition,
        MessageReceived,
        SubscriptionDropped,
        HasCaughtUp,
        Prefetch
    ]).

-spec dispose(store()) -> ok.
dispose(Store) ->
    dispatch(dispose, Store, []).

-spec dispose_subscription(subscription()) -> ok.
dispose_subscription(Subscription) ->
    sql_stream_store_subscription:dispose(Subscription).

-spec await_started(subscription()) -> ok | {error, term()}.
await_started(Subscription) ->
    await_started(Subscription, 10000).

-spec await_started(subscription(), non_neg_integer()) -> ok | {error, term()}.
await_started(Subscription, Timeout) ->
    sql_stream_store_subscription:await_started(Subscription, Timeout).

-spec subscription_last_version(#stream_subscription{}) -> integer() | undefined.
subscription_last_version(Subscription) ->
    sql_stream_store_subscription:last_version(Subscription).

-spec subscription_last_position(#all_stream_subscription{}) -> integer() | undefined.
subscription_last_position(Subscription) ->
    sql_stream_store_subscription:last_position(Subscription).

-spec set_max_count_per_read(subscription(), integer()) -> ok.
set_max_count_per_read(Subscription, MaxCount) ->
    sql_stream_store_subscription:set_max_count_per_read(Subscription, MaxCount).

-spec get_json_data(#stream_message{}) -> {ok, binary() | undefined}.
get_json_data(#stream_message{json_data = Data}) when is_binary(Data) ->
    {ok, Data};
get_json_data(#stream_message{get_json_data = {Module, Function, Args}})
    when is_atom(Module), is_atom(Function), is_list(Args) ->
    apply(Module, Function, Args);
get_json_data(#stream_message{}) ->
    {ok, undefined}.

-spec read_next(#read_stream_page{} | #read_all_page{}) ->
    {ok, #read_stream_page{} | #read_all_page{}} | {error, term()}.
read_next(#read_stream_page{read_next = {Module, Function, Args}})
    when is_atom(Module), is_atom(Function), is_list(Args) ->
    apply(Module, Function, Args);
read_next(#read_all_page{read_next = {Module, Function, Args}})
    when is_atom(Module), is_atom(Function), is_list(Args) ->
    apply(Module, Function, Args).

-spec list_next(#list_streams_page{}) -> {ok, #list_streams_page{}} | {error, term()}.
list_next(#list_streams_page{next = {Module, Function, Args}})
    when is_atom(Module), is_atom(Function), is_list(Args) ->
    apply(Module, Function, Args).

dispatch(Function, {store, Module, State}, Args) when is_atom(Module) ->
    apply(Module, Function, [State | Args]).

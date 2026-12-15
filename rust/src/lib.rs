use std::{
    collections::{BTreeMap, HashMap},
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
    ptr::NonNull,
    sync::Arc,
};

use async_once_cell::OnceCell;
use convex::{
    AuthTokenFetcher, AuthenticationToken, ConvexClient, ConvexClientBuilder, FunctionResult,
    OptimisticLocalStore, OptimisticQuery, QueryState, SqliteQueryCacheStorage, Value,
    WebSocketState,
    DEFAULT_QUERY_CACHE_MAX_BYTES,
};
use futures::{
    channel::oneshot::{self, Sender},
    pin_mut, select_biased, FutureExt, StreamExt,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tracing::{debug, info};

mod logging;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// An error that occurs internally here in the mobile Convex client.
    #[error("InternalError: {msg}")]
    InternalError { msg: String },
    /// An application specific error that is thrown in a remote Convex backend
    /// function.
    #[error("ConvexError: {data}")]
    ConvexError { data: String },
    /// An unexpected server error that is thrown in a remote Convex backend
    /// function.
    #[error("ServerError: {msg}")]
    ServerError { msg: String },
    /// A subscription lost its last result and is loading again. Passed to the
    /// app by the Swift and Kotlin clients, from [QuerySubscriber::on_loading].
    #[error("QueryLoading")]
    QueryLoading,
}

impl From<anyhow::Error> for ClientError {
    fn from(value: anyhow::Error) -> Self {
        Self::InternalError {
            msg: value.to_string(),
        }
    }
}

pub trait QuerySubscriber: Send + Sync {
    /// `cached_server_ts`: set when the value was restored from the query
    /// cache rather than sent by the server in this run, to the server
    /// timestamp (nanoseconds since the Unix epoch) at which it was last sent.
    fn on_update(&self, value: String, cached_server_ts: Option<u64>) -> ();

    fn on_error(&self, message: String, value: Option<String>) -> ();

    /// The query lost its last result and is loading again.
    ///
    /// `user_changed`: whether the signed-in user signed out or someone else
    /// signed in, so the result is the previous user's and the app must stop
    /// showing it. If `false`, the app can show it until the next result, e.g.
    /// when an optimistic update set the query to loading, or the server
    /// rejected an expired token and the cached result is hidden until the
    /// client has a new one.
    ///
    /// Not called before the first result. Called a second time, with
    /// `user_changed`, if the user changes while the query is loading again.
    fn on_loading(&self, user_changed: bool) -> ();
}

/// Passes `state`, the last one a [convex::QueryStateStream] yielded, to
/// `subscriber`. `cached_server_ts` and `user_changed` are what the stream's
/// methods of those names return, and `had_result` records whether it has
/// yielded a result.
fn notify_subscriber(
    subscriber: &dyn QuerySubscriber,
    state: QueryState,
    cached_server_ts: Option<u64>,
    user_changed: bool,
    had_result: &mut bool,
) {
    let result = match state {
        QueryState::Loading => {
            if *had_result {
                subscriber.on_loading(user_changed);
            }
            return;
        },
        QueryState::Result(result) => result,
    };
    *had_result = true;
    match result {
        FunctionResult::Value(value) => subscriber.on_update(
            serde_json::to_string(&serde_json::Value::from(value)).unwrap(),
            cached_server_ts,
        ),
        FunctionResult::ErrorMessage(message) => subscriber.on_error(message, None),
        FunctionResult::ConvexError(error) => subscriber.on_error(
            error.message,
            Some(serde_json::ser::to_string(&serde_json::Value::from(error.data)).unwrap()),
        ),
    }
}

pub trait WebSocketStateSubscriber: Send + Sync {
    fn on_state_change(&self, state: WebSocketState) -> ();
}

#[async_trait::async_trait]
pub trait AuthTokenProvider: Send + Sync {
    async fn fetch_token(&self, force_refresh: bool) -> Result<Option<String>, ClientError>;
}

/// An optimistic update implemented by the foreign client.
///
/// See [convex::OptimisticUpdate]. `apply` may be called multiple times, runs
/// on the client's worker thread, and must be fast and synchronous: it must not
/// block or call back into the client. If it returns an error, its writes are
/// undone and the mutation isn't sent (or, when replayed on new server data,
/// the update is dropped).
pub trait MobileOptimisticUpdate: Send + Sync {
    fn apply(&self, store: Arc<MobileOptimisticLocalStore>) -> Result<(), ClientError>;
}

/// A query result as seen by an optimistic update. Args and value are JSON
/// encoded Convex values; the value is [None] if the query is loading.
pub struct MobileOptimisticQuery {
    pub args: HashMap<String, String>,
    pub value: Option<String>,
}

/// Exposes an [OptimisticLocalStore] to a [MobileOptimisticUpdate].
///
/// The store is only usable while [MobileOptimisticUpdate::apply] runs.
pub struct MobileOptimisticLocalStore {
    /// `None` once the update has returned.
    store: Mutex<Option<LentStore>>,
}

/// A pointer to the [OptimisticLocalStore] that convex lends to one run of an
/// update. UniFFI objects can't have lifetimes, so the borrow is tracked by
/// [apply_optimistic_update] instead, which clears the pointer before it
/// returns.
struct LentStore(NonNull<OptimisticLocalStore<'static>>);

// SAFETY: the pointer is only dereferenced while holding
// `MobileOptimisticLocalStore::store`'s lock, so by one thread at a time.
unsafe impl Send for LentStore {}

impl MobileOptimisticLocalStore {
    /// Read the result of a query as JSON, or [None] if it's not loaded.
    pub fn get_query(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> Result<Option<String>, ClientError> {
        self.with_store(|store| {
            store
                .get_query(&name.parse()?, &parse_json_args(args)?)
                .cloned()
                .map(value_to_json)
                .transpose()
        })
    }

    /// Read the args and results of all queries with the given name.
    pub fn get_all_queries(&self, name: String) -> Result<Vec<MobileOptimisticQuery>, ClientError> {
        self.with_store(|store| {
            store
                .get_all_queries(&name.parse()?)
                .map(|OptimisticQuery { args, value }| {
                    Ok(MobileOptimisticQuery {
                        args: args
                            .iter()
                            .map(|(k, v)| Ok((k.clone(), value_to_json(v.clone())?)))
                            .collect::<anyhow::Result<_>>()?,
                        value: value.cloned().map(value_to_json).transpose()?,
                    })
                })
                .collect()
        })
    }

    /// Set the result of a query to a JSON value, or to loading with [None].
    pub fn set_query(
        &self,
        name: String,
        args: HashMap<String, String>,
        value: Option<String>,
    ) -> Result<(), ClientError> {
        self.with_store(|store| {
            let value = value.map(|v| json_to_value(&v)).transpose()?;
            store.set_query(&name.parse()?, &parse_json_args(args)?, value);
            Ok(())
        })
    }

    fn with_store<T>(
        &self,
        f: impl FnOnce(&mut OptimisticLocalStore<'static>) -> anyhow::Result<T>,
    ) -> Result<T, ClientError> {
        let mut lent = self.store.lock();
        let lent = lent.as_mut().ok_or_else(|| ClientError::InternalError {
            msg: "OptimisticLocalStore used after its optimistic update returned".into(),
        })?;
        // SAFETY: the pointer is cleared, under this lock, before the borrow
        // it came from ends.
        Ok(f(unsafe { lent.0.as_mut() })?)
    }
}

/// Runs `optimistic_update` against `store`, lending the store to the foreign
/// client for the duration of the call.
///
/// A panic, which is how UniFFI reports an unexpected foreign exception, is
/// returned as an error. Convex doesn't catch panics, so one would otherwise
/// stop the client's worker task.
fn apply_optimistic_update(
    optimistic_update: &dyn MobileOptimisticUpdate,
    store: &mut OptimisticLocalStore<'_>,
) -> anyhow::Result<()> {
    let lent = Arc::new(MobileOptimisticLocalStore {
        store: Mutex::new(Some(LentStore(NonNull::from(store).cast()))),
    });
    let result = catch_unwind(AssertUnwindSafe(|| optimistic_update.apply(lent.clone())));
    // Waits for any call still using the store on another thread.
    lent.store.lock().take();
    match result {
        Ok(result) => Ok(result?),
        Err(_) => Err(anyhow::anyhow!("The optimistic update threw an exception")),
    }
}

pub struct SubscriptionHandle {
    cancel_sender: Mutex<Option<Sender<()>>>,
}

impl SubscriptionHandle {
    pub fn new(cancel_sender: Sender<()>) -> Self {
        SubscriptionHandle {
            cancel_sender: Mutex::new(Some(cancel_sender)),
        }
    }

    pub fn cancel(&self) {
        if let Some(sender) = self.cancel_sender.lock().take() {
            // Ignore send failure — receiver already dropped means subscription is already cancelled.
            let _ = sender.send(());
        }
    }
}

/// Initializes logging.
///
/// Call this early in the life of your application to enable logging from
/// [MobileConvexClient] and its dependencies.
pub fn init_convex_logging() {
    use std::sync::Once;
    static INIT: Once = Once::new();

    INIT.call_once(|| {
        logging::init_logging();
        info!("convexmobile logging initialized");
    });
}

/// A wrapper around a [ConvexClient] and a [tokio::runtime::Runtime] used to
/// asynchronously call Convex functions.
///
/// That enables easy async communication for mobile clients. They can call the
/// various methods on [MobileConvexClient] and await results without blocking
/// their main threads.
struct MobileConvexClient {
    deployment_url: String,
    client_id: String,
    web_socket_state_subscriber: Option<Arc<dyn WebSocketStateSubscriber>>,
    query_cache: Option<QueryCacheConfig>,
    client: OnceCell<ConvexClient>,
    rt: ClientRuntime,
}

/// The [tokio::runtime::Runtime] of a [MobileConvexClient], which can be
/// dropped on one of its own threads.
///
/// Swift frees a client on whichever thread releases its last reference. That
/// can be a thread of this runtime: the Rust client calls and drops auth
/// callbacks there, and the Swift auth callback holds the Swift client.
/// Dropping a runtime there normally panics, since it would block until the
/// runtime's threads stop.
struct ClientRuntime(Option<tokio::runtime::Runtime>);

impl std::ops::Deref for ClientRuntime {
    type Target = tokio::runtime::Runtime;

    fn deref(&self) -> &tokio::runtime::Runtime {
        self.0
            .as_ref()
            .expect("the runtime is taken only when it's dropped")
    }
}

impl Drop for ClientRuntime {
    fn drop(&mut self) {
        let Some(runtime) = self.0.take() else {
            return;
        };
        // On a runtime thread, `shutdown_background` stops the runtime without
        // waiting for its tasks. Elsewhere the runtime is dropped as before,
        // which waits for tasks on its blocking threads, such as a query cache
        // save, to finish.
        if tokio::runtime::Handle::try_current().is_ok() {
            runtime.shutdown_background();
        }
    }
}

/// Where a [MobileConvexClient] caches query results across runs.
#[derive(Clone)]
pub struct QueryCacheConfig {
    /// The directory for the cache's SQLite database file.
    pub directory: String,
    /// The most bytes of query results to keep, keeping the newest. Defaults
    /// to [`convex::DEFAULT_QUERY_CACHE_MAX_BYTES`].
    pub max_bytes: Option<u64>,
}

impl MobileConvexClient {
    /// Creates a new [MobileConvexClient].
    ///
    /// The internal [ConvexClient] doesn't get created/connected until the
    /// first public method call that hits the Convex backend.
    ///
    /// The `client_id` should be a string representing the name and version of
    /// the foreign client.
    ///
    /// If `query_cache` is set, the latest query results are saved in its
    /// directory and shown by subscriptions in later runs until fresh results
    /// arrive, including while offline. The cache holds the results of the
    /// user signed in last, and signing out or in as someone else deletes
    /// them. While the cache's file can't be opened, the client works without
    /// cached results.
    pub fn new(
        deployment_url: String,
        client_id: String,
        web_socket_state_subscriber: Option<Arc<dyn WebSocketStateSubscriber>>,
        query_cache: Option<QueryCacheConfig>,
    ) -> MobileConvexClient {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        MobileConvexClient {
            deployment_url,
            client_id,
            web_socket_state_subscriber,
            query_cache,
            client: OnceCell::new(),
            rt: ClientRuntime(Some(rt)),
        }
    }

    /// Returns a connected [ConvexClient].
    ///
    /// The first call is guaranteed to create the client object and subsequent
    /// calls will return clones of that connected client.
    ///
    /// Returns an error if ...
    /// TODO figure out reasons.
    async fn connected_client(&self) -> anyhow::Result<ConvexClient> {
        let url = self.deployment_url.clone();

        self.client
            .get_or_try_init(async {
                let client_id = self.client_id.to_owned();
                let on_state_change = self
                    .web_socket_state_subscriber
                    .clone()
                    .map(|subscriber| forward_web_socket_states(self.rt.handle(), subscriber));

                let query_cache = self.query_cache.clone();
                self.rt
                    .spawn(async move {
                        let mut builder =
                            ConvexClientBuilder::new(url.as_str()).with_client_id(&client_id);
                        if let Some(tx) = on_state_change {
                            builder = builder.with_on_state_change(tx);
                        }
                        if let Some(config) = query_cache {
                            // The ConvexClient opens the file, and works
                            // without a cache while it can't.
                            let storage = SqliteQueryCacheStorage::new(
                                Path::new(&config.directory).join("query-cache.sqlite"),
                            )?;
                            let max_bytes = config
                                .max_bytes
                                .map_or(DEFAULT_QUERY_CACHE_MAX_BYTES, |max_bytes| {
                                    usize::try_from(max_bytes).unwrap_or(usize::MAX)
                                });
                            builder = builder.with_query_cache(Arc::new(storage), max_bytes);
                        }
                        builder.build().await
                    })
                    .await?
            })
            .await
            .map(|client_ref| client_ref.clone())
    }

    /// Execute a one-shot query against the Convex backend.
    pub async fn query(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> Result<String, ClientError> {
        let mut client = self.connected_client().await?;
        let result = client.query(name.as_str(), parse_json_args(args)?).await?;
        handle_direct_function_result(result)
    }

    /// Subscribe to updates to a query against the Convex backend.
    ///
    /// The [QuerySubscriber] will be called back with initial query results and
    /// it will continue to get called as the underlying data changes.
    ///
    /// The returned [SubscriptionHandle] can be used to cancel the
    /// subscription.
    pub async fn subscribe(
        &self,
        name: String,
        args: HashMap<String, String>,
        subscriber: Arc<dyn QuerySubscriber>,
    ) -> Result<Arc<SubscriptionHandle>, ClientError> {
        Ok(self.internal_subscribe(name, args, subscriber).await?)
    }

    async fn internal_subscribe(
        &self,
        name: String,
        args: HashMap<String, String>,
        subscriber: Arc<dyn QuerySubscriber>,
    ) -> anyhow::Result<Arc<SubscriptionHandle>> {
        let mut client = self.connected_client().await?;
        debug!("New subscription to {}", name);
        let mut states = client
            .subscribe(name.as_str(), parse_json_args(args)?)
            .await?
            .states();
        let (cancel_sender, cancel_receiver) = oneshot::channel::<()>();
        self.rt.spawn(async move {
            let cancel_fut = cancel_receiver.fuse();
            pin_mut!(cancel_fut);
            let mut had_result = false;
            loop {
                select_biased! {
                    state = states.next().fuse() => {
                        let Some(state) = state else {
                            debug!("Client dropped prematurely");
                            break
                        };
                        notify_subscriber(
                            subscriber.as_ref(),
                            state,
                            states.cached_server_ts(),
                            states.user_changed(),
                            &mut had_result,
                        );
                    },
                    _ = cancel_fut => {
                        break
                    },
                }
            }
            debug!("Subscription canceled");
        });
        Ok(Arc::new(SubscriptionHandle::new(cancel_sender)))
    }

    /// Run a mutation against the Convex backend.
    pub async fn mutation(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> Result<String, ClientError> {
        debug!("Running mutation: {}", name);
        let result = self.internal_mutation(name, args).await?;

        handle_direct_function_result(result)
    }

    async fn internal_mutation(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> anyhow::Result<FunctionResult> {
        let mut client = self.connected_client().await?;

        let args = parse_json_args(args)?;
        let result = self
            .rt
            .spawn(async move { client.mutation(&name, args).await })
            .await?;
        result
    }

    /// Run a mutation against the Convex backend, applying
    /// `optimistic_update` to local query results while it's in flight.
    pub async fn mutation_with_optimistic_update(
        &self,
        name: String,
        args: HashMap<String, String>,
        optimistic_update: Arc<dyn MobileOptimisticUpdate>,
    ) -> Result<String, ClientError> {
        debug!("Running mutation with optimistic update: {}", name);
        let mut client = self.connected_client().await?;
        let args = parse_json_args(args)?;
        let result = self
            .rt
            .spawn(async move {
                client
                    .mutation_with_optimistic_update(&name, args, move |store| {
                        apply_optimistic_update(optimistic_update.as_ref(), store)
                    })
                    .await
            })
            .await
            .map_err(anyhow::Error::from)??;
        handle_direct_function_result(result)
    }

    /// Run an action on the Convex backend.
    pub async fn action(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> Result<String, ClientError> {
        debug!("Running action: {}", name);
        let result = self.internal_action(name, args).await?;
        handle_direct_function_result(result)
    }

    async fn internal_action(
        &self,
        name: String,
        args: HashMap<String, String>,
    ) -> anyhow::Result<FunctionResult> {
        let mut client = self.connected_client().await?;
        let args = parse_json_args(args)?;
        self.rt
            .spawn(async move { client.action(&name, args).await })
            .await?
    }

    /// Provide an OpenID Connect ID token to be associated with this client.
    ///
    /// Doing so will share that information with the Convex backend and a valid
    /// token will give the backend knowledge of a logged in user.
    ///
    /// Passing [None] for the token will disassociate a previous token,
    /// effectively returning to a logged out state.
    pub async fn set_auth(&self, token: Option<String>) -> Result<(), ClientError> {
        Ok(self.internal_set_auth(token).await?)
    }

    async fn internal_set_auth(&self, token: Option<String>) -> anyhow::Result<()> {
        let mut client = self.connected_client().await?;
        self.rt
            .spawn(async move { client.set_auth(token).await })
            .await
            .map_err(|e| e.into())
    }

    /// Set an auth token fetcher callback.
    ///
    /// The callback is invoked immediately and again on every websocket
    /// reconnect, allowing dynamic token refresh.
    ///
    /// Passing [None] clears the callback and logs out.
    pub async fn set_auth_callback(
        &self,
        provider: Option<Arc<dyn AuthTokenProvider>>,
    ) -> Result<(), ClientError> {
        Ok(self.internal_set_auth_callback(provider).await?)
    }

    async fn internal_set_auth_callback(
        &self,
        provider: Option<Arc<dyn AuthTokenProvider>>,
    ) -> anyhow::Result<()> {
        let mut client = self.connected_client().await?;
        let fetcher: Option<AuthTokenFetcher> = provider.map(|p| -> AuthTokenFetcher {
            Box::new(move |force_refresh: bool| {
                let p = p.clone();
                Box::pin(async move {
                    match p.fetch_token(force_refresh).await {
                        Ok(Some(token)) => Ok(AuthenticationToken::User(token)),
                        Ok(None) => Ok(AuthenticationToken::None),
                        Err(e) => Err(anyhow::anyhow!("{e}")),
                    }
                })
            })
        });
        self.rt
            .spawn(async move { client.set_auth_callback(fetcher).await })
            .await
            .map_err(|e| e.into())
    }
}

/// Room for the WebSocket states sent before the subscriber has been called
/// with the first of them.
///
/// The [ConvexClient] sends states with `try_send`, which drops a state when
/// the channel is full. A dropped state can leave the subscriber with a stale
/// one, such as `Connecting` while connected, until the next change. A few
/// reconnects in quick succession send two states each.
const WEB_SOCKET_STATE_CHANNEL_CAPACITY: usize = 16;

/// Returns a sender for [ConvexClientBuilder::with_on_state_change] whose
/// states are passed to `subscriber` in order, on a task spawned on `rt`.
fn forward_web_socket_states(
    rt: &tokio::runtime::Handle,
    subscriber: Arc<dyn WebSocketStateSubscriber>,
) -> mpsc::Sender<WebSocketState> {
    let (tx, mut rx) = mpsc::channel(WEB_SOCKET_STATE_CHANNEL_CAPACITY);
    rt.spawn(async move {
        while let Some(state) = rx.recv().await {
            subscriber.on_state_change(state);
        }
    });
    tx
}

fn parse_json_args(raw_args: HashMap<String, String>) -> anyhow::Result<BTreeMap<String, Value>> {
    raw_args
        .into_iter()
        .map(|(k, v)| Ok((k, json_to_value(&v)?)))
        .collect()
}

fn json_to_value(json: &str) -> anyhow::Result<Value> {
    Value::try_from(serde_json::from_str::<serde_json::Value>(json)?)
}

fn value_to_json(value: Value) -> anyhow::Result<String> {
    Ok(serde_json::to_string(&serde_json::Value::from(value))?)
}

fn handle_direct_function_result(result: FunctionResult) -> Result<String, ClientError> {
    match result {
        FunctionResult::Value(v) => serde_json::to_string(&serde_json::Value::from(v))
            .map_err(|e| ClientError::InternalError { msg: e.to_string() }),
        FunctionResult::ConvexError(e) => Err(ClientError::ConvexError {
            data: serde_json::ser::to_string(&serde_json::Value::from(e.data)).unwrap(),
        }),
        FunctionResult::ErrorMessage(msg) => Err(ClientError::ServerError { msg }),
    }
}

uniffi::include_scaffolding!("convex-mobile");

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashMap},
        path::{Path, PathBuf},
        sync::Arc,
    };

    use convex::{
        base_client::BaseConvexClient, FunctionResult, QueryState, Value, WebSocketState,
    };
    use futures::executor::block_on;
    use maplit::btreemap;
    use tokio::sync::mpsc;

    use crate::{
        apply_optimistic_update, forward_web_socket_states, parse_json_args, ClientError,
        MobileConvexClient, MobileOptimisticLocalStore, MobileOptimisticUpdate, QueryCacheConfig,
        WebSocketStateSubscriber,
    };

    struct StateRecorder(mpsc::UnboundedSender<WebSocketState>);

    impl WebSocketStateSubscriber for StateRecorder {
        fn on_state_change(&self, state: WebSocketState) {
            let _ = self.0.send(state);
        }
    }

    #[test]
    fn test_web_socket_states_sent_in_a_burst_all_reach_the_subscriber() {
        // A current-thread runtime runs the forwarding task only inside
        // `block_on`, so every state below is sent before the first is passed
        // on, as when the subscriber is slow to return.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (recorded_tx, mut recorded_rx) = mpsc::unbounded_channel();
        let tx = forward_web_socket_states(rt.handle(), Arc::new(StateRecorder(recorded_tx)));

        // The initial connect and three reconnects, sent the way the
        // ConvexClient sends them.
        for _ in 0..4 {
            let _ = tx.try_send(WebSocketState::Connecting);
            let _ = tx.try_send(WebSocketState::Connected);
        }
        drop(tx);

        let recorded = rt.block_on(async {
            let mut recorded = Vec::new();
            while let Some(state) = recorded_rx.recv().await {
                recorded.push(format!("{state:?}"));
            }
            recorded
        });
        assert_eq!(recorded, ["Connecting", "Connected"].repeat(4));
    }

    #[test]
    fn test_boolean_values_in_json_args() {
        let mut m = HashMap::new();
        m.insert(String::from("a"), String::from("false"));

        assert_eq!(
            parse_json_args(m).unwrap().get(&String::from("a")),
            Some(&Value::Boolean(false))
        )
    }

    #[test]
    fn test_number_values_in_json_args() {
        let mut m = HashMap::new();
        m.insert(String::from("a"), String::from("42"));
        m.insert(String::from("b"), String::from("42.42"));

        let result = parse_json_args(m).unwrap();
        assert_eq!(result.get(&String::from("a")), Some(&Value::Float64(42.0)));
        assert_eq!(result.get(&String::from("b")), Some(&Value::Float64(42.42)))
    }

    #[test]
    fn test_list_values_in_json_args() {
        let mut m = HashMap::new();
        m.insert(String::from("a"), String::from("[1,2,3]"));
        m.insert(String::from("b"), String::from("[\"a\",\"b\",\"c\"]"));

        let result = parse_json_args(m).unwrap();
        assert_eq!(
            result.get(&String::from("a")),
            Some(&Value::Array(vec![
                Value::Float64(1.0),
                Value::Float64(2.0),
                Value::Float64(3.0)
            ]))
        );
        assert_eq!(
            result.get(&String::from("b")),
            Some(&Value::Array(vec![
                Value::String(String::from("a")),
                Value::String(String::from("b")),
                Value::String(String::from("c"))
            ]))
        );
    }

    #[test]
    fn test_object_values_in_json_args() {
        let mut m = HashMap::new();
        m.insert(String::from("a"), String::from("{\"a\":1,\"b\":\"foo\"}"));

        let result = parse_json_args(m).unwrap();
        assert_eq!(
            result.get(&String::from("a")),
            Some(&Value::Object(btreemap! {
                String::from("a") => Value::Float64(1.0),
                String::from("b") => Value::String(String::from("foo")),
            }))
        );
    }

    #[test]
    fn test_invalid_json_args_return_an_error() {
        let args = HashMap::from([(String::from("a"), String::from("not json"))]);
        assert!(parse_json_args(args).is_err());
    }

    struct AppendMessage {
        leaked_store: parking_lot::Mutex<Option<Arc<MobileOptimisticLocalStore>>>,
    }

    impl MobileOptimisticUpdate for AppendMessage {
        fn apply(&self, store: Arc<MobileOptimisticLocalStore>) -> Result<(), ClientError> {
            let args = HashMap::from([(String::from("channel"), String::from("\"a\""))]);
            let current = store
                .get_query("messages:list".into(), args.clone())
                .unwrap()
                .unwrap_or_else(|| String::from("[]"));
            let mut messages: Vec<serde_json::Value> = serde_json::from_str(&current).unwrap();
            messages.push(serde_json::json!("hi"));
            store
                .set_query(
                    "messages:list".into(),
                    args,
                    Some(serde_json::to_string(&messages).unwrap()),
                )
                .unwrap();
            *self.leaked_store.lock() = Some(store);
            Ok(())
        }
    }

    #[test]
    fn test_apply_optimistic_update_round_trips_json() {
        let update = AppendMessage {
            leaked_store: parking_lot::Mutex::new(None),
        };
        let update = Arc::new(update);
        let mut client = BaseConvexClient::new();
        let subscriber_id = client.subscribe(
            "messages:list".parse().unwrap(),
            btreemap! { "channel".into() => Value::String("a".into()) },
        );
        for _ in 0..2 {
            run_update(&mut client, update.clone()).unwrap();
        }
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(Value::Array(vec![
                Value::String("hi".into()),
                Value::String("hi".into())
            ])))
        );

        // The store can't be used once the update has returned.
        let leaked_store = update.leaked_store.lock().take().unwrap();
        assert!(leaked_store
            .get_all_queries("messages:list".into())
            .is_err());
    }

    struct SetThenFail {
        panic: bool,
    }

    impl MobileOptimisticUpdate for SetThenFail {
        fn apply(&self, store: Arc<MobileOptimisticLocalStore>) -> Result<(), ClientError> {
            store.set_query("messages:list".into(), HashMap::new(), Some("[]".into()))?;
            if self.panic {
                panic!("foreign exception");
            }
            Err(ClientError::InternalError {
                msg: "bad update".into(),
            })
        }
    }

    #[test]
    fn test_failed_update_leaves_no_writes() {
        for panic in [false, true] {
            let mut client = BaseConvexClient::new();
            let subscriber_id =
                client.subscribe("messages:list".parse().unwrap(), BTreeMap::new());
            assert!(run_update(&mut client, Arc::new(SetThenFail { panic })).is_err());
            assert_eq!(client.latest_results().get(&subscriber_id), None);
        }
    }

    fn run_update(
        client: &mut BaseConvexClient,
        update: Arc<dyn MobileOptimisticUpdate>,
    ) -> anyhow::Result<()> {
        client.mutation_with_optimistic_update(
            "messages:send".parse().unwrap(),
            BTreeMap::new(),
            Box::new(move |store| apply_optimistic_update(update.as_ref(), store)),
        )?;
        Ok(())
    }

    #[derive(Default)]
    struct Calls(parking_lot::Mutex<Vec<String>>);

    impl crate::QuerySubscriber for Calls {
        fn on_update(&self, value: String, cached_server_ts: Option<u64>) {
            self.0.lock().push(format!("{value} {cached_server_ts:?}"));
        }

        fn on_error(&self, message: String, _value: Option<String>) {
            self.0.lock().push(message);
        }

        fn on_loading(&self, user_changed: bool) {
            let reason = if user_changed { ", user changed" } else { "" };
            self.0.lock().push(format!("loading{reason}"));
        }
    }

    /// Returns the calls made since the last time, once there are any.
    fn next_calls(calls: &Calls) -> Vec<String> {
        for _ in 0..500 {
            let calls = std::mem::take(&mut *calls.0.lock());
            if !calls.is_empty() {
                return calls;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("the subscriber wasn't called in 5 seconds");
    }

    /// Sets the result of `messages:list` to this JSON, or to loading.
    struct SetMessages(Option<&'static str>);

    impl MobileOptimisticUpdate for SetMessages {
        fn apply(&self, store: Arc<MobileOptimisticLocalStore>) -> Result<(), ClientError> {
            store.set_query(
                "messages:list".into(),
                HashMap::new(),
                self.0.map(String::from),
            )
        }
    }

    #[test]
    fn test_loading_says_whether_the_user_changed() {
        // The deployment can't be reached, so optimistic updates provide the
        // results, and signing out takes them away.
        let directory = temp_path("user-changed");
        let client = Arc::new(client_with_cache_in(&directory));
        // {"iss":"https://auth.example.com","sub":"alice"}
        let claims = "eyJpc3MiOiJodHRwczovL2F1dGguZXhhbXBsZS5jb20iLCJzdWIiOiJhbGljZSJ9";
        let token = format!("header.{claims}.signature");
        block_on(client.set_auth(Some(token))).unwrap();
        let calls = Arc::new(Calls::default());
        let subscribed =
            client.subscribe("messages:list".into(), HashMap::new(), calls.clone());
        let _subscription = block_on(subscribed).unwrap();

        let mut mutations = vec![];
        for (messages, expected_call) in [
            (Some("[]"), "[] None"),
            (None, "loading"),
            (Some("[]"), "[] None"),
        ] {
            let client = client.clone();
            mutations.push(std::thread::spawn(move || {
                block_on(client.mutation_with_optimistic_update(
                    "messages:send".into(),
                    HashMap::new(),
                    Arc::new(SetMessages(messages)),
                ))
            }));
            assert_eq!(next_calls(&calls), [expected_call]);
        }
        block_on(client.set_auth(None)).unwrap();
        assert_eq!(next_calls(&calls), ["loading, user changed"]);

        // The client fails alice's mutations when it next tries to connect.
        for mutation in mutations {
            assert!(mutation.join().unwrap().is_err());
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_subscriber_is_told_when_a_result_is_taken_away() {
        let calls = Calls::default();
        let mut had_result = false;
        let cached = || QueryState::Result(FunctionResult::Value("secret".into()));
        for (state, cached_server_ts, user_changed) in [
            // Not reported: there's no result to take away yet.
            (QueryState::Loading, None, false),
            (cached(), Some(7), false),
            // The server rejects the user's token, and then they sign out.
            (QueryState::Loading, None, false),
            (QueryState::Loading, None, true),
        ] {
            crate::notify_subscriber(
                &calls,
                state,
                cached_server_ts,
                user_changed,
                &mut had_result,
            );
        }
        assert_eq!(
            *calls.0.lock(),
            ["\"secret\" Some(7)", "loading", "loading, user changed"]
        );
    }

    /// A client that keeps its query cache in `directory`, for a deployment
    /// that can't be reached.
    fn client_with_cache_in(directory: &Path) -> MobileConvexClient {
        MobileConvexClient::new(
            "http://127.0.0.1:1".into(),
            "test-0.0.0".into(),
            None,
            Some(QueryCacheConfig {
                directory: directory.to_str().unwrap().into(),
                max_bytes: None,
            }),
        )
    }

    fn subscribe_with_cache_in(directory: &Path) -> Result<(), ClientError> {
        let client = client_with_cache_in(directory);
        let subscriber = Arc::new(Calls::default());
        block_on(client.subscribe("messages:list".into(), HashMap::new(), subscriber))?;
        Ok(())
    }

    #[test]
    fn test_client_works_when_the_cache_directory_cannot_be_created() {
        // A file has the directory's name.
        let directory = temp_path("not-a-directory");
        std::fs::write(&directory, "").unwrap();
        subscribe_with_cache_in(&directory).unwrap();
        std::fs::remove_file(&directory).unwrap();
    }

    #[test]
    fn test_client_works_when_the_cache_file_is_not_a_database() {
        let directory = temp_path("not-a-database");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("query-cache.sqlite"), [0xff; 4096]).unwrap();
        subscribe_with_cache_in(&directory).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
    }

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("convex-mobile-test-{name}-{}", std::process::id()))
    }

    /// Swift frees a client on the thread that releases its last reference.
    /// That can be one of the client's own runtime threads, when the Rust
    /// client drops an auth callback that holds the Swift client.
    #[test]
    fn test_client_can_be_freed_on_one_of_its_runtime_threads() {
        let client = Arc::new(MobileConvexClient::new(
            "https://example.convex.cloud".into(),
            "test".into(),
            None,
            None,
        ));
        let runtime = client.rt.handle().clone();
        let (freed_sender, freed) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            drop(client);
            let _ = freed_sender.send(());
        });
        freed
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("freeing the client on its runtime panicked");
    }
}

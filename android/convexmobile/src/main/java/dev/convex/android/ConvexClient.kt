package dev.convex.android

import android.content.Context
import android.util.Log
import java.io.File
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Contextual
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlinx.serialization.modules.contextual

@PublishedApi
internal val jsonApi = Json {
    ignoreUnknownKeys = true
    allowSpecialFloatingPointValues = true
    // This allows Int, Long, Float or Double values anywhere to be annotated with @ConvexNum which
    // knows the special JSON format that Convex uses for those values.
    serializersModule =
        SerializersModule {
            contextual(Int64ToIntDecoder)
            contextual(Int64ToLongDecoder)
            contextual(Float64ToFloatDecoder)
            contextual(Float64ToDoubleDecoder)
        }
}

typealias Int64 = @Serializable(Int64ToLongDecoder::class) Long
typealias Float64 = @Serializable(Float64ToDoubleDecoder::class) Double
typealias Int32 = @Serializable(Int64ToIntDecoder::class) Int
typealias Float32 = @Serializable(Float64ToFloatDecoder::class) Float
typealias ConvexNum = Contextual

/**
 * Where [ConvexClient] caches query results across runs.
 *
 * @param directory the directory for the cache's database file, e.g. [defaultQueryCacheDirectory]
 * @param maxBytes the most bytes of query results to keep, keeping the newest; null for the
 * default (2 MB)
 */
data class QueryCacheOptions(
    val directory: String,
    val maxBytes: Long? = null,
) {
    internal fun toFfi() = QueryCacheConfig(
        directory = directory,
        // toULong turns a negative number into a huge one.
        maxBytes = maxBytes?.coerceAtLeast(0)?.toULong(),
    )
}

/**
 * A query result from [ConvexClient.subscribeWithCacheInfo].
 *
 * @param cachedAtMillis set when [value] was restored from the query cache and the server hasn't
 * confirmed it in this run yet: when the server last sent it, in milliseconds since the Unix epoch.
 * The subscription sends the server's result once it arrives, even if it's the same.
 */
data class QueryUpdate<T>(val value: T, val cachedAtMillis: Long?) {
    val isCached: Boolean get() = cachedAtMillis != null
}

private fun defaultFfiClientFactory(
    queryCache: QueryCacheOptions?
): (String, String, WebSocketStateSubscriber?) -> MobileConvexClientInterface =
    { deploymentUrl, clientId, webSocketStateSubscriber ->
        MobileConvexClient(deploymentUrl, clientId, webSocketStateSubscriber, queryCache?.toFfi())
    }

/**
 * A directory for [ConvexClient]'s `queryCacheDirectory` that's private to the app, excluded from
 * backups and separate for each deployment.
 */
fun defaultQueryCacheDirectory(context: Context, deploymentUrl: String): String =
    File(
        File(context.noBackupFilesDir, "ConvexQueryCache"),
        deploymentUrl.replace(Regex("[^A-Za-z0-9]"), "_")
    ).path

/**
 * A client API for interacting with a Convex backend.
 *
 * Handles marshalling of data between calling code and the [convex-mobile]() and
 * [convex-rs](https://github.com/get-convex/convex-rs) native libraries.
 *
 * Consumers of this client should use Kotlin's JSON serialization to handle data sent to/from the
 * Convex backend.
 *
 * @param queryCacheDirectory if set, the latest query results are saved in this directory and shown
 * by subscriptions in later runs until fresh results arrive, including while offline. Use one
 * directory per client, e.g. [defaultQueryCacheDirectory]. The cache holds the results of the user
 * signed in last, and signing out or in as someone else deletes them. While the cache's file can't be
 * opened, the client works without cached results.
 * @param queryCache the query cache with more settings than [queryCacheDirectory]; overrides it
 */
open class ConvexClient(
    deploymentUrl: String,
    queryCacheDirectory: String? = null,
    queryCache: QueryCacheOptions? = queryCacheDirectory?.let { QueryCacheOptions(it) },
    ffiClientFactory: (deploymentUrl: String, clientId: String, webSocketStateSubscriber: WebSocketStateSubscriber?) -> MobileConvexClientInterface = defaultFfiClientFactory(queryCache)
) {
    private val _webSocketStateFlow = MutableStateFlow(WebSocketState.CONNECTING)
    private val webSocketStateSubscriber = object : WebSocketStateSubscriber {
        override fun onStateChange(state: WebSocketState) {
            _webSocketStateFlow.value = state
        }
    }

    @PublishedApi
    internal val ffiClient =
        ffiClientFactory(
            deploymentUrl,
            "kotlin-${BuildConfig.LIBRARY_VERSION}",
            webSocketStateSubscriber
        )

    /**
     * A [Flow] of [WebSocketState].
     *
     * Will change states as the underlying state of the WebSocket connection to Convex changes.
     */
    val webSocketStateFlow: StateFlow<WebSocketState> = _webSocketStateFlow.asStateFlow()

    /**
     * Subscribes to the query with the given [name] and converts data from the subscription into a
     * [Flow] of [Result]s containing [T].
     *
     * If there is an error generating [T], the [Result] will contain either a [ConvexError] (for
     * application specific errors) or a [ServerError].
     *
     * With a query cache, the first result can be one cached in an earlier run. If it can't be
     * decoded as [T], e.g. because an app update changed [T], it's skipped and the [Flow] waits for
     * the server's result. A result from the server that can't be decoded ends the [Flow] with a
     * [CancellationException].
     *
     * A [Result] failing with [QueryLoading] means the query lost the result emitted before, so
     * stop showing it. That happens e.g. when an optimistic update sets the query to loading. The
     * [Flow] goes on and emits the query's next result.
     *
     * After the user signs out or someone else signs in, the last result is still the previous
     * user's until the server sends the new user's. With a query cache, the [Flow] emits
     * [QueryLoading] right away if that result is a cached one or the client is disconnected, and
     * later if the client finds that it lost the connection, which can take 30 seconds. A [Flow]
     * collected after the user changed doesn't start with the previous user's result.
     *
     * The upstream Convex subscription will be canceled if whatever is subscribed to the [Flow]
     * stops listening.
     *
     * @param T result data type that will be decoded from JSON
     */
    inline fun <reified T> subscribe(
        name: String, args: Map<String, Any?>? = null
    ): Flow<Result<T>> = subscribeWithCacheInfo<T>(name, args).map { result -> result.map { it.value } }

    /**
     * Like [subscribe], but each result says whether it was restored from the query cache (see
     * [QueryUpdate]), e.g. to show that it may be out of date.
     */
    inline fun <reified T> subscribeWithCacheInfo(
        name: String, args: Map<String, Any?>? = null
    ): Flow<Result<QueryUpdate<T>>> = callbackFlow {
        val subscription = ffiClient.subscribe(
            name,
            args?.mapValues { it.value.toJsonElement().toString() } ?: mapOf(),
            object : QuerySubscriber {
                // Whether the last thing the Flow sent is a result or error, not QueryLoading.
                @Volatile
                private var sentResult = false

                override fun onUpdate(value: String, cachedServerTs: ULong?) {
                    try {
                        val data = jsonApi.decodeFromString<T>(value)
                        val cachedAtMillis = cachedServerTs?.let { (it / 1_000_000u).toLong() }
                        trySend(Result.success(QueryUpdate(data, cachedAtMillis)))
                        sentResult = true
                    } catch (e: Throwable) {
                        // Don't catch when https://github.com/mozilla/uniffi-rs/issues/2194 is fixed.
                        // Ideally any unchecked exception that happens here goes uncaught and triggers
                        // a crash, as it's likely a developer error related to mishandling the JSON
                        // data.
                        val message = "error handling data from FFI"
                        Log.e("QuerySubscriber.onUpdate", message, e)
                        // An earlier version of the app may have cached this with a shape T no
                        // longer decodes. The Rust client calls onUpdate again with the server's
                        // result and caches that instead, so skip this one rather than end the
                        // Flow in every run.
                        if (cachedServerTs == null) {
                            cancel(message, e)
                        }
                    }
                }

                override fun onLoading(userChanged: Boolean) {
                    // The Rust client also calls this after a cached result that onUpdate skipped,
                    // when the Flow has sent nothing to take away, and a second time if the user
                    // changes while the query is loading.
                    if (sentResult) {
                        sentResult = false
                        trySend(Result.failure(QueryLoading()))
                    }
                }

                override fun onError(message: String, value: String?) {
                    sentResult = true
                    if (value == null) {
                        // This is a server error of some sort.
                        trySend(Result.failure(ServerError(message)))
                    } else {
                        // An application specific error thrown in a Convex backend function.
                        trySend(Result.failure(ConvexError(message, value)))
                    }

                }
            })

        awaitClose {
            subscription.cancel()
        }
    }

    /**
     * Executes the action with the given [name] and [args] and returns the result.
     *
     * The [args] should be a map of [String] to any data that can be serialized to JSON.
     *
     * For actions that don't return a value, prefer calling the version of this method that doesn't
     * require a return type parameter.
     *
     * @param T data type that will be decoded from JSON and returned
     */
    suspend inline fun <reified T> action(name: String, args: Map<String, Any?>? = null): T {
        try {
            val jsonData = ffiClient.action(name,
                args?.mapValues { it.value.toJsonElement().toString() } ?: mapOf())
            try {
                return jsonApi.decodeFromString<T>(jsonData)
            } catch (e: Throwable) {
                throw InternalError(
                    "Failed to decode JSON, ensure you're using types compatible with Convex in your return value",
                    e
                )
            }
        } catch (e: ClientException) {
            throw e.toError()
        }
    }

    /**
     * Executes the action with the given [name] and [args] and returns the result.
     *
     * The [args] should be a map of [String] to any data that can be serialized to JSON.
     *
     * This version requires that the remote action returns null or no value. If you wish to
     * return a value from an action, use the version of the method that allows specifying the
     * return type.
     */
    @JvmName("voidAction")
    suspend fun action(name: String, args: Map<String, Any?>? = null) {
        action<Unit?>(name = name, args = args)
    }

    /**
     * Executes the mutation with the given [name] and [args] and returns the result.
     *
     * The [args] should be a map of [String] to any data that can be serialized to JSON.
     *
     * For actions that don't return a value, prefer calling the version of this method that doesn't
     * require a return type parameter.
     *
     * @param T data type that will be decoded from JSON and returned
     */
    suspend inline fun <reified T> mutation(name: String, args: Map<String, Any?>? = null): T {
        try {
            val jsonData = ffiClient.mutation(name,
                args?.mapValues { it.value.toJsonElement().toString() } ?: mapOf())
            try {
                return jsonApi.decodeFromString<T>(jsonData)
            } catch (e: Throwable) {
                throw InternalError(
                    "Failed to decode JSON, ensure you're using types compatible with Convex in your return value",
                    e
                )
            }
        } catch (e: ClientException) {
            throw e.toError()
        }
    }

    /**
     * Executes the mutation with the given [name] and [args].
     *
     * The [args] should be a map of [String] to any data that can be serialized to JSON.
     *
     * This version requires that the remote mutation returns null or no value. If you wish to
     * return a value from a mutation, use the version of the method that allows specifying the
     * return type.
     */
    @JvmName("voidMutation")
    suspend fun mutation(name: String, args: Map<String, Any?>? = null) {
        mutation<Unit?>(name = name, args = args)
    }

    /**
     * Executes the mutation with the given [name] and [args], applying [optimisticUpdate] to local
     * query results while it's in flight, and returns the result.
     *
     * If [optimisticUpdate] throws when the mutation is called, the mutation isn't sent and this
     * rethrows its exception.
     *
     * @param T data type that will be decoded from JSON and returned
     */
    suspend inline fun <reified T> mutation(
        name: String,
        args: Map<String, Any?>? = null,
        noinline optimisticUpdate: OptimisticUpdate
    ): T {
        val adapter = optimisticUpdateAdapter(optimisticUpdate)
        try {
            val jsonData = ffiClient.mutationWithOptimisticUpdate(
                name,
                args?.mapValues { it.value.toJsonElement().toString() } ?: mapOf(),
                adapter)
            try {
                return jsonApi.decodeFromString<T>(jsonData)
            } catch (e: Throwable) {
                throw InternalError(
                    "Failed to decode JSON, ensure you're using types compatible with Convex in your return value",
                    e
                )
            }
        } catch (e: ClientException) {
            throw adapter.firstRunError ?: e.toError()
        }
    }

    /**
     * Executes the mutation with the given [name] and [args], applying [optimisticUpdate] to local
     * query results while it's in flight.
     *
     * This version requires that the remote mutation returns null or no value.
     */
    @JvmName("voidMutationWithOptimisticUpdate")
    suspend fun mutation(
        name: String,
        args: Map<String, Any?>? = null,
        optimisticUpdate: OptimisticUpdate
    ) {
        mutation<Unit?>(name = name, args = args, optimisticUpdate = optimisticUpdate)
    }

    @PublishedApi
    internal fun optimisticUpdateAdapter(update: OptimisticUpdate): OptimisticUpdateAdapter =
        OptimisticUpdateAdapter(update)
}

/**
 * Like [ConvexClient], but supports integration with an authentication provider via [AuthProvider].
 *
 * @param T the data returned from the [AuthProvider] upon successful authentication
 */
class ConvexClientWithAuth<T>(
    deploymentUrl: String,
    private val authProvider: AuthProvider<T>,
    private val coroutineScope: CoroutineScope = CoroutineScope(SupervisorJob()),
    queryCacheDirectory: String? = null,
    queryCache: QueryCacheOptions? = queryCacheDirectory?.let { QueryCacheOptions(it) },
    ffiClientFactory: (deploymentUrl: String, clientId: String, webSocketSocketStateSubscriber: WebSocketStateSubscriber?) -> MobileConvexClientInterface = defaultFfiClientFactory(queryCache)
) : ConvexClient(deploymentUrl, queryCacheDirectory, queryCache, ffiClientFactory) {
    private val _authState = MutableStateFlow<AuthState<T>>(AuthState.Unauthenticated())
    private val loginCount = AtomicInteger()

    // Held by changeAuth while the callback given to ffiClient, installedLogin and _authState change,
    // so they always agree on who is logged in.
    private val authMutex = Mutex()
    private var installedLogin: InstalledLogin? = null

    /** The login whose [bridge] gives the Rust client its tokens. Later logins have a higher [number]. */
    private inner class InstalledLogin(
        val number: Int,
        val bridge: AuthTokenProviderBridge,
        val state: AuthState.Authenticated<T>
    )

    /**
     * A [Flow] of [AuthState] that represents the authentication state of this client instance.
     */
    val authState: StateFlow<AuthState<T>> = _authState

    /**
     * Triggers a UI driven login flow and updates the [authState].
     *
     * The [authState] is set to [AuthState.AuthLoading] immediately upon calling this method. A
     * successful login publishes [AuthState.Authenticated]. A login that fails or is canceled restores
     * the previous authenticated state when its provider is still installed, or publishes
     * [AuthState.Unauthenticated] otherwise.
     */
    suspend fun login(context: Context): Result<T> =
        loginWithStrategy { cb -> authProvider.login(context, cb) }

    /**
     * Triggers a cached, UI-less re-authentication flow using previously stored credentials and
     * updates the [authState].
     *
     * If no credentials were previously stored, or if there is an error reusing stored credentials,
     * the resulting [authState] will be [AuthState.Unauthenticated] unless an authenticated provider
     * was already installed. In that case its previous [AuthState.Authenticated] state is restored
     * so [authState] continues to describe the connection. If supported by the [AuthProvider], a call
     * to [login] should store another set of credentials upon successful authentication.
     *
     * The [authState] is set to [AuthState.AuthLoading] immediately upon calling this method and
     * then changes according to the success or restoration rules above.
     *
     * @throws NotImplementedError if the [AuthProvider] doesn't support [loginFromCache]
     */
    suspend fun loginFromCache(): Result<T> =
        loginWithStrategy { cb -> authProvider.loginFromCache(cb) }

    /**
     * Triggers a logout flow and updates the [authState].
     *
     * The [authState] will change to [AuthState.Unauthenticated] if logout is successful, which
     * also deletes cached query results.
     */
    suspend fun logout(context: Context): Result<Void?> {
        val result = authProvider.logout(context)
        if (result.isSuccess) {
            changeAuth { signOut() }
        }
        return result
    }

    /**
     * Runs [change] once no other auth change is running. Canceling the caller doesn't interrupt it,
     * since the Rust client might then have a different user from [authState].
     */
    private suspend fun changeAuth(change: suspend () -> Unit) = withContext(NonCancellable) {
        authMutex.withLock { change() }
    }

    /** Call this from [changeAuth]. */
    private suspend fun signOut() {
        ffiClient.setAuthCallback(null)
        installedLogin = null
        _authState.emit(AuthState.Unauthenticated())
    }

    /** Publishes who is still logged in, after an auth change that failed or was canceled. */
    private suspend fun restoreAuthState() = changeAuth {
        _authState.emit(installedLogin?.state ?: AuthState.Unauthenticated())
    }

    private suspend fun loginWithStrategy(
        strategy: suspend (onIdToken: (String?) -> Unit) -> Result<T>
    ): Result<T> {
        _authState.emit(AuthState.AuthLoading())
        val login = loginCount.incrementAndGet()
        val idTokenHandler = onIdTokenHandler(login)
        val result = try {
            strategy(idTokenHandler)
        } catch (error: CancellationException) {
            restoreAuthState()
            throw error
        } catch (error: Exception) {
            restoreAuthState()
            return Result.failure(error)
        }
        if (result.isFailure) {
            restoreAuthState()
            return result
        }
        val authData = result.getOrThrow()
        return try {
            val token = authProvider.extractIdToken(authData)
            val bridge = AuthTokenProviderBridge(
                initialToken = token,
                getValidToken = {
                    authProvider.loginFromCache(idTokenHandler).getOrNull()
                        ?.let { authProvider.extractIdToken(it) }
                }
            )
            val state = AuthState.Authenticated(authData)
            changeAuth {
                ffiClient.setAuthCallback(bridge)
                installedLogin = InstalledLogin(login, bridge, state)
                _authState.emit(state)
            }
            Result.success(authData)
        } catch (error: Exception) {
            restoreAuthState()
            Result.failure(error)
        }
    }

    /**
     * Creates a handler for token updates from the auth provider.
     *
     * This handler is passed to the auth provider during the login numbered [login] and should be
     * called whenever a fresh token is available or when the session becomes invalid.
     */
    private fun onIdTokenHandler(login: Int): (String?) -> Unit = { token ->
        coroutineScope.launch {
            try {
                if (token != null) {
                    // updateToken waits for a running refresh to end. Calling setAuthCallback sooner
                    // would cancel it, and the provider might not have stored its credentials yet.
                    authMutex.withLock { installedLogin }
                        ?.takeIf { login >= it.number }
                        ?.bridge?.updateToken(token)
                }
                changeAuth {
                    val installed = installedLogin
                    when {
                        // The provider might finish refreshing Alice's token after Bob has logged in,
                        // so a token is ignored if a login that started later is installed. Tokens
                        // from a later login that failed are applied: a provider that keeps only its
                        // newest handler uses that one for the user who is still logged in.
                        installed != null && login < installed.number -> {}
                        // The session is no longer valid. Signing out deletes its cached results.
                        token == null -> signOut()
                        installed != null -> ffiClient.setAuthCallback(installed.bridge)
                    }
                }
            } catch (e: Exception) {
                Log.e("ConvexClientWithAuth", "Error handling token refresh", e)
                restoreAuthState()
            }
        }
    }

    /**
     * Adapts the push-based [onIdToken] model to the pull-based [AuthTokenProvider] callback
     * model used by the Rust client.
     *
     * Caches the latest pushed token so the Rust client can pull it on demand (e.g. on WebSocket
     * reconnect). When [forceRefresh] is requested, delegates to [loginFromCache] via the
     * [getValidToken] lambda to obtain a fresh token. If that fails, as it can while the device is
     * offline, the cached token is kept: the server rejects it if it has expired, and the Rust
     * client then fetches again.
     */
    private inner class AuthTokenProviderBridge(
        initialToken: String?,
        private val getValidToken: suspend () -> String?
    ) : AuthTokenProvider {
        private val mutex = Mutex()

        @Volatile
        private var cachedToken: String? = initialToken

        override suspend fun fetchToken(forceRefresh: Boolean): String? {
            // Only a refresh takes the mutex. ffiClient.setAuthCallback waits for the token fetched
            // without forceRefresh while changeAuth holds authMutex, so if that waited for a refresh,
            // a logout would too.
            if (forceRefresh) {
                mutex.withLock { getValidToken()?.let { cachedToken = it } }
            }
            return cachedToken
        }

        suspend fun updateToken(token: String?) = mutex.withLock {
            cachedToken = token
        }
    }
}

/**
 * Authentication states that can be experienced when using an [AuthProvider] with
 * [ConvexClientWithAuth].
 */
sealed class AuthState<T> {
    /**
     * The state that represents an authenticated user.
     *
     * Provides [userInfo] for consumers.
     */
    data class Authenticated<T>(val userInfo: T) : AuthState<T>()

    /**
     * The state that represents an unauthenticated user.
     */
    class Unauthenticated<T> : AuthState<T>()

    /**
     * The state that represents an ongoing authentication attempt.
     */
    class AuthLoading<T> : AuthState<T>()
}

/**
 * An authentication provider, used with [ConvexClientWithAuth].
 *
 * @param T the type of data included upon a successful authentication attempt
 */
interface AuthProvider<T> {
    /**
     * Trigger a login flow, which might launch a new UI/screen.
     *
     * @param context typically an Activity which can be used to launch login UI
     * @param onIdToken a callback to invoke with a fresh JWT ID token. The auth provider should
     *   store this callback and invoke it whenever a new token is available (e.g., on token refresh).
     *   Call with `null` if the session becomes invalid (e.g., token refresh fails). Each login
     *   passes a new callback. Keep the newest one: calls to older ones are ignored once a newer
     *   login has succeeded.
     * @return a [Result] containing [T] upon successful login
     */
    suspend fun login(context: Context, onIdToken: (String?) -> Unit): Result<T>

    /**
     * Trigger a cached, UI-less re-authentication using stored credentials from a previous [login].
     *
     * [ConvexClientWithAuth] also calls this to refresh the token. It cancels that call if the user
     * logs out, or another login succeeds, before it returns. Don't store the refreshed credentials in
     * that case: they would sign the previous user in at the next launch.
     *
     * @param onIdToken a callback to invoke with a fresh JWT ID token. The auth provider should
     *   store this callback and invoke it whenever a new token is available (e.g., on token refresh).
     *   Call with `null` if the session becomes invalid (e.g., token refresh fails). Each login
     *   passes a new callback. Keep the newest one: calls to older ones are ignored once a newer
     *   login has succeeded.
     * @throws NotImplementedError if this provider doesn't support [loginFromCache]
     * @return a [Result] containing [T] upon successful re-auth
     */
    suspend fun loginFromCache(onIdToken: (String?) -> Unit): Result<T> {
        throw NotImplementedError("$this does not support loginFromCache")
    }

    /**
     * Trigger a logout flow, which might launch a new screen/UI.
     *
     * @param context typically an Activity which can be used to launch logout UI
     * @return a [Result] which indicates whether logout was successful
     */
    suspend fun logout(context: Context): Result<Void?>

    /**
     * Extracts a [JWT ID token](https://openid.net/specs/openid-connect-core-1_0.html#IDToken) from
     * the [T] payload.
     *
     * The [T] payload is returned from a successful [login] attempt.
     */
    fun extractIdToken(authResult: T): String
}

package dev.convex.android

import android.content.Context
import android.content.ContextWrapper
import dev.convex.android.testing.CallKey
import dev.convex.android.testing.FakeFfiClient
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.junit.Before
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import strikt.api.expectThat
import strikt.assertions.get
import strikt.assertions.hasSize
import strikt.assertions.isA
import strikt.assertions.isEqualTo
import strikt.assertions.isFailure
import strikt.assertions.isFalse
import strikt.assertions.isNull
import strikt.assertions.isSuccess
import strikt.assertions.isTrue
import strikt.assertions.message

class ConvexClientTest {
    companion object {
        const val QUERY_NAME = "foo"
        val QUERY_ARGS = mapOf(
            "a" to "b",
            "b" to false,
            "c" to 42,
            "d" to listOf(1, 2, 3),
            "e" to mapOf("foo" to "bar", "baz" to 42),
            "f" to null
        )
    }

    private lateinit var ffiClient: FakeFfiClient
    private lateinit var client: ConvexClient

    @Before
    fun setup() {
        ffiClient = FakeFfiClient()
        client = ConvexClient("foo://bar") { _, _, _ -> ffiClient }
    }

    @Test
    fun `subscribe adds subscription`() = runTest {
        val flowResults = mutableListOf<Foo>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { flowResults.add(it) }.onFailure { throw AssertionError() }
            }
        }

        expectThat(ffiClient.hasSubscriptionFor(QUERY_NAME, QUERY_ARGS)).isTrue()
    }

    @Test
    fun `subscribe properly encodes args`() = runTest {
        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect {}
        }

        val encodedArgs = ffiClient.subscriptionRequestsFor(QUERY_NAME).single().args
        expectThat(encodedArgs["a"]!!).isEqualTo("\"b\"")
        expectThat(encodedArgs["b"]!!).isEqualTo("false")
        expectThat(encodedArgs["c"]!!).isEqualTo("{\"\$integer\":\"KgAAAAAAAAA=\"}")
        expectThat(encodedArgs["d"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},{\"\$integer\":\"AgAAAAAAAAA=\"},{\"\$integer\":\"AwAAAAAAAAA=\"}]")
        expectThat(encodedArgs["e"]!!).isEqualTo("{\"foo\":\"bar\",\"baz\":{\"\$integer\":\"KgAAAAAAAAA=\"}}")
        expectThat(encodedArgs["f"]!!).isEqualTo("null")
    }

    @Test
    fun `subscribe preserves nested nulls in maps and lists`() = runTest {
        val nestedArgs = mapOf(
            "paginationOpts" to mapOf(
                "numItems" to 10,
                "cursor" to null
            ),
            "items" to listOf(1, null, mapOf("k" to null))
        )

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, nestedArgs).collect {}
        }

        val encodedArgs = ffiClient.subscriptionRequestsFor(QUERY_NAME).single().args
        expectThat(encodedArgs["paginationOpts"]!!).isEqualTo("{\"numItems\":{\"\$integer\":\"CgAAAAAAAAA=\"},\"cursor\":null}")
        expectThat(encodedArgs["items"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},null,{\"k\":null}]")
    }

    @Test
    fun `mutation properly encodes args`() = runTest {
        val job = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.mutation(QUERY_NAME, QUERY_ARGS)
        }

        job.join()

        val encodedArgs = ffiClient.mutations[QUERY_NAME]!!
        expectThat(encodedArgs["a"]!!).isEqualTo("\"b\"")
        expectThat(encodedArgs["b"]!!).isEqualTo("false")
        expectThat(encodedArgs["c"]!!).isEqualTo("{\"\$integer\":\"KgAAAAAAAAA=\"}")
        expectThat(encodedArgs["d"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},{\"\$integer\":\"AgAAAAAAAAA=\"},{\"\$integer\":\"AwAAAAAAAAA=\"}]")
        expectThat(encodedArgs["e"]!!).isEqualTo("{\"foo\":\"bar\",\"baz\":{\"\$integer\":\"KgAAAAAAAAA=\"}}")
        expectThat(encodedArgs["f"]!!).isEqualTo("null")
    }

    @Test
    fun `mutation preserves nested nulls in maps and lists`() = runTest {
        val nestedArgs = mapOf(
            "paginationOpts" to mapOf(
                "numItems" to 10,
                "cursor" to null
            ),
            "items" to listOf(1, null, mapOf("k" to null))
        )

        val job = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.mutation<Unit?>(QUERY_NAME, nestedArgs)
        }

        job.join()

        val encodedArgs = ffiClient.mutations[QUERY_NAME]!!
        expectThat(encodedArgs["paginationOpts"]!!).isEqualTo("{\"numItems\":{\"\$integer\":\"CgAAAAAAAAA=\"},\"cursor\":null}")
        expectThat(encodedArgs["items"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},null,{\"k\":null}]")
    }

    @Test
    fun `action properly encodes args`() = runTest {
        val job = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.action(QUERY_NAME, QUERY_ARGS)
        }

        job.join()

        val encodedArgs = ffiClient.actions[QUERY_NAME]!!
        expectThat(encodedArgs["a"]!!).isEqualTo("\"b\"")
        expectThat(encodedArgs["b"]!!).isEqualTo("false")
        expectThat(encodedArgs["c"]!!).isEqualTo("{\"\$integer\":\"KgAAAAAAAAA=\"}")
        expectThat(encodedArgs["d"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},{\"\$integer\":\"AgAAAAAAAAA=\"},{\"\$integer\":\"AwAAAAAAAAA=\"}]")
        expectThat(encodedArgs["e"]!!).isEqualTo("{\"foo\":\"bar\",\"baz\":{\"\$integer\":\"KgAAAAAAAAA=\"}}")
        expectThat(encodedArgs["f"]!!).isEqualTo("null")
    }

    @Test
    fun `action preserves nested nulls in maps and lists`() = runTest {
        val nestedArgs = mapOf(
            "paginationOpts" to mapOf(
                "numItems" to 10,
                "cursor" to null
            ),
            "items" to listOf(1, null, mapOf("k" to null))
        )

        val job = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.action<Unit?>(QUERY_NAME, nestedArgs)
        }

        job.join()

        val encodedArgs = ffiClient.actions[QUERY_NAME]!!
        expectThat(encodedArgs["paginationOpts"]!!).isEqualTo("{\"numItems\":{\"\$integer\":\"CgAAAAAAAAA=\"},\"cursor\":null}")
        expectThat(encodedArgs["items"]!!).isEqualTo("[{\"\$integer\":\"AQAAAAAAAAA=\"},null,{\"k\":null}]")
    }

    @Test
    fun `subscribe can receive data via Flow`() = runTest {
        val flowResults = mutableListOf<Foo>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { flowResults.add(it) }.onFailure { throw AssertionError() }
            }
        }
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "baz"))
        )

        expectThat(flowResults).hasSize(1)
        expectThat(flowResults[0]).isEqualTo(Foo(bar = "baz"))
    }

    @Test
    fun `subscribe can receive multiple data via Flow`() = runTest {
        val flowResults = mutableListOf<Foo>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { flowResults.add(it) }.onFailure { throw AssertionError() }
            }
        }
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "baz"))
        )
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "bar"))
        )

        expectThat(flowResults).hasSize(2)
        expectThat(flowResults[0]).isEqualTo(Foo(bar = "baz"))
        expectThat(flowResults[1]).isEqualTo(Foo(bar = "bar"))
    }


    @Test
    fun `subscribe Flow is canceled when coroutine stops`() = runTest {
        val flowResults = mutableListOf<Foo>()

        val job = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { flowResults.add(it) }.onFailure { throw AssertionError() }
            }
        }
        job.cancel()

        expectThat(ffiClient.hasSubscriptionFor(QUERY_NAME, QUERY_ARGS)).isFalse()
    }

    @Test
    fun `identical subscribe Flows have independent lifecycles`() = runTest {
        val firstResults = mutableListOf<Foo>()
        val secondResults = mutableListOf<Foo>()
        val first = backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess(firstResults::add).getOrThrow()
            }
        }
        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess(secondResults::add).getOrThrow()
            }
        }
        expectThat(ffiClient.subscriptionCountFor(QUERY_NAME, QUERY_ARGS)).isEqualTo(2)

        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "first"))
        )
        first.cancel()
        expectThat(ffiClient.subscriptionCountFor(QUERY_NAME, QUERY_ARGS)).isEqualTo(1)
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "second"))
        )

        expectThat(firstResults.toList()).isEqualTo(listOf(Foo(bar = "first")))
        expectThat(secondResults.toList()).isEqualTo(
            listOf(Foo(bar = "first"), Foo(bar = "second"))
        )
    }

    @Test
    fun `subscribe Flow can receive ServerError`() = runTest {
        var observedError: Throwable? = null

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { throw AssertionError() }.onFailure { observedError = it }
            }
        }
        ffiClient.sendSubscriptionError(QUERY_NAME, QUERY_ARGS, "an error broke out")

        expectThat(observedError).isA<ServerError>().message.isEqualTo("an error broke out")
    }


    @Test
    fun `subscribe Flow says when a result is taken away`() = runTest {
        val observed = mutableListOf<Throwable?>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                observed.add(result.exceptionOrNull())
            }
        }
        ffiClient.sendSubscriptionError(QUERY_NAME, QUERY_ARGS, "an error broke out")
        ffiClient.sendSubscriptionLoading(QUERY_NAME, QUERY_ARGS)

        expectThat(observed.last()).isA<QueryLoading>()
    }

    @Test
    fun `subscribe Flow says once that a result is taken away and continues`() = runTest {
        val results = mutableListOf<Result<Foo>>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect(results::add)
        }
        ffiClient.sendSubscriptionData(
            QUERY_NAME, QUERY_ARGS, Json.encodeToString(Foo(bar = "first"))
        )
        // The server rejects the user's token, and then they sign out.
        ffiClient.sendSubscriptionLoading(QUERY_NAME, QUERY_ARGS)
        ffiClient.sendSubscriptionLoading(QUERY_NAME, QUERY_ARGS, userChanged = true)
        ffiClient.sendSubscriptionData(
            QUERY_NAME, QUERY_ARGS, Json.encodeToString(Foo(bar = "second"))
        )

        expectThat(results.map { it.getOrNull() }).isEqualTo(
            listOf(Foo(bar = "first"), null, Foo(bar = "second"))
        )
        expectThat(results[1].exceptionOrNull()).isA<QueryLoading>()
    }

    @Test
    fun `negative query cache size keeps nothing`() {
        val ffiConfig = QueryCacheOptions(directory = "cache", maxBytes = -1).toFfi()

        expectThat(ffiConfig.maxBytes).isEqualTo(0u)
    }

    /** A cached result from when the app's [Foo] had another field. */
    private fun sendUndecodableCachedFoo() = ffiClient.sendSubscriptionData(
        QUERY_NAME, QUERY_ARGS, """{"oldField": 1}""", cachedServerTs = 1_767_225_600_000_000_000u
    )

    @Test
    fun `subscribe skips a cached result it can't decode`() = runTest {
        val updates = mutableListOf<Result<QueryUpdate<Foo>>>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribeWithCacheInfo<Foo>(QUERY_NAME, QUERY_ARGS).collect(updates::add)
        }
        sendUndecodableCachedFoo()
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "from the server"))
        )

        expectThat(updates.toList()).isEqualTo(
            listOf(Result.success(QueryUpdate(Foo(bar = "from the server"), cachedAtMillis = null)))
        )
    }

    @Test
    fun `subscribe Flow ends when it can't decode the server's result`() = runTest {
        var error: CancellationException? = null

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            try {
                client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect {}
            } catch (e: CancellationException) {
                error = e
            }
        }
        sendUndecodableCachedFoo()
        expectThat(error).isNull()
        ffiClient.sendSubscriptionData(QUERY_NAME, QUERY_ARGS, """{"oldField": 1}""")

        val firstCause = generateSequence<Throwable>(error) { it.cause }.last()
        expectThat(firstCause).isA<SerializationException>()
        expectThat(ffiClient.hasSubscriptionFor(QUERY_NAME, QUERY_ARGS)).isFalse()
    }

    @Test
    fun `subscribe Flow doesn't say a skipped cached result was taken away`() = runTest {
        val results = mutableListOf<Result<Foo>>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect(results::add)
        }
        sendUndecodableCachedFoo()
        ffiClient.sendSubscriptionLoading(QUERY_NAME, QUERY_ARGS)

        expectThat(results.toList()).isEqualTo(listOf())
    }

    @Test
    fun `subscribe Flow can receive ConvexError`() = runTest {
        var observedError: Throwable? = null

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                result.onSuccess { throw AssertionError() }.onFailure { observedError = it }
            }
        }
        // Including errorData triggers a ConvexError.
        ffiClient.sendSubscriptionError(
            QUERY_NAME,
            QUERY_ARGS,
            "an error broke out",
            errorData = "some error data"
        )

        expectThat(observedError).isA<ConvexError>().message.isEqualTo("an error broke out")
        expectThat(observedError).isA<ConvexError>().get(ConvexError::data)
            .isEqualTo("some error data")
    }

    @Test
    fun `subscribe Flow can interleave success and errors`() = runTest {
        val flowResults = mutableListOf<Result<Foo>>()

        backgroundScope.launch(UnconfinedTestDispatcher(testScheduler)) {
            client.subscribe<Foo>(QUERY_NAME, QUERY_ARGS).collect { result ->
                flowResults.add(result)
            }
        }
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "baz"))
        )
        ffiClient.sendSubscriptionError(QUERY_NAME, QUERY_ARGS, "an error broke out")
        ffiClient.sendSubscriptionData(
            QUERY_NAME,
            QUERY_ARGS,
            Json.encodeToString(Foo(bar = "baz"))
        )

        expectThat(flowResults)[0].isSuccess()
        expectThat(flowResults)[1].isFailure()
        expectThat(flowResults)[2].isSuccess()
    }

    @Test
    fun `optimistic update writes to the local store`() = runTest {
        client.mutation(QUERY_NAME, optimisticUpdate = { store ->
            val messages: List<String> = store.getQuery("messages:list") ?: listOf()
            store.setQuery("messages:list", value = messages + "hi")
        })

        expectThat(ffiClient.optimisticStore.queries[CallKey("messages:list", mapOf())])
            .isEqualTo("[\"hi\"]")
        expectThat(ffiClient.mutations.containsKey(QUERY_NAME)).isTrue()
    }

    @Test
    fun `mutation rethrows the optimistic update's exception without sending`() = runTest {
        val error = runCatching {
            client.mutation(QUERY_NAME, optimisticUpdate = { throw IllegalStateException("bad") })
        }.exceptionOrNull()

        expectThat(error).isA<IllegalStateException>().message.isEqualTo("bad")
        expectThat(ffiClient.mutations.containsKey(QUERY_NAME)).isFalse()
    }

    @Test
    fun `optimistic store throws the client's error types`() = runTest {
        ffiClient.optimisticStore.nextError = ClientException.InternalException("boom")
        var storeError: Throwable? = null

        client.mutation(QUERY_NAME, optimisticUpdate = { store ->
            storeError = runCatching { store.getQuery<String>("messages:list") }.exceptionOrNull()
        })

        expectThat(storeError).isA<InternalError>()
    }

    @Test
    fun `auth callback installation failure returns a failure and ends loading`() = runTest {
        val authClient = ConvexClientWithAuth(
            "foo://bar",
            UnitTestAuthProvider(),
            coroutineScope = this
        ) { _, _, _ -> ffiClient }
        val callbackError = ClientException.InternalException("cache unavailable")
        ffiClient.nextSetAuthCallbackError = callbackError

        val result = authClient.loginFromCache()

        assertTrue(result.isFailure)
        assertSame(callbackError, result.exceptionOrNull())
        assertTrue(ffiClient.receivedAuthProvider == null)
        assertTrue(authClient.authState.value is AuthState.Unauthenticated)
    }

    @Test
    fun `failed cached login restores the installed provider's authenticated state`() = runTest {
        val authProvider = UnitTestAuthProvider()
        val authClient = ConvexClientWithAuth(
            "foo://bar",
            authProvider,
            coroutineScope = this
        ) { _, _, _ -> ffiClient }
        assertTrue(authClient.loginFromCache().isSuccess)
        val installedProvider = ffiClient.receivedAuthProvider

        authProvider.fail = true
        val result = authClient.loginFromCache()

        assertTrue(result.isFailure)
        assertSame(installedProvider, ffiClient.receivedAuthProvider)
        expectThat(authClient.authState.value)
            .isA<AuthState.Authenticated<UnitTestCredentials>>()
            .get(AuthState.Authenticated<UnitTestCredentials>::userInfo)
            .isEqualTo(UnitTestCredentials)
    }

    @Test
    fun `a token pushed during a refresh is set once the refresh ends`() = runTest {
        var callbacksSet = 0
        val countingClient = object : MobileConvexClientInterface by ffiClient {
            override suspend fun setAuthCallback(provider: AuthTokenProvider?) {
                callbacksSet += 1
                ffiClient.setAuthCallback(provider)
            }
        }
        val authClient = ConvexClientWithAuth(
            "foo://bar",
            PushingAuthProvider(),
            coroutineScope = this
        ) { _, _, _ -> countingClient }
        assertTrue(authClient.loginFromCache().isSuccess)
        runCurrent()
        callbacksSet = 0

        // The Rust client drops this refresh if the callback is set while it runs.
        val refresh = async { ffiClient.receivedAuthProvider!!.fetchToken(forceRefresh = true) }
        advanceTimeBy(40)
        expectThat(callbacksSet).isEqualTo(0)
        expectThat(refresh.await()).isEqualTo("token 2")
        runCurrent()
        expectThat(callbacksSet).isEqualTo(1)
    }

    private fun TestScope.createAuthClient(
        ffiClient: MobileConvexClientInterface,
        authProvider: AuthProvider<String>
    ) = ConvexClientWithAuth("foo://bar", authProvider, coroutineScope = this) { _, _, _ ->
        ffiClient
    }

    @Test
    fun `a token pushed during a refresh doesn't undo a logout`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        assertTrue(authClient.loginFromCache().isSuccess)
        advanceUntilIdle()
        rustClient.refreshToken()
        advanceTimeBy(40)

        assertTrue(authClient.logout(ContextWrapper(null)).isSuccess)
        advanceUntilIdle()

        expectThat(rustClient.provider).isNull()
        assertTrue(authClient.authState.value is AuthState.Unauthenticated)
    }

    @Test
    fun `a token pushed during a refresh doesn't undo a later login`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        assertTrue(authClient.loginFromCache().isSuccess)
        advanceUntilIdle()

        // The second login is installed 30 ms after the refresh for the first one starts.
        val secondLogin = async { authClient.loginFromCache() }
        advanceTimeBy(20)
        rustClient.refreshToken()
        assertTrue(secondLogin.await().isSuccess)
        advanceUntilIdle()

        expectThat(rustClient.provider!!.fetchToken(forceRefresh = false)).isEqualTo("token 2")
    }

    @Test
    fun `tokens pushed by a replaced login are ignored`() = runTest {
        val authProvider = CallbackAuthProvider()
        val authClient = createAuthClient(ffiClient, authProvider)
        authProvider.nextUser = "alice"
        assertTrue(authClient.loginFromCache().isSuccess)
        assertTrue(authClient.logout(ContextWrapper(null)).isSuccess)
        authProvider.nextUser = "bob"
        assertTrue(authClient.loginFromCache().isSuccess)
        val bobsProvider = ffiClient.receivedAuthProvider

        // A refresh of Alice's token ends, and then another one says that her session is over.
        authProvider.callbacks[0]("alice's new token")
        authProvider.callbacks[0](null)
        advanceUntilIdle()

        assertSame(bobsProvider, ffiClient.receivedAuthProvider)
        expectThat(bobsProvider!!.fetchToken(forceRefresh = false)).isEqualTo("bob's token")
        expectThat(authClient.authState.value)
            .isA<AuthState.Authenticated<String>>()
            .get(AuthState.Authenticated<String>::userInfo)
            .isEqualTo("bob")
    }

    @Test
    fun `a login that fails with a null token signs out`() = runTest {
        val authProvider = CallbackAuthProvider()
        val authClient = createAuthClient(ffiClient, authProvider)
        authProvider.nextUser = "alice"
        assertTrue(authClient.loginFromCache().isSuccess)

        // The app calls loginFromCache again, e.g. when it returns to the foreground.
        authProvider.nextUser = null
        assertTrue(authClient.loginFromCache().isFailure)
        advanceUntilIdle()

        expectThat(ffiClient.receivedAuthProvider).isNull()
        assertTrue(authClient.authState.value is AuthState.Unauthenticated)
    }

    @Test
    fun `setting the callback doesn't wait for a running refresh`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        assertTrue(authClient.loginFromCache().isSuccess)
        advanceUntilIdle()
        rustClient.refreshToken()
        advanceTimeBy(20)

        // The Rust client's `setAuthCallback` calls this, and returns once it has a token.
        val token = async { rustClient.provider!!.fetchToken(forceRefresh = false) }
        runCurrent()
        assertTrue(token.isCompleted)
        expectThat(token.await()).isEqualTo("token 1")
    }

    @Test
    fun `a canceled login restores the previous auth state`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        val firstLogin = launch { authClient.loginFromCache() }
        advanceTimeBy(20)
        assertTrue(authClient.authState.value is AuthState.AuthLoading)
        firstLogin.cancel()
        advanceUntilIdle()
        assertTrue(authClient.authState.value is AuthState.Unauthenticated)

        assertTrue(authClient.loginFromCache().isSuccess)
        val secondLogin = launch { authClient.loginFromCache() }
        advanceTimeBy(20)
        secondLogin.cancel()
        advanceUntilIdle()
        assertTrue(authClient.authState.value is AuthState.Authenticated)
    }

    @Test
    fun `a login canceled after the provider has logged in still finishes`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        val login = launch { authClient.loginFromCache() }
        advanceTimeBy(55)
        assertTrue(rustClient.provider != null)
        login.cancel()
        advanceUntilIdle()
        assertTrue(authClient.authState.value is AuthState.Authenticated)
    }

    @Test
    fun `a logout canceled while the provider logs out still finishes`() = runTest {
        val rustClient = RefreshingFfiClient(this)
        val authClient = createAuthClient(rustClient, PushingAuthProvider())
        assertTrue(authClient.loginFromCache().isSuccess)
        advanceUntilIdle()

        val logout = launch { authClient.logout(ContextWrapper(null)) }
        advanceTimeBy(5)
        logout.cancel()
        advanceUntilIdle()

        expectThat(rustClient.provider).isNull()
        assertTrue(authClient.authState.value is AuthState.Unauthenticated)
    }
}

/**
 * Sets the auth callback like the Rust client: it drops a token refresh that is running, which makes
 * UniFFI cancel the refresh's coroutine, and returns once the query cache is saved, here after 10 ms.
 */
private class RefreshingFfiClient(
    private val scope: CoroutineScope,
    private val ffiClient: FakeFfiClient = FakeFfiClient()
) : MobileConvexClientInterface by ffiClient {
    private var refresh: Job? = null
    val provider get() = ffiClient.receivedAuthProvider

    /** Starts refreshing the token, as the Rust client does each time it reconnects. */
    fun refreshToken() {
        refresh = scope.launch { provider!!.fetchToken(forceRefresh = true) }
    }

    override suspend fun setAuthCallback(provider: AuthTokenProvider?) {
        ffiClient.setAuthCallback(provider)
        refresh?.cancel()
        delay(10)
    }
}

@Serializable
data class Foo(val bar: String)

private data object UnitTestCredentials

private class UnitTestAuthProvider : AuthProvider<UnitTestCredentials> {
    var fail = false

    override suspend fun login(
        context: Context,
        onIdToken: (String?) -> Unit
    ): Result<UnitTestCredentials> = loginFromCache(onIdToken)

    override suspend fun loginFromCache(
        onIdToken: (String?) -> Unit
    ): Result<UnitTestCredentials> = if (fail) {
        Result.failure(IllegalStateException("offline"))
    } else {
        Result.success(UnitTestCredentials)
    }

    override suspend fun logout(context: Context): Result<Void?> = Result.success(null)

    override fun extractIdToken(authResult: UnitTestCredentials): String = "token"
}

/**
 * Passes its new token to `onIdToken` in `loginFromCache`, 50 ms before it returns it. Its `logout`
 * takes 10 ms and can't be canceled, like one that waits for a callback with `suspendCoroutine`.
 */
private class PushingAuthProvider : AuthProvider<String> {
    private var logins = 0

    override suspend fun login(context: Context, onIdToken: (String?) -> Unit): Result<String> =
        loginFromCache(onIdToken)

    override suspend fun loginFromCache(onIdToken: (String?) -> Unit): Result<String> {
        logins += 1
        val token = "token $logins"
        onIdToken(token)
        delay(50)
        return Result.success(token)
    }

    override suspend fun logout(context: Context): Result<Void?> {
        withContext(NonCancellable) { delay(10) }
        return Result.success(null)
    }

    override fun extractIdToken(authResult: String): String = authResult
}

/**
 * Keeps the `onIdToken` callback of every login, so a test can call the callback of an earlier one.
 * Logs [nextUser] in, or fails and passes null to `onIdToken` if that is null.
 */
private class CallbackAuthProvider : AuthProvider<String> {
    val callbacks = mutableListOf<(String?) -> Unit>()
    var nextUser: String? = null

    override suspend fun login(context: Context, onIdToken: (String?) -> Unit): Result<String> =
        loginFromCache(onIdToken)

    override suspend fun loginFromCache(onIdToken: (String?) -> Unit): Result<String> {
        callbacks += onIdToken
        return nextUser?.let { Result.success(it) } ?: run {
            onIdToken(null)
            Result.failure(IllegalStateException("session revoked"))
        }
    }

    override suspend fun logout(context: Context): Result<Void?> = Result.success(null)

    override fun extractIdToken(authResult: String): String = "$authResult's token"
}

package dev.convex.android

import android.content.Context
import android.content.ContextWrapper
import dev.convex.android.testing.FakeFfiClient
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class ReplacedLoginTest {
    private val ffiClient = SlowFfiClient()
    private val authProvider = CallbackAuthProvider()

    private fun TestScope.createClient() =
        ConvexClientWithAuth("foo://bar", authProvider, coroutineScope = this) { _, _, _ -> ffiClient }

    private suspend fun ConvexClientWithAuth<String>.loginAs(user: String?): Result<String> {
        authProvider.nextUser = user
        return loginFromCache()
    }

    private suspend fun currentToken() = ffiClient.provider?.fetchToken(forceRefresh = false)

    @Test
    fun `a token pushed by a replaced login is ignored`() = runTest {
        val client = createClient()
        client.loginAs("alice")
        client.logout(ContextWrapper(null))
        client.loginAs("bob")

        authProvider.callbacks[0]("alice's new token")
        advanceUntilIdle()

        assertEquals("bob's token", currentToken())
        assertEquals(AuthState.Authenticated("bob"), client.authState.value)
    }

    @Test
    fun `a null token pushed by a replaced login doesn't sign out`() = runTest {
        val client = createClient()
        client.loginAs("alice")
        client.logout(ContextWrapper(null))
        client.loginAs("bob")

        authProvider.callbacks[0](null)
        advanceUntilIdle()

        assertEquals("bob's token", currentToken())
        assertEquals(AuthState.Authenticated("bob"), client.authState.value)
    }

    @Test
    fun `a token still being set when another user logs in doesn't replace them`() = runTest {
        val client = createClient()
        client.loginAs("alice")
        ffiClient.nextCallTakes = 100
        authProvider.callbacks[0]("alice's new token")
        runCurrent()

        client.loginAs("bob")
        advanceUntilIdle()

        assertEquals("bob's token", currentToken())
        assertEquals(AuthState.Authenticated("bob"), client.authState.value)
    }

    @Test
    fun `a token pushed by a later login that failed is applied`() = runTest {
        val client = createClient()
        client.loginAs("alice")
        assertTrue(client.loginAs(null).isFailure)

        authProvider.callbacks[1]("alice's new token")
        advanceUntilIdle()

        assertEquals("alice's new token", currentToken())
    }

    @Test
    fun `a logout doesn't wait for a token refresh`() = runTest {
        val client = createClient()
        client.loginAs("alice")
        authProvider.loginTakes = 1_000
        launch { ffiClient.provider?.fetchToken(forceRefresh = true) }
        runCurrent()
        authProvider.callbacks.last()("alice's new token")
        runCurrent()

        withTimeout(500) { client.logout(ContextWrapper(null)) }
        advanceUntilIdle()

        assertNull(ffiClient.provider)
        assertTrue(client.authState.value is AuthState.Unauthenticated)
    }
}

private class SlowFfiClient(
    private val ffiClient: FakeFfiClient = FakeFfiClient()
) : MobileConvexClientInterface by ffiClient {
    var nextCallTakes = 0L
    val provider get() = ffiClient.receivedAuthProvider

    override suspend fun setAuthCallback(provider: AuthTokenProvider?) {
        delay(nextCallTakes.also { nextCallTakes = 0 })
        ffiClient.setAuthCallback(provider)
    }
}

private class CallbackAuthProvider : AuthProvider<String> {
    val callbacks = mutableListOf<(String?) -> Unit>()
    var nextUser: String? = null
    var loginTakes = 0L

    override suspend fun login(context: Context, onIdToken: (String?) -> Unit) =
        loginFromCache(onIdToken)

    override suspend fun loginFromCache(onIdToken: (String?) -> Unit): Result<String> {
        callbacks += onIdToken
        delay(loginTakes)
        return nextUser?.let { Result.success(it) } ?: Result.failure(IllegalStateException())
    }

    override suspend fun logout(context: Context): Result<Void?> = Result.success(null)

    override fun extractIdToken(authResult: String) = "$authResult's token"
}

package dev.convex.android.testing

import dev.convex.android.AuthTokenProvider
import dev.convex.android.MobileConvexClientInterface
import dev.convex.android.MobileOptimisticUpdate
import dev.convex.android.NoPointer
import dev.convex.android.QuerySubscriber
import dev.convex.android.SubscriptionHandle
import dev.convex.android.toJsonElement
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

class FakeFfiClient : MobileConvexClientInterface {
    val subscriptions = mutableMapOf<CallKey, MutableList<QuerySubscriber>>()
    val actions = mutableMapOf<String, Map<String, String>>()
    val mutations = mutableMapOf<String, Map<String, String>>()
    var receivedAuthProvider: AuthTokenProvider? = null
    var nextSetAuthCallbackError: Exception? = null

    override suspend fun action(name: String, args: Map<String, String>): String {
        actions[name] = args
        return Json.encodeToString<Unit?>(null)
    }

    override suspend fun mutation(name: String, args: Map<String, String>): String {
        mutations[name] = args
        return Json.encodeToString<Unit?>(null)
    }

    val optimisticStore = FakeOptimisticLocalStore()

    /**
     * Runs [optimisticUpdate] on [optimisticStore], then records the mutation. Like the Rust client,
     * the mutation isn't sent if the update throws.
     */
    override suspend fun mutationWithOptimisticUpdate(
        name: String,
        args: Map<String, String>,
        optimisticUpdate: MobileOptimisticUpdate
    ): String {
        optimisticUpdate.apply(optimisticStore)
        return mutation(name, args)
    }

    override suspend fun query(name: String, args: Map<String, String>): String {
        TODO("Not yet implemented")
    }

    override suspend fun setAuth(token: String?) {
        receivedAuthProvider = null
    }

    override suspend fun setAuthCallback(provider: AuthTokenProvider?) {
        nextSetAuthCallbackError?.let { error ->
            nextSetAuthCallbackError = null
            throw error
        }
        receivedAuthProvider = provider
    }

    override suspend fun subscribe(
        name: String,
        args: Map<String, String>,
        subscriber: QuerySubscriber
    ): SubscriptionHandle {
        val subscriptionKey = CallKey(name, args)
        subscriptions.getOrPut(subscriptionKey, ::mutableListOf).add(subscriber)
        return object : SubscriptionHandle(NoPointer) {
            override fun cancel() {
                val subscribers = subscriptions[subscriptionKey] ?: return
                subscribers.remove(subscriber)
                if (subscribers.isEmpty()) {
                    subscriptions.remove(subscriptionKey)
                }
            }
        }
    }

    /**
     * @param cachedServerTs set to send [data] as a result restored from the query cache: when the
     * server last sent it, in nanoseconds since the Unix epoch
     */
    fun sendSubscriptionData(
        name: String,
        args: Map<String, Any?>,
        data: String,
        cachedServerTs: ULong? = null
    ) {
        subscriptions[CallKey(
            name, args.mapValues { it.value.toJsonElement().toString() })]
            .orEmpty().toList().forEach { it.onUpdate(data, cachedServerTs) }
    }

    /**
     * @param userChanged whether the query is loading again because the user signed out or someone
     * else signed in
     */
    fun sendSubscriptionLoading(
        name: String,
        args: Map<String, Any?>,
        userChanged: Boolean = false
    ) {
        subscriptions[CallKey(
            name, args.mapValues { it.value.toJsonElement().toString() })]
            .orEmpty().toList().forEach { it.onLoading(userChanged) }
    }

    fun sendSubscriptionError(
        name: String,
        args: Map<String, Any?>,
        errorMessage: String,
        errorData: String? = null
    ) {
        subscriptions[CallKey(
            name, args.mapValues { it.value.toJsonElement().toString() })]
            .orEmpty().toList().forEach { it.onError(errorMessage, errorData) }
    }

    fun hasSubscriptionFor(name: String, args: Map<String, Any?>) = subscriptions.contains(
        CallKey(
            name,
            args.mapValues { it.value.toJsonElement().toString() })
    )

    fun subscriptionCountFor(name: String, args: Map<String, Any?>): Int = subscriptions[
        CallKey(name, args.mapValues { it.value.toJsonElement().toString() })
    ]?.size ?: 0

    fun subscriptionRequestsFor(name: String): Iterable<CallKey> {
        return subscriptions.keys.filter { key -> key.name == name }
    }
}

data class CallKey(val name: String, val args: Map<String, String>)

package com.trainstar.synchro

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import okhttp3.Call
import okhttp3.Connection
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.SocketPolicy
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.CoroutineContext

class HttpClientTests {

    private lateinit var server: MockWebServer
    private lateinit var httpClient: HttpClient

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()

        val config = SynchroConfig(
            dbPath = "",
            serverURL = server.url("/").toString().trimEnd('/'),
            authProvider = { "test-token" },
            clientID = "test-device",
            appVersion = "1.0.0"
        )
        httpClient = HttpClient(config)
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun rebuildRequestsKeepRequiredNullCursorAndExactRetryBytes() = runTest {
        for (cursor in listOf(null, "rebuild-page-2")) {
            val request = RebuildRequest(
                clientID = "test-device",
                clientGeneration = 1,
                schema = SchemaRef(1, "a".repeat(64)),
                scope = "scope-one",
                rebuildID = "00000000-0000-4000-8000-000000000001",
                cursor = cursor,
                limit = 100,
            )
            val body = retryableRequestBody("/sync/rebuild") { httpClient.rebuild(request) }
            val encoded = Json.parseToJsonElement(body).jsonObject
            assertEquals(cursor?.let(::JsonPrimitive) ?: JsonNull, encoded["cursor"])
            val replay = retryableRequestBody("/sync/rebuild") { httpClient.rebuildWithBody(request, body) }
            assertEquals(body, replay)
        }
    }

    @Test
    fun connectRequestsKeepRequiredScopeCursorsAndOmitOptionalNulls() = runTest {
        val request = ConnectRequest(
            clientID = "test-device",
            platform = "android",
            appVersion = "1.0.0",
            protocolVersion = 3,
            schema = SchemaRef(1, "a".repeat(64)),
            scopeSetVersion = 1,
            knownScopes = mapOf(
                "fresh" to ScopeCursorRef(),
                "continued" to ScopeCursorRef("scope-cursor"),
            ),
        )
        val body = retryableRequestBody("/sync/connect") { httpClient.connect(request) }
        val encoded = Json.parseToJsonElement(body).jsonObject
        assertEquals(
            Json.parseToJsonElement("""{"fresh":{"cursor":null},"continued":{"cursor":"scope-cursor"}}"""),
            encoded["known_scopes"],
        )
        assertFalse(encoded.containsKey("client_generation"))
        assertFalse(encoded.containsKey("schema_reset"))
        assertFalse(encoded.containsKey("seed_receipts"))
        val replay = retryableRequestBody("/sync/connect") { httpClient.connectExact(request, body) }
        assertEquals(body, replay)
    }

    @Test
    fun pullRequestsKeepRequiredScopeCursorsAndExactRetryBytes() = runTest {
        val request = PullRequest(
            clientID = "test-device",
            clientGeneration = 1,
            schema = SchemaRef(1, "a".repeat(64)),
            scopeSetVersion = 1,
            scopes = mapOf(
                "fresh" to ScopeCursorRef(),
                "continued" to ScopeCursorRef("scope-cursor"),
            ),
            limit = 100,
        )
        val body = retryableRequestBody("/sync/pull") { httpClient.pull(request) }
        assertEquals(
            Json.parseToJsonElement("""{"fresh":{"cursor":null},"continued":{"cursor":"scope-cursor"}}"""),
            Json.parseToJsonElement(body).jsonObject["scopes"],
        )
        val replay = retryableRequestBody("/sync/pull") { httpClient.pullExact(request, body) }
        assertEquals(body, replay)
    }

    private suspend fun retryableRequestBody(path: String, send: suspend () -> Unit): String {
        server.enqueue(
            MockResponse().setResponseCode(503).setHeader("Retry-After", "1").setBody(RETRYABLE_503_ERROR_JSON),
        )
        val failure = runCatching { send() }.exceptionOrNull()
        assertTrue("Expected the authored retryable response", failure is RetryableError)
        val recorded = requireNotNull(server.takeRequest(5, TimeUnit.SECONDS))
        assertEquals(path, recorded.path)
        val body = recorded.body.readUtf8()
        assertEquals(body, (failure as RetryableError).workIdentity)
        return body
    }

    @Test
    fun testResponseBodyDisconnectWithoutDurableWorkIsNetworkError() = runTest {
        server.enqueue(
            MockResponse()
                .setBody("{" + "\"schema_version\":1,".repeat(2_000))
                .setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY),
        )

        try {
            httpClient.fetchSchema()
            fail("Expected retryable response-body disconnect")
        } catch (error: SynchroError.NetworkError) {
            assertNotNull(error.underlying)
        }
    }

    @Test
    fun testMalformedResponseBodyRemainsInvalidResponse() = runTest {
        server.enqueue(MockResponse().setBody("{"))

        assertThrows(SynchroError.InvalidResponse::class.java) {
            kotlinx.coroutines.runBlocking { httpClient.fetchSchema() }
        }
    }

    @Test
    fun testConnectRejectsNoncanonicalSuccessJson() = runTest {
        val responseBody = """
            {"server_time":"2026-03-20T18:22:11Z","protocol_version":3,"client_generation":4.0,"scope_set_version":13,"schema":{"version":8,"hash":"${"8".repeat(64)}","action":"none"},"scopes":{"add":[],"remove":[]},"scope_cursor_updates":{}}
        """.trimIndent()
        server.enqueue(MockResponse().setBody(responseBody).setResponseCode(200))

        val request = ConnectRequest(
            clientID = "test-device",
            platform = "android",
            appVersion = "1.0.0",
            protocolVersion = 3,
            schema = SchemaRef(version = 8, hash = "8".repeat(64)),
            scopeSetVersion = 13,
            knownScopes = emptyMap(),
        )
        try {
            httpClient.connect(request)
            fail("Expected invalid response")
        } catch (_: SynchroError.InvalidResponse) {
        }
    }

    @Test
    fun testSchemaMismatch422() = runTest {
        val currentHash = "b".repeat(64)
        val receivedHash = "a".repeat(64)
        val responseBody = """
            {
                "error": {
                    "code": "schema_mismatch",
                    "message": "client schema does not match server schema",
                    "retryable": false,
                    "current_schema": {"version": 2, "hash": "$currentHash"},
                    "received_schema": {"version": 1, "hash": "$receivedHash"}
                }
            }
        """.trimIndent()

        server.enqueue(MockResponse().setBody(responseBody).setResponseCode(422))

        val req = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "old"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100
        )
        try {
            httpClient.pull(req)
            fail("Expected schemaMismatch error")
        } catch (e: SynchroError.SchemaMismatch) {
            assertEquals(2L, e.serverVersion)
            assertEquals(currentHash, e.serverHash)
        }
    }

    @Test
    fun testSchemaMismatch422RejectsMissingSchemaReferences() = runTest {
        server.enqueue(
            MockResponse().setBody(
                """{"error":{"code":"schema_mismatch","message":"schema changed","retryable":false}}""",
            ).setResponseCode(422),
        )

        val request = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(1, "a".repeat(64)),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100,
        )
        assertThrows(SynchroError.InvalidResponse::class.java) {
            kotlinx.coroutines.runBlocking { httpClient.pull(request) }
        }
    }

    @Test
    fun testUpgradeRequired426() = runTest {
        server.enqueue(MockResponse().setBody("""{"error":"client upgrade required"}""").setResponseCode(426))

        val req = ConnectRequest(
            clientID = "test",
            platform = "android",
            appVersion = "0.1.0",
            protocolVersion = 3,
            schema = SchemaRef(version = 0, hash = ""),
            scopeSetVersion = 0,
            knownScopes = emptyMap()
        )
        try {
            httpClient.connect(req)
            fail("Expected upgradeRequired error")
        } catch (e: SynchroError.UpgradeRequired) {
            assertEquals("1.0.0", e.currentVersion)
        }
    }

    @Test
    fun testRetryAfter429() = runTest {
        server.enqueue(
            MockResponse()
                .setBody(RETRYABLE_429_ERROR_JSON)
                .setResponseCode(429)
                .setHeader("Retry-After", "10")
        )

        val req = PushRequest(
            clientID = "test",
            clientGeneration = 1,
            batchID = "batch-1",
            schema = SchemaRef(version = 1, hash = "abc"),
            mutations = emptyList()
        )
        try {
            httpClient.push(req)
            fail("Expected retryable error")
        } catch (e: RetryableError) {
            assertEquals(10.0, e.retryAfter!!, 0.01)
            assertTrue(e.underlying is SynchroError.ServerError)
            assertEquals(429, (e.underlying as SynchroError.ServerError).status)
            assertEquals(RetryOperation.PUSHING, e.interruptedOperation)
            assertEquals("batch-1", e.workIdentity)
            assertEquals(RetryClassification.HTTP_429, e.retryClassification)
        }
    }

    @Test
    fun testRetryAfter503() = runTest {
        server.enqueue(
            MockResponse()
                .setBody(RETRYABLE_503_ERROR_JSON)
                .setResponseCode(503)
                .setHeader("Retry-After", "5")
        )

        val req = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "abc"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100
        )
        try {
            httpClient.pull(req)
            fail("Expected retryable error")
        } catch (e: RetryableError) {
            assertEquals(5.0, e.retryAfter!!, 0.01)
            assertEquals(RetryOperation.PULLING, e.interruptedOperation)
            assertEquals(RetryClassification.HTTP_503, e.retryClassification)
            assertEquals(server.takeRequest().body.readUtf8(), e.workIdentity)
        }
    }

    @Test
    fun malformedRetryResponsesAreInvalidAndNeverRetryable() = runTest {
        val request = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "abc"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100,
        )
        val cases = listOf(
            MockResponse().setResponseCode(429).setHeader("Retry-After", "1").setBody(
                """{"error":{"code":"temporary_unavailable","message":"wrong code","retryable":true}}"""
            ),
            MockResponse().setResponseCode(429).setHeader("Retry-After", "1").setBody(
                """{"error":{"code":"retry_later","message":"not retryable","retryable":false}}"""
            ),
            MockResponse().setResponseCode(429).setBody(RETRYABLE_429_ERROR_JSON),
            MockResponse().setResponseCode(429).setHeader("Retry-After", "not-a-delay")
                .setBody(RETRYABLE_429_ERROR_JSON),
            MockResponse().setResponseCode(503).setHeader("Retry-After", "1").setBody(
                """{"error":{"code":"retry_later","message":"wrong code","retryable":true}}"""
            ),
            MockResponse().setResponseCode(503).setHeader("Retry-After", "1").setBody(
                """{"error":{"code":"capture_pending","message":"not retryable","retryable":false}}"""
            ),
            MockResponse().setResponseCode(503).setHeader("Retry-After", "1")
                .setBody("""{"error":"legacy error"}"""),
            MockResponse().setResponseCode(503).setBody(RETRYABLE_503_ERROR_JSON),
            MockResponse().setResponseCode(503).setHeader("Retry-After", "1").setBody(
                """{"error":{"code":"capture_pending","message":"unknown member","retryable":true,"extra":1}}"""
            ),
        )

        for (response in cases) {
            server.enqueue(response)
            val failure = runCatching { httpClient.pull(request) }.exceptionOrNull()
            assertTrue(failure is SynchroError.InvalidResponse)
            assertFalse(failure is RetryableError)
        }
    }

    @Test
    fun capturePending503WithRetryAfterIsRetryable() = runTest {
        server.enqueue(
            MockResponse()
                .setResponseCode(503)
                .setHeader("Retry-After", "1")
                .setBody(
                    """{"error":{"code":"capture_pending","message":"capture pending","retryable":true}}"""
                )
        )
        val request = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "abc"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100,
        )

        val failure = runCatching { httpClient.pull(request) }.exceptionOrNull()

        assertTrue(failure is RetryableError)
        assertEquals(RetryClassification.HTTP_503, (failure as RetryableError).retryClassification)
    }

    @Test
    fun testServerError500() = runTest {
        server.enqueue(MockResponse().setBody("""{"error":"internal server error"}""").setResponseCode(500))

        val req = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "abc"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100
        )
        try {
            httpClient.pull(req)
            fail("Expected serverError")
        } catch (e: SynchroError.ServerError) {
            assertEquals(500, e.status)
            assertEquals("internal server error", e.serverMessage)
        }
    }

    @Test
    fun rejectsIdempotencyConflictOutsidePush() = runTest {
        server.enqueue(
            MockResponse()
                .setResponseCode(409)
                .setBody("""{"error":{"code":"idempotency_conflict","message":"batch conflict","retryable":false}}"""),
        )
        val request = PullRequest(
            clientID = "test",
            clientGeneration = 1,
            schema = SchemaRef(version = 1, hash = "abc"),
            scopeSetVersion = 0,
            scopes = emptyMap(),
            limit = 100,
        )

        assertTrue(runCatching { httpClient.pull(request) }.exceptionOrNull() is SynchroError.InvalidResponse)
    }

    /**
     * K-11. OkHttp can deliver a response after the caller is canceled but before the caller
     * resumes. The canceled caller never reads that response, so the transport must close it.
     * The proof is the real OkHttp exchange: the call must end and release its connection.
     */
    @Test
    fun canceledCallerReleasesEveryDeliveredResponse() {
        for (cancellation in listOf("none", "before_response", "after_response")) {
            val released = AtomicInteger()
            val callFinished = CountDownLatch(1)
            val okHttp = OkHttpClient.Builder().eventListener(object : EventListener() {
                override fun connectionReleased(call: Call, connection: Connection) {
                    released.incrementAndGet()
                }

                override fun callEnd(call: Call) = callFinished.countDown()

                override fun callFailed(call: Call, ioe: IOException) = callFinished.countDown()
            }).build()
            val client = HttpClient(
                SynchroConfig(
                    dbPath = "",
                    serverURL = server.url("/").toString().trimEnd('/'),
                    authProvider = { "test-token" },
                    clientID = "test-device",
                    appVersion = "1.0.0",
                ),
                okHttp,
            )
            server.enqueue(
                if (cancellation == "before_response") {
                    MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)
                } else {
                    MockResponse().setResponseCode(500).setBody("""{"error":"held response"}""")
                },
            )
            // The caller runs only when this test runs its queued task. A delivered response
            // therefore waits here until the test decides whether to cancel the caller first.
            val callerTasks = LinkedBlockingQueue<Runnable>()
            val callerDispatcher = object : CoroutineDispatcher() {
                override fun dispatch(context: CoroutineContext, block: Runnable) = callerTasks.put(block)
            }
            fun nextCallerTask(): Runnable =
                requireNotNull(callerTasks.poll(5, TimeUnit.SECONDS)) { "$cancellation: the caller was not resumed" }
            var failure: Throwable? = null
            val caller = CoroutineScope(callerDispatcher).launch {
                failure = runCatching { client.fetchSchema() }.exceptionOrNull()
            }
            nextCallerTask().run()
            assertEquals("/sync/schema", server.takeRequest(5, TimeUnit.SECONDS)?.path)

            when (cancellation) {
                "none" -> nextCallerTask().run()
                "before_response" -> {
                    caller.cancel()
                    nextCallerTask().run()
                }
                "after_response" -> {
                    val deliveredResponse = nextCallerTask()
                    caller.cancel()
                    deliveredResponse.run()
                }
            }

            assertTrue("$cancellation: the caller must complete", caller.isCompleted)
            if (cancellation == "none") {
                assertEquals(500, (failure as SynchroError.ServerError).status)
            } else {
                assertTrue("$cancellation: $failure", failure is CancellationException)
            }
            assertTrue("$cancellation: the OkHttp call must end", callFinished.await(5, TimeUnit.SECONDS))
            assertEquals("$cancellation: the exchange must release its connection once", 1, released.get())
            val pool = okHttp.connectionPool
            assertEquals("$cancellation: no connection may stay allocated", 0, pool.connectionCount() - pool.idleConnectionCount())
            pool.evictAll()
            okHttp.dispatcher.executorService.shutdown()
        }
    }

    @Test
    fun testUpgradeRequired426ParsesStructuredVersions() = runTest {
        server.enqueue(
            MockResponse()
                .setBody(
                    """{"error":{"code":"upgrade_required","message":"client app version is below minimum supported version","retryable":false,"minimum_client_version":"2.5.0","received_client_version":"0.1.0"}}""",
                )
                .setResponseCode(426),
        )

        val req = ConnectRequest(
            clientID = "test",
            platform = "android",
            appVersion = "0.1.0",
            protocolVersion = 3,
            schema = SchemaRef(version = 0, hash = ""),
            scopeSetVersion = 0,
            knownScopes = emptyMap(),
        )
        try {
            httpClient.connect(req)
            fail("Expected upgradeRequired error")
        } catch (e: SynchroError.UpgradeRequired) {
            assertEquals("0.1.0", e.currentVersion)
            assertEquals("2.5.0", e.minimumVersion)
        }
    }

    @Test
    fun testConnectParsesServerCapabilitiesHeader() = runTest {
        val responseBody = """
            {"server_time":"2026-03-20T18:22:11Z","protocol_version":3,"client_generation":1,"scope_set_version":0,"schema":{"version":1,"hash":"${"a".repeat(64)}","action":"none"},"scopes":{"add":[],"remove":[]},"scope_cursor_updates":{}}
        """.trimIndent()
        server.enqueue(
            MockResponse()
                .setResponseCode(200)
                .setHeader("X-Synchro-Capabilities", "atomic_push, connect_attempt_id, empty_column_insert")
                .setBody(responseBody),
        )

        val request = ConnectRequest(
            clientID = "test-device",
            platform = "android",
            appVersion = "1.0.0",
            protocolVersion = 3,
            schema = SchemaRef(version = 1, hash = "a".repeat(64)),
            scopeSetVersion = 0,
            knownScopes = emptyMap(),
            attemptID = "00000000-0000-4000-8000-000000000001",
        )
        val requestJSON = httpClient.connectRequestJSON(request)
        val result = httpClient.connectExactWithCapabilities(request, requestJSON)
        assertEquals(
            setOf("atomic_push", "connect_attempt_id", "empty_column_insert"),
            result.serverCapabilities,
        )
        val recorded = requireNotNull(server.takeRequest(5, TimeUnit.SECONDS))
        assertEquals(
            JsonPrimitive("00000000-0000-4000-8000-000000000001"),
            Json.parseToJsonElement(recorded.body.readUtf8()).jsonObject["attempt_id"],
        )
    }

}

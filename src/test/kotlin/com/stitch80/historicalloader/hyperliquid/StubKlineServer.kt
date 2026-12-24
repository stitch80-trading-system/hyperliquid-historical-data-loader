package com.stitch80.historicalloader.hyperliquid

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * Local stand-in for the info endpoint. [handler] receives the 0-based index of the request
 * it is answering; every request body is recorded in [requests].
 */
class StubKlineServer(
    private val handler: (requestIndex: Int, exchange: HttpExchange) -> Unit,
) : AutoCloseable {

    val requests = CopyOnWriteArrayList<String>()
    private val requestsServed = AtomicInteger()

    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
        createContext("/info") { exchange ->
            requests += exchange.requestBody.readBytes().decodeToString()
            handler(requestsServed.getAndIncrement(), exchange)
        }
        start()
    }

    val baseUrl = "http://127.0.0.1:${server.address.port}"

    val requestCount: Int get() = requestsServed.get()

    override fun close() = server.stop(0)
}

fun HttpExchange.respond(status: Int, body: String = "", headers: Map<String, String> = emptyMap()) {
    responseHeaders.add("Content-Type", "application/json")
    headers.forEach { (name, value) -> responseHeaders.add(name, value) }
    val bytes = body.toByteArray()
    sendResponseHeaders(status, if (bytes.isEmpty()) -1 else bytes.size.toLong())
    responseBody.use { it.write(bytes) }
}

const val HOUR_MS = 3_600_000L

/** A candleSnapshot response holding one 1h candle per open time. */
fun klinesJson(vararg openTimes: Long): String = openTimes.joinToString(",", "[", "]") { openTime ->
    """{"t":$openTime,"T":${openTime + HOUR_MS - 1},"s":"TEST","i":"1h",""" +
        """"o":"100.0","h":"101.0","l":"99.0","c":"100.5","v":"10.0","n":5}"""
}

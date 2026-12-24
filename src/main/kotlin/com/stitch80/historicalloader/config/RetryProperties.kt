package com.stitch80.historicalloader.config

/** Retry settings for one REST request. */
data class RetryProperties(
    /** Total attempts, the first one included. */
    val maxAttempts: Int = 5,
    /** Wait before the second attempt; it doubles for each attempt after that. */
    val initialBackoffMs: Long = 1_000,
    /** Ceiling on the doubling. It does not limit `Retry-After`; see [maxRetryAfterMs]. */
    val maxBackoffMs: Long = 30_000,
    /** An attempt with no complete response after this long counts as failed. */
    val requestTimeoutMs: Long = 30_000,
    /** The longest `Retry-After` that is waited out; a server asking for more fails the request. */
    val maxRetryAfterMs: Long = 300_000,
) {
    init {
        require(maxAttempts >= 1) { "retry.max-attempts must be at least 1, was $maxAttempts" }
        require(initialBackoffMs >= 0) { "retry.initial-backoff-ms must not be negative, was $initialBackoffMs" }
        require(maxBackoffMs >= initialBackoffMs) {
            "retry.max-backoff-ms ($maxBackoffMs) must not be below retry.initial-backoff-ms ($initialBackoffMs)"
        }
        require(requestTimeoutMs > 0) { "retry.request-timeout-ms must be positive, was $requestTimeoutMs" }
        require(maxRetryAfterMs >= 0) { "retry.max-retry-after-ms must not be negative, was $maxRetryAfterMs" }
    }
}

package com.stitch80.historicalloader.config

import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class RetryPropertiesTest {

    private fun assertRejected(setting: String, create: () -> RetryProperties) {
        assertThatThrownBy { create() }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining(setting)
    }

    @Test
    fun `a value that cannot work is rejected, naming the setting`() {
        assertRejected("retry.max-attempts") { RetryProperties(maxAttempts = 0) }
        assertRejected("retry.request-timeout-ms") { RetryProperties(requestTimeoutMs = 0) }
        assertRejected("retry.initial-backoff-ms") { RetryProperties(initialBackoffMs = -1) }
        assertRejected("retry.max-backoff-ms") { RetryProperties(initialBackoffMs = 0, maxBackoffMs = -1) }
        assertRejected("retry.max-retry-after-ms") { RetryProperties(maxRetryAfterMs = -1) }
        assertRejected("retry.max-backoff-ms") { RetryProperties(initialBackoffMs = 2_000, maxBackoffMs = 1_000) }
    }
}

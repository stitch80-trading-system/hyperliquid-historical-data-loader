package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "job")
data class JobProperties(
    val progressLogInterval: Long,
)

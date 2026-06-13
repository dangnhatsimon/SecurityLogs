package org.example.job.model;

import java.io.Serializable;

/**
 * Immutable alert record emitted when a single source IP produces
 * ≥ 10 failed authentication events within one 2-minute session window.
 * Routed to: {@code alerts.{orgId}}
 */
public record BruteForceAlert(
        String orgId,
        String srcIp,
        long windowStart,
        long windowEnd,
        long failureCount,
        long alertTime
) implements Serializable {}

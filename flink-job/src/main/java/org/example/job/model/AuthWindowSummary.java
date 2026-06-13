package org.example.job.model;

import java.io.Serializable;
import java.util.Map;

/**
 * Immutable summary record emitted at the end of each 5-minute tumbling window.
 * Routed to: {@code metrics.auth.{orgId}}
 */
public record AuthWindowSummary(
        String orgId,
        long windowStart,
        long windowEnd,
        long totalCount,
        long successCount,
        long failureCount,
        Map<Integer, Long> countsByStatus
) implements Serializable {}

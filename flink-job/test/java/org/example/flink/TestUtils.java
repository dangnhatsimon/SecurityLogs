package org.example.job;

import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.example.job.model.AuthWindowSummary;
import org.example.job.model.BruteForceAlert;
import org.example.model.Authentication;
import org.example.model.Endpoint;
import org.example.model.Metadata;
import org.example.model.Product;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Shared test utilities: event factories and in-memory collecting sinks.
 */
public final class TestUtils {

    private TestUtils() {}

    // ── Event factory ─────────────────────────────────────────────────────────

    /**
     * Creates a minimal {@link Authentication} event suitable for stream tests.
     *
     * @param orgId     tenant identifier (stored in metadata.org_id)
     * @param srcIp     source IP (stored in src_endpoint.ip_address)
     * @param statusId  OCSF status (1 = Success, 2 = Failure)
     * @param eventTime epoch-millisecond event timestamp
     */
    public static Authentication event(String orgId, String srcIp, int statusId, long eventTime) {
        return Authentication.builder()
                .time(eventTime)
                .statusId(statusId)
                .srcEndpoint(Endpoint.ofIp(srcIp))
                .metadata(new Metadata(new Product("TestSource", "1.0"), orgId))
                .build();
    }

    /** Convenience: create a SUCCESS event. */
    public static Authentication success(String orgId, String srcIp, long eventTime) {
        return event(orgId, srcIp, 1, eventTime);
    }

    /** Convenience: create a FAILURE event. */
    public static Authentication failure(String orgId, String srcIp, long eventTime) {
        return event(orgId, srcIp, 2, eventTime);
    }

    // ── Thread-safe collecting sinks ──────────────────────────────────────────
    //
    // Each concrete subclass owns its own static list so that different output
    // streams within the same test can be inspected independently.
    // All lists are cleared together by calling clearAll() in @Before.

    /** Clear all sink lists. Call this in @Before to isolate test runs. */
    public static void clearAll() {
        SummarySink.values.clear();
        AlertSink.values.clear();
        DLQSink.values.clear();
    }

    /** @deprecated Use clearAll() to reset all sinks at once. */
    @Deprecated
    public static class CollectSink<T> implements SinkFunction<T> {
        protected static final List<Object> values =
                Collections.synchronizedList(new ArrayList<>());
        public static void clear() { values.clear(); }
        @Override
        @SuppressWarnings("unchecked")
        public void invoke(T value, Context context) { values.add(value); }
        @SuppressWarnings("unchecked")
        public static <T> List<T> getValues() { return (List<T>) new ArrayList<>(values); }
    }

    /** Sink for {@link AuthWindowSummary} records (tumbling window output). */
    public static class SummarySink implements SinkFunction<AuthWindowSummary> {
        static final List<AuthWindowSummary> values =
                Collections.synchronizedList(new ArrayList<>());
        @Override public void invoke(AuthWindowSummary v, Context ctx) { values.add(v); }
        public static List<AuthWindowSummary> getValues() { return new ArrayList<>(values); }
    }

    /** Sink for {@link BruteForceAlert} records (session window output). */
    public static class AlertSink implements SinkFunction<BruteForceAlert> {
        static final List<BruteForceAlert> values =
                Collections.synchronizedList(new ArrayList<>());
        @Override public void invoke(BruteForceAlert v, Context ctx) { values.add(v); }
        public static List<BruteForceAlert> getValues() { return new ArrayList<>(values); }
    }

    /** Sink for late / DLQ {@link Authentication} records. */
    public static class DLQSink implements SinkFunction<Authentication> {
        static final List<Authentication> values =
                Collections.synchronizedList(new ArrayList<>());
        @Override public void invoke(Authentication v, Context ctx) { values.add(v); }
        public static List<Authentication> getValues() { return new ArrayList<>(values); }
    }
}


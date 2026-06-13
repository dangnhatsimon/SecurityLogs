package org.example.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.example.job.model.AuthWindowSummary;
import org.example.model.Authentication;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

/**
 * Tests the 5-minute tumbling window aggregation path.
 *
 * <h3>Strategy</h3>
 * We use {@code StreamExecutionEnvironment.createLocalEnvironment()} at
 * parallelism-1 with {@code fromElements} as the source.  When the source
 * reaches end-of-stream, Flink emits a final watermark at {@code Long.MAX_VALUE},
 * which fires all open windows – so we never need a synthetic "high-timestamp"
 * trigger event.
 */
public class TumblingWindowTest {

    // All events sit inside one 5-minute window: [0, 300_000)
    // Epoch 0 is fine for testing purposes
    private static final String ORG_A  = "org-acme";
    private static final String ORG_B  = "org-beta";
    private static final String IP_1   = "10.0.0.1";
    private static final long   T0     = 0L;          // start of window
    private static final long   T1     = 60_000L;     // +1 min
    private static final long   T2     = 120_000L;    // +2 min
    private static final long   T3     = 180_000L;    // +3 min

    @Before
    public void clearSink() {
        TestUtils.clearAll();
    }

    // ── Test 1: Normal window emission with correct counts ────────────────────

    /**
     * Verifies that a single 5-minute window for one tenant emits exactly one
     * {@link AuthWindowSummary} with the expected success/failure counts.
     */
    @Test
    public void testNormalWindowEmission() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        // 4 successes + 2 failures in [0, 300_000) for ORG_A
        Authentication[] events = {
            TestUtils.success(ORG_A, IP_1, T0),
            TestUtils.success(ORG_A, IP_1, T1),
            TestUtils.success(ORG_A, IP_1, T2),
            TestUtils.success(ORG_A, IP_1, T3),
            TestUtils.failure(ORG_A, IP_1, T1),
            TestUtils.failure(ORG_A, IP_1, T2),
        };

        SingleOutputStreamOperator<AuthWindowSummary> resultStream =
                AuthStreamJob.buildTumblingWindowStream(timedSource(env, events));

        TestUtils.SummarySink sink = new TestUtils.SummarySink();
        resultStream.addSink(sink);

        env.execute("testNormalWindowEmission");

        List<AuthWindowSummary> results = TestUtils.SummarySink.getValues();
        assertEquals("Expected exactly one window summary", 1, results.size());

        AuthWindowSummary summary = results.get(0);
        assertEquals(ORG_A, summary.orgId());
        assertEquals(6L, summary.totalCount());
        assertEquals(4L, summary.successCount());
        assertEquals(2L, summary.failureCount());

        assertEquals(0L,       summary.windowStart());
        assertEquals(300_000L, summary.windowEnd());
    }

    // ── Test 2: Multiple tenants in the same stream ───────────────────────────

    /**
     * Verifies that events from different tenants are aggregated independently.
     * Each tenant must produce its own summary with no cross-contamination.
     */
    @Test
    public void testMultiTenantIsolation() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        Authentication[] events = {
            // ORG_A: 3 success, 0 failure
            TestUtils.success(ORG_A, IP_1, T0),
            TestUtils.success(ORG_A, IP_1, T1),
            TestUtils.success(ORG_A, IP_1, T2),
            // ORG_B: 1 success, 2 failures
            TestUtils.success(ORG_B, IP_1, T0),
            TestUtils.failure(ORG_B, IP_1, T1),
            TestUtils.failure(ORG_B, IP_1, T2),
        };

        SingleOutputStreamOperator<AuthWindowSummary> resultStream =
                AuthStreamJob.buildTumblingWindowStream(timedSource(env, events));

        resultStream.addSink(new TestUtils.SummarySink());
        env.execute("testMultiTenantIsolation");
        List<AuthWindowSummary> results = TestUtils.SummarySink.getValues();
        assertEquals("Expected one summary per tenant", 2, results.size());

        // Find summaries by orgId (order not guaranteed)
        AuthWindowSummary aResult = results.stream()
                .filter(s -> ORG_A.equals(s.orgId())).findFirst()
                .orElseThrow(() -> new AssertionError("No summary for " + ORG_A));
        AuthWindowSummary bResult = results.stream()
                .filter(s -> ORG_B.equals(s.orgId())).findFirst()
                .orElseThrow(() -> new AssertionError("No summary for " + ORG_B));

        assertEquals(3L, aResult.totalCount());
        assertEquals(3L, aResult.successCount());
        assertEquals(0L, aResult.failureCount());

        assertEquals(3L, bResult.totalCount());
        assertEquals(1L, bResult.successCount());
        assertEquals(2L, bResult.failureCount());
    }

    // ── Test 3: Events that span two windows ─────────────────────────────────

    /**
     * Verifies that events landing in different 5-minute windows produce
     * independent summaries (one per window per tenant).
     */
    @Test
    public void testEventsSplitAcrossTwoWindows() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        long T_WINDOW2 = 300_001L; // just inside [300_000, 600_000)

        Authentication[] events = {
            TestUtils.success(ORG_A, IP_1, T0),       // window 1
            TestUtils.success(ORG_A, IP_1, T_WINDOW2),// window 2
        };

        SingleOutputStreamOperator<AuthWindowSummary> resultStream =
                AuthStreamJob.buildTumblingWindowStream(timedSource(env, events));

        resultStream.addSink(new TestUtils.SummarySink());
        env.execute("testEventsSplitAcrossTwoWindows");
        List<AuthWindowSummary> results = TestUtils.SummarySink.getValues();
        assertEquals("Expected two window summaries", 2, results.size());

        // Each window should contain exactly 1 event
        for (AuthWindowSummary s : results) {
            assertEquals(1L, s.totalCount());
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /**
     * Wraps an array of events in a timed source using monotonous-timestamps
     * watermark strategy (watermark = maxTimestamp – 1).
     */
    private static org.apache.flink.streaming.api.datastream.DataStream<Authentication>
    timedSource(StreamExecutionEnvironment env, Authentication[] events) {
        return env
                .fromElements(events)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<Authentication>forMonotonousTimestamps()
                                .withTimestampAssigner((e, ts) -> e.time()));
    }
}


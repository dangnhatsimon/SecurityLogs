package org.example.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.example.job.model.BruteForceAlert;
import org.example.model.Authentication;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

/**
 * Tests the session-window brute-force detection branch.
 *
 * <h3>Session window mechanics in tests</h3>
 * Session windows close when the event-time watermark advances past
 * {@code sessionEnd + gap}.  With {@code forMonotonousTimestamps()}, inserting
 * an event at timestamp {@code T} advances the watermark to {@code T - 1}.
 * We therefore place a final "dummy" event at a time far enough in the future
 * to close all earlier sessions before the source terminates.
 *
 * <p>Alternatively (and equivalently), end-of-stream forces the watermark to
 * {@code Long.MAX_VALUE}, which also closes any open session.  Both approaches
 * work; we use the former for clarity.
 */
public class BruteForceDetectionTest {

    private static final String ORG   = "org-sec";
    private static final String IP_A  = "192.168.1.100";
    private static final String IP_B  = "192.168.1.200";

    // ── Session 1 events: 10 failures from IP_A within 2 minutes ─────────────
    // Timestamps at 0s, 10s, 20s … 90s – all within a 2-minute inactivity gap
    private static final long SESSION_START = 0L;
    private static final long STEP_MS       = 10_000L;   // 10 seconds between events
    private static final int  EVENT_COUNT   = 10;

    @Before
    public void clearSink() {
        TestUtils.clearAll();
    }

    // ── Test 1: Alert fires when ≥ 10 failures from the same IP ──────────────

    /**
     * A single session of exactly 10 failures from one IP must produce one alert
     * with the correct orgId, srcIp, and failureCount.
     */
    @Test
    public void testBruteForceAlertTrigger() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        Authentication[] events = new Authentication[EVENT_COUNT + 1];
        for (int i = 0; i < EVENT_COUNT; i++) {
            events[i] = TestUtils.failure(ORG, IP_A, SESSION_START + (long) i * STEP_MS);
        }
        // Final dummy event advances the watermark well past the session gap (2 min = 120_000 ms)
        // so the session closes before end-of-stream
        events[EVENT_COUNT] = TestUtils.success(ORG, IP_A,
                SESSION_START + EVENT_COUNT * STEP_MS + 200_000L); // +200 s

        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                AuthStreamJob.buildBruteForceStream(timedSource(env, events));

        TestUtils.AlertSink sink = new TestUtils.AlertSink();
        alertStream.addSink(sink);
        env.execute("testBruteForceAlertTrigger");
        List<BruteForceAlert> alerts = TestUtils.AlertSink.getValues();
        assertEquals("Expected exactly one brute-force alert", 1, alerts.size());

        BruteForceAlert alert = alerts.get(0);
        assertEquals(ORG,  alert.orgId());
        assertEquals(IP_A, alert.srcIp());
        assertEquals(10L,  alert.failureCount());
        assertTrue("Window start must be ≥ first event time",
                alert.windowStart() <= SESSION_START);
        assertTrue("Window end must be > last event time",
                alert.windowEnd() > SESSION_START + (EVENT_COUNT - 1) * STEP_MS);
    }

    // ── Test 2: No alert when fewer than 10 failures ──────────────────────────

    /**
     * A session with only 9 failures must NOT produce an alert.
     */
    @Test
    public void testNoAlertBelowThreshold() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        int subThreshold = 9;
        Authentication[] events = new Authentication[subThreshold + 1];
        for (int i = 0; i < subThreshold; i++) {
            events[i] = TestUtils.failure(ORG, IP_A, SESSION_START + (long) i * STEP_MS);
        }
        events[subThreshold] = TestUtils.success(ORG, IP_A,
                SESSION_START + subThreshold * STEP_MS + 200_000L);

        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                AuthStreamJob.buildBruteForceStream(timedSource(env, events));

        alertStream.addSink(new TestUtils.AlertSink());
        env.execute("testNoAlertBelowThreshold");
        List<BruteForceAlert> alerts = TestUtils.AlertSink.getValues();
        assertTrue("Should produce no alert for 9 failures", alerts.isEmpty());
    }

    // ── Test 3: Success events are ignored for brute-force detection ──────────

    /**
     * 10 successful logins from the same IP must NOT trigger a brute-force alert
     * (only failures count).
     */
    @Test
    public void testSuccessEventsIgnored() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        Authentication[] events = new Authentication[EVENT_COUNT + 1];
        for (int i = 0; i < EVENT_COUNT; i++) {
            events[i] = TestUtils.success(ORG, IP_A, SESSION_START + (long) i * STEP_MS);
        }
        events[EVENT_COUNT] = TestUtils.success(ORG, IP_A,
                SESSION_START + EVENT_COUNT * STEP_MS + 200_000L);

        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                AuthStreamJob.buildBruteForceStream(timedSource(env, events));

        alertStream.addSink(new TestUtils.AlertSink());
        env.execute("testSuccessEventsIgnored");
        List<BruteForceAlert> alerts = TestUtils.AlertSink.getValues();
        assertTrue("Success events must not trigger brute-force alerts", alerts.isEmpty());
    }

    // ── Test 4: Multi-tenant isolation ───────────────────────────────────────

    /**
     * 10 failures from IP_A under ORG and 10 failures from IP_A under a different
     * org must each produce their own independent alert.
     */
    @Test
    public void testMultiTenantIsolation() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        String orgOther = "org-other";
        Authentication[] events = new Authentication[EVENT_COUNT * 2 + 1];
        for (int i = 0; i < EVENT_COUNT; i++) {
            events[i]              = TestUtils.failure(ORG,      IP_A, SESSION_START + (long) i * STEP_MS);
            events[i + EVENT_COUNT] = TestUtils.failure(orgOther, IP_A, SESSION_START + (long) i * STEP_MS);
        }
        events[EVENT_COUNT * 2] = TestUtils.success(ORG, IP_A,
                SESSION_START + EVENT_COUNT * STEP_MS + 200_000L);

        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                AuthStreamJob.buildBruteForceStream(timedSource(env, events));

        alertStream.addSink(new TestUtils.AlertSink());
        env.execute("testMultiTenantIsolation");
        List<BruteForceAlert> alerts = TestUtils.AlertSink.getValues();
        assertEquals("Expected one alert per tenant", 2, alerts.size());

        long orgCount   = alerts.stream().filter(a -> ORG.equals(a.orgId())).count();
        long otherCount = alerts.stream().filter(a -> orgOther.equals(a.orgId())).count();
        assertEquals(1L, orgCount);
        assertEquals(1L, otherCount);
    }

    // ── Test 5: Two different IPs within same tenant ───────────────────────────

    /**
     * 10 failures from IP_A and 10 failures from IP_B (same tenant) must each
     * produce a separate alert – they have different composite keys.
     */
    @Test
    public void testTwoIpsProduceTwoAlerts() throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(1);

        Authentication[] events = new Authentication[EVENT_COUNT * 2 + 1];
        for (int i = 0; i < EVENT_COUNT; i++) {
            events[i]              = TestUtils.failure(ORG, IP_A, SESSION_START + (long) i * STEP_MS);
            events[i + EVENT_COUNT] = TestUtils.failure(ORG, IP_B, SESSION_START + (long) i * STEP_MS);
        }
        events[EVENT_COUNT * 2] = TestUtils.success(ORG, IP_A,
                SESSION_START + EVENT_COUNT * STEP_MS + 200_000L);

        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                AuthStreamJob.buildBruteForceStream(timedSource(env, events));

        alertStream.addSink(new TestUtils.AlertSink());
        env.execute("testTwoIpsProduceTwoAlerts");
        List<BruteForceAlert> alerts = TestUtils.AlertSink.getValues();
        assertEquals("Expected one alert per attacking IP", 2, alerts.size());
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static DataStream<Authentication> timedSource(
            StreamExecutionEnvironment env, Authentication[] events) {
        return env
                .fromElements(events)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<Authentication>forMonotonousTimestamps()
                                .withTimestampAssigner((e, ts) -> e.time()));
    }
}


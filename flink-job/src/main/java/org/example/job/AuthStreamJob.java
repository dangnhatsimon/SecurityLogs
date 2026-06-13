package org.example.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;
import org.example.job.functions.BruteForceDetectionFunction;
import org.example.job.functions.TumblingWindowProcessFunction;
import org.example.job.model.AuthWindowSummary;
import org.example.job.model.BruteForceAlert;
import org.example.job.sinks.AuthWindowSummarySink;
import org.example.job.sinks.BruteForceAlertSink;
import org.example.job.sinks.DLQSink;
import org.example.model.Authentication;

import java.time.Duration;

/**
 * Flink streaming job that consumes OCSF-normalized authentication events
 * from Kafka and applies two independent processing branches:
 *
 * <pre>
 *  Kafka source  ──► assignTimestamps
 *                         │
 *          ┌──────────────┴──────────────────┐
 *          │                                 │
 *   keyBy(org_id)                  filter(failure)
 *   5-min tumbling window          keyBy(org_id|src_ip)
 *   allowedLateness=30s            2-min session window
 *   sideOutput → DLQ               allowedLateness=30s
 *          │                       sideOutput → DLQ
 *   AuthWindowSummary              BruteForceAlert(≥10)
 *   → metrics.auth.{org}          → alerts.{org}
 *                                         │
 *          └────────── union ─────────────┘
 *                       │
 *                  dlq.normalized.{org}
 * </pre>
 *
 * <h2>Allowed-Lateness Semantics</h2>
 * <ul>
 *   <li><b>Tumbling window:</b> Late events within 30 s of the window-end watermark
 *       cause the window to re-fire (the {@link TumblingWindowProcessFunction} is
 *       called again with the complete updated set of events).  Consumers of
 *       {@code metrics.auth.*} should upsert on (orgId, windowStart, windowEnd).
 *   <li><b>Session window:</b> Late events within 30 s may extend a session or
 *       trigger re-evaluation.  They will NOT merge two already-closed sessions
 *       (Flink limitation – see {@link BruteForceDetectionFunction} for details).
 *   <li><b>Beyond lateness:</b> Events that arrive more than 30 s after the window
 *       has fired are collected via the shared {@link #LATE_EVENTS_TAG} and written
 *       to {@code dlq.normalized.{orgId}}.
 * </ul>
 *
 * <h2>Local / test execution</h2>
 * The {@link #buildTopology} helper accepts any {@link DataStream} of
 * {@link Authentication} events – pass an in-memory source for unit tests,
 * or the Kafka source for production.  The sinks are swappable too; see the
 * stubbed implementations in {@code org.example.job.sinks}.
 */
public class AuthStreamJob {

    // ── Shared side-output tag for events beyond the lateness bound ───────────

    /**
     * Single {@link OutputTag} reused by <em>both</em> window operators so that
     * late events can be unioned into a single DLQ stream regardless of origin.
     */
    public static final OutputTag<Authentication> LATE_EVENTS_TAG =
            new OutputTag<Authentication>("late-events-dlq") {};

    // ── Window / lateness constants ───────────────────────────────────────────

    /** Tumbling window size: 5 minutes. */
    public static final Time TUMBLING_WINDOW_SIZE = Time.minutes(5);

    /** Session window inactivity gap: 2 minutes. */
    public static final Time SESSION_GAP = Time.minutes(2);

    /** Allowed lateness applied to both window operators: 30 seconds. */
    public static final Time ALLOWED_LATENESS = Time.seconds(30);

    /** Brute-force threshold: raise alert when failures in one session ≥ this value. */
    public static final int BRUTE_FORCE_THRESHOLD = BruteForceDetectionFunction.THRESHOLD;

    // ── Entry point ───────────────────────────────────────────────────────────

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        /*
         * ── Source ────────────────────────────────────────────────────────────
         *
         * Production: replace fromElements below with a real KafkaSource, e.g.:
         *
         *   KafkaSource<Authentication> kafkaSource = KafkaSource
         *       .<Authentication>builder()
         *       .setBootstrapServers("kafka:9092")
         *       .setTopics("logs.normalized.*")
         *       .setGroupId("flink-auth-processor")
         *       .setValueOnlyDeserializer(new AuthEventDeserializer())
         *       .build();
         *
         *   DataStream<Authentication> raw = env.fromSource(
         *       kafkaSource,
         *       WatermarkStrategy.noWatermarks(),
         *       "Kafka Normalized Events");
         */
        DataStream<Authentication> raw = env.fromElements(
                /* replace with real source */ Authentication.builder().build());

        buildTopology(raw,
                new AuthWindowSummarySink(),
                new BruteForceAlertSink(),
                new DLQSink());

        env.execute("Security Logs – Auth Stream Processing");
    }

    // ── Topology builder (testable entry point) ───────────────────────────────

    /**
     * Builds the complete job topology and attaches the supplied sinks.
     * The caller is responsible for calling {@code env.execute()} afterwards.
     *
     * @param rawStream      Un-timestamped {@link Authentication} events
     * @param summarySink    Sink for tumbling-window summaries  → metrics.auth.*
     * @param alertSink      Sink for brute-force alerts         → alerts.*
     * @param dlqSink        Sink for late / beyond-lateness events → dlq.normalized.*
     */
    public static void buildTopology(
            DataStream<Authentication> rawStream,
            SinkFunction<AuthWindowSummary> summarySink,
            SinkFunction<BruteForceAlert> alertSink,
            SinkFunction<Authentication> dlqSink) {

        // ── 1. Assign event-time timestamps and watermarks ─────────────────────
        DataStream<Authentication> timedStream = rawStream
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<Authentication>forBoundedOutOfOrderness(
                                        Duration.ofSeconds(30))
                                .withTimestampAssigner(
                                        (event, prevTimestamp) -> event.time())
                );

        // ── 2. Branch A: 5-minute tumbling window ──────────────────────────────
        SingleOutputStreamOperator<AuthWindowSummary> windowedStream =
                buildTumblingWindowStream(timedStream);

        // ── 3. Branch B: 2-minute session window for brute-force detection ──────
        SingleOutputStreamOperator<BruteForceAlert> alertStream =
                buildBruteForceStream(timedStream);

        // ── 4. Merge late-event side outputs from both branches ─────────────────
        DataStream<Authentication> lateEvents =
                windowedStream.getSideOutput(LATE_EVENTS_TAG)
                              .union(alertStream.getSideOutput(LATE_EVENTS_TAG));

        // ── 5. Attach sinks ────────────────────────────────────────────────────
        windowedStream.addSink(summarySink).name("metrics.auth sink");
        alertStream.addSink(alertSink).name("alerts sink");
        lateEvents.addSink(dlqSink).name("dlq.normalized sink");
    }

    // ── Stream builders (also used directly in tests) ─────────────────────────

    /**
     * Builds the tumbling-window aggregation branch.
     *
     * <pre>
     *   timedStream
     *     .keyBy(org_id)
     *     .window(TumblingEventTimeWindows.of(5 min))
     *     .allowedLateness(30 s)
     *     .sideOutputLateData(LATE_EVENTS_TAG)
     *     .process(TumblingWindowProcessFunction)
     * </pre>
     *
     * @param timedStream stream with timestamps and watermarks already assigned
     * @return stream of per-window summaries, with LATE_EVENTS_TAG side output
     */
    public static SingleOutputStreamOperator<AuthWindowSummary> buildTumblingWindowStream(
            DataStream<Authentication> timedStream) {

        return timedStream
                .keyBy(auth -> safeOrgId(auth))
                .window(TumblingEventTimeWindows.of(TUMBLING_WINDOW_SIZE))
                .allowedLateness(ALLOWED_LATENESS)
                .sideOutputLateData(LATE_EVENTS_TAG)
                .process(new TumblingWindowProcessFunction())
                .name("5-min tumbling window (per org_id)");
    }

    /**
     * Builds the session-window brute-force detection branch.
     *
     * <pre>
     *   timedStream
     *     .filter(status_id == 2)                         // failures only
     *     .keyBy(org_id + "|" + src_ip)
     *     .window(EventTimeSessionWindows.withGap(2 min))
     *     .allowedLateness(30 s)
     *     .sideOutputLateData(LATE_EVENTS_TAG)
     *     .process(BruteForceDetectionFunction)           // emits if ≥ 10
     * </pre>
     *
     * @param timedStream stream with timestamps and watermarks already assigned
     * @return alert stream with LATE_EVENTS_TAG side output
     */
    public static SingleOutputStreamOperator<BruteForceAlert> buildBruteForceStream(
            DataStream<Authentication> timedStream) {

        return timedStream
                // Only track FAILED authentication attempts for brute-force detection
                .filter(auth -> auth.status_id() == 2)
                .name("filter: failures only")

                // Composite key: org_id + "|" + src_ip
                // "|" is safe as a separator since IP addresses never contain it
                .keyBy(auth -> safeOrgId(auth) + "|" + safeSrcIp(auth))

                .window(EventTimeSessionWindows.withGap(SESSION_GAP))
                .allowedLateness(ALLOWED_LATENESS)
                .sideOutputLateData(LATE_EVENTS_TAG)
                .process(new BruteForceDetectionFunction())
                .name("2-min session window brute-force detector");
    }

    // ── Null-safe helpers ─────────────────────────────────────────────────────

    static String safeOrgId(Authentication auth) {
        if (auth.metadata() == null) return "unknown";
        String id = auth.metadata().org_id();
        return id != null ? id : "unknown";
    }

    static String safeSrcIp(Authentication auth) {
        if (auth.src_endpoint() == null) return "unknown";
        String ip = auth.src_endpoint().ip_address();
        return ip != null ? ip : "unknown";
    }
}


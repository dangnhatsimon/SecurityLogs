package org.example.job.sinks;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.example.job.model.AuthWindowSummary;

/**
 * Stubbed sink for windowed authentication summaries.
 *
 * <p>Production replacement: swap this for a {@code KafkaSink} that writes to
 * the topic {@code metrics.auth.{orgId}}, using {@code orgId} as the routing key.
 *
 * <pre>{@code
 * KafkaSink.<AuthWindowSummary>builder()
 *     .setBootstrapServers(brokers)
 *     .setRecordSerializer(new AuthWindowSummarySerializer())  // routes to metrics.auth.{orgId}
 *     .build();
 * }</pre>
 */
public class AuthWindowSummarySink implements SinkFunction<AuthWindowSummary> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public void invoke(AuthWindowSummary value, Context context) throws Exception {
        // In production this would be a KafkaSink.
        // Topic: metrics.auth.{value.orgId()}
        System.out.printf("[SINK metrics.auth.%s] %s%n",
                value.orgId(),
                MAPPER.writeValueAsString(value));
    }
}


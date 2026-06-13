package org.example.job.sinks;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.example.job.model.BruteForceAlert;

/**
 * Stubbed sink for brute-force alert records.
 *
 * <p>Production replacement: swap for a {@code KafkaSink} routing to
 * {@code alerts.{orgId}}.
 */
public class BruteForceAlertSink implements SinkFunction<BruteForceAlert> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public void invoke(BruteForceAlert value, Context context) throws Exception {
        // Topic: alerts.{value.orgId()}
        System.out.printf("[SINK alerts.%s] %s%n",
                value.orgId(),
                MAPPER.writeValueAsString(value));
    }
}


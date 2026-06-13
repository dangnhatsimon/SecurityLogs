package org.example.job.sinks;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.example.model.Authentication;

/**
 * Stubbed dead-letter queue sink for events that arrive beyond the
 * allowed-lateness bound of either window operator.
 *
 * <p>Production replacement: swap for a {@code KafkaSink} routing to
 * {@code dlq.normalized.{orgId}}.
 *
 * <p>The DLQ topic is per-tenant so that the security team for each org
 * can investigate their own late/unparseable events without cross-tenant leakage.
 */
public class DLQSink implements SinkFunction<Authentication> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public void invoke(Authentication value, Context context) throws Exception {
        String orgId = (value.metadata() != null) ? value.metadata().org_id() : "unknown";
        // Topic: dlq.normalized.{orgId}
        System.out.printf("[SINK dlq.normalized.%s] late_event=%s%n",
                orgId,
                MAPPER.writeValueAsString(value));
    }
}


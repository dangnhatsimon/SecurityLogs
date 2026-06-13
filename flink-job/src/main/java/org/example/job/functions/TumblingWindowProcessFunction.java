package org.example.job.functions;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.example.job.model.AuthWindowSummary;
import org.example.model.Authentication;

import java.util.HashMap;
import java.util.Map;

/**
 * ProcessWindowFunction for the 5-minute tumbling window.
 * Key: org_id  |  Window: TumblingEventTimeWindows.of(5 min)
 */
public class TumblingWindowProcessFunction
        extends ProcessWindowFunction<Authentication, AuthWindowSummary, String, TimeWindow> {

    @Override
    public void process(
            String orgId,
            Context context,
            Iterable<Authentication> elements,
            Collector<AuthWindowSummary> out) {

        Map<Integer, Long> countsByStatus = new HashMap<>();
        long total = 0L;

        for (Authentication auth : elements) {
            // record accessor: auth.status_id()
            countsByStatus.merge(auth.status_id(), 1L, Long::sum);
            total++;
        }

        out.collect(new AuthWindowSummary(
                orgId,
                context.window().getStart(),
                context.window().getEnd(),
                total,
                countsByStatus.getOrDefault(1, 0L),  // success
                countsByStatus.getOrDefault(2, 0L),  // failure
                countsByStatus
        ));
    }
}


package org.example.job.functions;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.example.job.model.BruteForceAlert;
import org.example.model.Authentication;

import java.util.stream.StreamSupport;

/**
 * ProcessWindowFunction for the 2-minute event-time session window.
 * Key: "{org_id}|{src_ip}"  |  Input: pre-filtered failures (status_id == 2)
 * Emits {@link BruteForceAlert} when failureCount ≥ {@value THRESHOLD}.
 *
 * <h2>Late-event handling for session windows</h2>
 * See class-level Javadoc on the previous version for full explanation of the
 * three cases (normal extension, bridging limitation, beyond-lateness DLQ routing).
 */
public class BruteForceDetectionFunction
        extends ProcessWindowFunction<Authentication, BruteForceAlert, String, TimeWindow> {

    public static final int THRESHOLD = 10;

    @Override
    public void process(
            String compositeKey,
            Context context,
            Iterable<Authentication> elements,
            Collector<BruteForceAlert> out) {

        long failureCount = StreamSupport
                .stream(elements.spliterator(), false)
                .filter(a -> a.status_id() == 2)   // record accessor
                .count();

        if (failureCount < THRESHOLD) return;

        String[] parts = compositeKey.split("\\|", 2);
        String orgId = parts.length > 0 ? parts[0] : "unknown";
        String srcIp = parts.length > 1 ? parts[1] : "unknown";

        out.collect(new BruteForceAlert(
                orgId,
                srcIp,
                context.window().getStart(),
                context.window().getEnd(),
                failureCount,
                System.currentTimeMillis()
        ));
    }
}

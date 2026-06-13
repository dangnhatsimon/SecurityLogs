package org.example.model;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * OCSF Authentication event (class_uid = 3002).
 *
 * <p>Immutable record. Use {@link #builder()} to construct incrementally —
 * the normalizers accumulate fields and call {@code build()} at the end.
 *
 * <p>The {@code unmapped} component is stored as an unmodifiable view of a
 * defensive copy, so it is safe to share across threads.
 *
 * <p>Implements {@link Serializable} so Flink's Kryo serializer can handle it
 * when the POJO type system cannot (records have no no-arg constructor).
 */
public record Authentication(
        int     activity_id,
        int     category_uid,
        int     class_uid,
        long    time,
        int     status_id,
        int     severity_id,
        Endpoint src_endpoint,
        Endpoint dst_endpoint,
        User    user,
        User    auth_user,
        Metadata metadata,
        Map<String, Object> unmapped
) implements Serializable {

    // Compact constructor – defensive copy of the mutable map
    public Authentication {
        unmapped = unmapped != null
                ? Collections.unmodifiableMap(new HashMap<>(unmapped))
                : Map.of();
    }

    // ── Builder ──────────────────────────��───────────────────────────────────

    public static Builder builder() { return new Builder(); }

    /**
     * Fluent mutable builder for {@link Authentication}.
     * Pre-populates OCSF defaults (activity_id=1, category_uid=3, class_uid=3002,
     * severity_id=1) so callers only need to set the fields that vary.
     */
    public static final class Builder {
        private int     activity_id  = 1;
        private int     category_uid = 3;    // IAM
        private int     class_uid    = 3002; // Authentication
        private long    time         = 0L;
        private int     status_id    = 0;
        private int     severity_id  = 1;    // Info
        private Endpoint src_endpoint;
        private Endpoint dst_endpoint;
        private User    user;
        private User    auth_user;
        private Metadata metadata;
        private final Map<String, Object> unmapped = new HashMap<>();

        public Builder activityId(int v)       { activity_id  = v; return this; }
        public Builder time(long v)            { time         = v; return this; }
        public Builder statusId(int v)         { status_id    = v; return this; }
        public Builder severityId(int v)       { severity_id  = v; return this; }
        public Builder srcEndpoint(Endpoint v) { src_endpoint = v; return this; }
        public Builder dstEndpoint(Endpoint v) { dst_endpoint = v; return this; }
        public Builder user(User v)            { user         = v; return this; }
        public Builder authUser(User v)        { auth_user    = v; return this; }
        public Builder metadata(Metadata v)    { metadata     = v; return this; }

        /** Add a single source-specific field that has no OCSF equivalent. */
        public Builder unmappedField(String key, Object value) {
            unmapped.put(key, value);
            return this;
        }

        public Authentication build() {
            return new Authentication(
                    activity_id, category_uid, class_uid, time,
                    status_id, severity_id,
                    src_endpoint, dst_endpoint, user, auth_user,
                    metadata, unmapped);
        }
    }
}

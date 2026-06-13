package org.example.job.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.example.model.Authentication;

import java.io.IOException;

/**
 * Jackson-based Kafka deserialization schema that converts raw JSON bytes from
 * the {@code logs.normalized.{org_id}} topic into {@link Authentication} objects.
 *
 * <p>If a message cannot be parsed it throws an {@link IOException}, which
 * causes Flink to route the message to the dead-letter side output via the
 * upstream error-handling logic in {@code AuthStreamJob}.
 */
public class AuthEventDeserializer implements DeserializationSchema<Authentication> {

    /** Reuse a single ObjectMapper instance – it is thread-safe after configuration. */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Authentication deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            throw new IOException("Received null or empty Kafka message");
        }
        return MAPPER.readValue(message, Authentication.class);
    }

    /**
     * Flink calls this to decide whether to stop consuming after
     * deserializing a record.  Always {@code false} – never end early.
     */
    @Override
    public boolean isEndOfStream(Authentication nextElement) {
        return false;
    }

    @Override
    public TypeInformation<Authentication> getProducedType() {
        return TypeInformation.of(Authentication.class);
    }
}


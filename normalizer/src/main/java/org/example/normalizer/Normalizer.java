package org.example.normalizer;

import org.example.model.Authentication;

/**
 * Interface for normalizing raw security events to OCSF format.
 * Implementations handle source-specific event formats.
 */
public interface Normalizer {
    /**
     * Normalizes a raw JSON event string to OCSF Authentication format.
     *
     * @param rawJson The raw JSON event from the source system
     * @param org_id The organization ID for multi-tenancy
     * @return Normalized Authentication OCSF event
     * @throws NormalizationException if the event cannot be parsed or normalized
     */
    Authentication normalize(String rawJson, String org_id) throws NormalizationException;

    /**
     * Gets the source type identifier for this normalizer.
     * @return Source type (e.g., "wazuh", "cloudtrail")
     */
    String getSourceType();
}


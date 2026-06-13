package org.example.model;

import java.io.Serializable;

/**
 * OCSF event metadata – product info + tenant identifier.
 */
public record Metadata(Product product, String org_id, long version) implements Serializable {

    /** Convenience constructor defaulting schema version to 1. */
    public Metadata(Product product, String org_id) {
        this(product, org_id, 1L);
    }
}

package org.example.model;

import java.io.Serializable;

/**
 * User identity in OCSF.
 * Immutable value type.
 */
public record User(String name, String type, String uid) implements Serializable {

    /** Convenience for name-only identities (e.g. Wazuh srcuser / dstuser). */
    public static User ofName(String name) {
        return new User(name, null, null);
    }
}

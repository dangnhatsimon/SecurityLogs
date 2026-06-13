package org.example.model;

import java.io.Serializable;

/**
 * Network endpoint (source or destination) in OCSF.
 * Immutable value type – use the static factory helpers when only one field is known.
 */
public record Endpoint(String ip_address, String hostname) implements Serializable {

    /** Endpoint where only the IP is known (e.g. Wazuh srcip). */
    public static Endpoint ofIp(String ip) {
        return new Endpoint(ip, null);
    }

    /** Endpoint where only the hostname is known (e.g. Wazuh agent.name). */
    public static Endpoint ofHostname(String hostname) {
        return new Endpoint(null, hostname);
    }
}

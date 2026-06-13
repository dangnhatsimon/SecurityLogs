package org.example.normalizer;

import org.example.model.*;
import org.junit.Test;

import static org.junit.Assert.*;

/**
 * Unit tests for WazuhNormalizer.
 */
public class WazuhNormalizerTest {
    private static final WazuhNormalizer normalizer = new WazuhNormalizer();
    private static final String ORG_ID = "org123";

    @Test
    public void testSuccessfulNormalization() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"timestamp\": \"2026-04-10T14:32:01.000Z\",\n" +
                "  \"agent\": { \"id\": \"001\", \"name\": \"web-srv-01\" },\n" +
                "  \"rule\": { \"id\": \"5715\", \"level\": 5, \"description\": \"sshd: authentication success\" },\n" +
                "  \"data\": {\n" +
                "    \"srcip\": \"10.0.1.42\",\n" +
                "    \"srcuser\": \"jdoe\",\n" +
                "    \"dstuser\": \"root\",\n" +
                "    \"result\": \"success\"\n" +
                "  },\n" +
                "  \"location\": \"/var/log/auth.log\",\n" +
                "  \"decoder\": { \"name\": \"sshd\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        // Verify OCSF structure
        assertEquals(3002, auth.getClass_uid());
        assertEquals(3, auth.getCategory_uid());
        assertEquals(1, auth.getActivity_id());

        // Verify status mapping (success -> 1)
        assertEquals(1, auth.getStatus_id());
        assertEquals(1, auth.getSeverity_id()); // Info for success

        // Verify source endpoint
        assertNotNull(auth.getSrc_endpoint());
        assertEquals("10.0.1.42", auth.getSrc_endpoint().getIp_address());

        // Verify destination endpoint
        assertNotNull(auth.getDst_endpoint());
        assertEquals("web-srv-01", auth.getDst_endpoint().getHostname());

        // Verify users
        assertNotNull(auth.getAuth_user());
        assertEquals("jdoe", auth.getAuth_user().getName());
        assertNotNull(auth.getUser());
        assertEquals("root", auth.getUser().getName());

        // Verify metadata
        assertNotNull(auth.getMetadata());
        assertEquals(ORG_ID, auth.getMetadata().getOrg_id());
        assertEquals("Wazuh", auth.getMetadata().getProduct().getName());

        // Verify timestamp
        assertTrue(auth.getTime() > 0);
    }

    @Test
    public void testFailedAuthenticationStatus() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"timestamp\": \"2026-04-10T14:32:01.000Z\",\n" +
                "  \"agent\": { \"id\": \"001\", \"name\": \"web-srv-01\" },\n" +
                "  \"rule\": { \"id\": \"5716\", \"level\": 10, \"description\": \"sshd: authentication failed\" },\n" +
                "  \"data\": {\n" +
                "    \"srcip\": \"10.0.1.99\",\n" +
                "    \"srcuser\": \"baduser\",\n" +
                "    \"dstuser\": \"admin\",\n" +
                "    \"result\": \"fail\"\n" +
                "  },\n" +
                "  \"location\": \"/var/log/auth.log\",\n" +
                "  \"decoder\": { \"name\": \"sshd\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        // Verify failed status mapping (fail -> 2)
        assertEquals(2, auth.getStatus_id());
        assertEquals(3, auth.getSeverity_id()); // Warning for failure
    }

    @Test
    public void testUnmappedFieldsCapture() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"timestamp\": \"2026-04-10T14:32:01.000Z\",\n" +
                "  \"agent\": { \"id\": \"001\", \"name\": \"web-srv-01\" },\n" +
                "  \"rule\": { \"id\": \"5715\", \"level\": 5, \"description\": \"sshd: authentication success\" },\n" +
                "  \"data\": {\n" +
                "    \"srcip\": \"10.0.1.42\",\n" +
                "    \"srcuser\": \"jdoe\",\n" +
                "    \"dstuser\": \"root\",\n" +
                "    \"result\": \"success\"\n" +
                "  },\n" +
                "  \"location\": \"/var/log/auth.log\",\n" +
                "  \"decoder\": { \"name\": \"sshd\" },\n" +
                "  \"custom_field\": \"custom_value\"\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        // Verify unmapped fields
        assertTrue(auth.getUnmapped().containsKey("agent.id"));
        assertEquals("001", auth.getUnmapped().get("agent.id"));

        assertTrue(auth.getUnmapped().containsKey("rule.id"));
        assertEquals("5715", auth.getUnmapped().get("rule.id"));

        assertTrue(auth.getUnmapped().containsKey("rule.description"));
        assertEquals("sshd: authentication success", auth.getUnmapped().get("rule.description"));

        assertTrue(auth.getUnmapped().containsKey("location"));
        assertEquals("/var/log/auth.log", auth.getUnmapped().get("location"));

        assertTrue(auth.getUnmapped().containsKey("decoder.name"));
        assertEquals("sshd", auth.getUnmapped().get("decoder.name"));

        assertTrue(auth.getUnmapped().containsKey("custom_field"));
        assertEquals("custom_value", auth.getUnmapped().get("custom_field"));
    }

    @Test
    public void testMalformedJsonThrowsException() {
        String malformedJson = "{ invalid json }";

        assertThrows(NormalizationException.class, () -> {
            normalizer.normalize(malformedJson, ORG_ID);
        });
    }

    @Test
    public void testInvalidResultValueThrowsException() {
        String rawJson = "{\n" +
                "  \"timestamp\": \"2026-04-10T14:32:01.000Z\",\n" +
                "  \"agent\": { \"id\": \"001\", \"name\": \"web-srv-01\" },\n" +
                "  \"rule\": { \"id\": \"5715\", \"level\": 5 },\n" +
                "  \"data\": {\n" +
                "    \"srcip\": \"10.0.1.42\",\n" +
                "    \"srcuser\": \"jdoe\",\n" +
                "    \"dstuser\": \"root\",\n" +
                "    \"result\": \"unknown_status\"\n" +
                "  },\n" +
                "  \"location\": \"/var/log/auth.log\",\n" +
                "  \"decoder\": { \"name\": \"sshd\" }\n" +
                "}";

        assertThrows(NormalizationException.class, () -> {
            normalizer.normalize(rawJson, ORG_ID);
        });
    }

    @Test
    public void testGetSourceType() {
        assertEquals("wazuh", normalizer.getSourceType());
    }

    @Test
    public void testMinimalWazuhEvent() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"timestamp\": \"2026-04-10T14:32:01.000Z\",\n" +
                "  \"data\": {\n" +
                "    \"result\": \"success\"\n" +
                "  }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertEquals(1, auth.getStatus_id()); // Status should still be set
        assertEquals(3002, auth.getClass_uid());
        assertEquals(ORG_ID, auth.getMetadata().getOrg_id());
    }
}


package org.example.normalizer;

import org.example.model.*;
import org.junit.Test;

import static org.junit.Assert.*;

public class CloudTrailNormalizerTest {
    private static final CloudTrailNormalizer normalizer = new CloudTrailNormalizer();
    private static final String ORG_ID = "org456";

    @Test
    public void testSuccessfulNormalization() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"eventVersion\": \"1.09\",\n" +
                "  \"eventTime\": \"2026-04-10T14:35:22Z\",\n" +
                "  \"eventSource\": \"signin.amazonaws.com\",\n" +
                "  \"eventName\": \"ConsoleLogin\",\n" +
                "  \"awsRegion\": \"us-east-1\",\n" +
                "  \"sourceIPAddress\": \"203.0.113.55\",\n" +
                "  \"userIdentity\": {\n" +
                "    \"type\": \"IAMUser\",\n" +
                "    \"arn\": \"arn:aws:iam::123456789012:user/alice\",\n" +
                "    \"userName\": \"alice\"\n" +
                "  },\n" +
                "  \"responseElements\": { \"ConsoleLogin\": \"Success\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertEquals(3002, auth.class_uid());
        assertEquals(3,    auth.category_uid());
        assertEquals(1,    auth.activity_id());

        assertEquals(1, auth.status_id());
        assertEquals(1, auth.severity_id());

        assertNotNull(auth.src_endpoint());
        assertEquals("203.0.113.55", auth.src_endpoint().ip_address());

        assertNotNull(auth.user());
        assertEquals("alice",                                  auth.user().name());
        assertEquals("IAMUser",                               auth.user().type());
        assertEquals("arn:aws:iam::123456789012:user/alice",  auth.user().uid());

        assertNotNull(auth.metadata());
        assertEquals(ORG_ID,          auth.metadata().org_id());
        assertEquals("AWS CloudTrail", auth.metadata().product().name());

        assertTrue(auth.time() > 0);
    }

    @Test
    public void testFailedConsoleLogin() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"eventVersion\": \"1.09\",\n" +
                "  \"eventTime\": \"2026-04-10T14:35:22Z\",\n" +
                "  \"eventSource\": \"signin.amazonaws.com\",\n" +
                "  \"eventName\": \"ConsoleLogin\",\n" +
                "  \"awsRegion\": \"us-east-1\",\n" +
                "  \"sourceIPAddress\": \"203.0.113.99\",\n" +
                "  \"userIdentity\": {\n" +
                "    \"type\": \"IAMUser\",\n" +
                "    \"arn\": \"arn:aws:iam::123456789012:user/bob\",\n" +
                "    \"userName\": \"bob\"\n" +
                "  },\n" +
                "  \"responseElements\": { \"ConsoleLogin\": \"Failure\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertEquals(2, auth.status_id());
        assertEquals(3, auth.severity_id());
    }

    @Test
    public void testUnmappedAwsFields() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"eventVersion\": \"1.09\",\n" +
                "  \"eventTime\": \"2026-04-10T14:35:22Z\",\n" +
                "  \"eventSource\": \"signin.amazonaws.com\",\n" +
                "  \"eventName\": \"ConsoleLogin\",\n" +
                "  \"awsRegion\": \"us-east-1\",\n" +
                "  \"sourceIPAddress\": \"203.0.113.55\",\n" +
                "  \"userIdentity\": { \"type\": \"IAMUser\", \"userName\": \"alice\" },\n" +
                "  \"responseElements\": { \"ConsoleLogin\": \"Success\" },\n" +
                "  \"additionalEventData\": { \"key\": \"value\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertTrue(auth.unmapped().containsKey("awsRegion"));
        assertEquals("us-east-1", auth.unmapped().get("awsRegion"));

        assertTrue(auth.unmapped().containsKey("eventSource"));
        assertEquals("signin.amazonaws.com", auth.unmapped().get("eventSource"));

        assertTrue(auth.unmapped().containsKey("eventName"));
        assertEquals("ConsoleLogin", auth.unmapped().get("eventName"));

        assertTrue(auth.unmapped().containsKey("eventVersion"));
        assertEquals("1.09", auth.unmapped().get("eventVersion"));

        assertTrue(auth.unmapped().containsKey("additionalEventData"));
    }

    @Test
    public void testMalformedJsonThrowsException() {
        assertThrows(NormalizationException.class,
                () -> normalizer.normalize("[ bad json ]", ORG_ID));
    }

    @Test
    public void testGetSourceType() {
        assertEquals("cloudtrail", normalizer.getSourceType());
    }

    @Test
    public void testMinimalCloudTrailEvent() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"eventTime\": \"2026-04-10T14:35:22Z\",\n" +
                "  \"sourceIPAddress\": \"203.0.113.55\",\n" +
                "  \"userIdentity\": { \"userName\": \"alice\" },\n" +
                "  \"responseElements\": { \"ConsoleLogin\": \"Success\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertEquals(1,    auth.status_id());
        assertEquals(3002, auth.class_uid());
        assertEquals(ORG_ID, auth.metadata().org_id());
    }

    @Test
    public void testCaseInsensitiveStatusMapping() throws NormalizationException {
        String rawJson = "{\n" +
                "  \"eventTime\": \"2026-04-10T14:35:22Z\",\n" +
                "  \"responseElements\": { \"ConsoleLogin\": \"success\" }\n" +
                "}";

        Authentication auth = normalizer.normalize(rawJson, ORG_ID);

        assertEquals(1, auth.status_id());
    }
}

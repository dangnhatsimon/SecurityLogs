package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.Authentication;
import org.example.normalizer.NormalizerRegistry;
import org.example.normalizer.NormalizerRegistryException;
import org.example.normalizer.NormalizationException;

/**
 * Example demonstrating the normalization engine usage.
 */
public class NormalizationExample {
    public static void main(String[] args) {
        try {
            // Example 1: Normalize a Wazuh event
            System.out.println("=== Example 1: Wazuh Event Normalization ===");
            normalizeWazuhEvent();

            // Example 2: Normalize a CloudTrail event
            System.out.println("\n=== Example 2: CloudTrail Event Normalization ===");
            normalizeCloudTrailEvent();

            // Example 3: Use the registry to select normalizers
            System.out.println("\n=== Example 3: Using NormalizerRegistry ===");
            useRegistry();

        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void normalizeWazuhEvent() throws NormalizationException {
        String wazuhEvent = "{\n" +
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

        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        Authentication auth = registry.getNormalizer("wazuh")
                .normalize(wazuhEvent, "org-wazuh-001");

        printAuthentication(auth);
    }

    private static void normalizeCloudTrailEvent() throws NormalizationException, NormalizerRegistryException {
        String cloudTrailEvent = "{\n" +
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

        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        Authentication auth = registry.getNormalizer("cloudtrail")
                .normalize(cloudTrailEvent, "org-aws-001");

        printAuthentication(auth);
    }

    private static void useRegistry() throws NormalizerRegistryException {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();

        System.out.println("Registered source types: " + registry.getRegisteredSourceTypes());

        String[] sourceTypes = {"wazuh", "cloudtrail", "splunk"};
        for (String sourceType : sourceTypes) {
            if (registry.hasNormalizer(sourceType)) {
                System.out.println("✓ Normalizer found for: " + sourceType);
            } else {
                System.out.println("✗ No normalizer found for: " + sourceType);
            }
        }
    }

    private static void printAuthentication(Authentication auth) {
        System.out.println("OCSF Authentication Event:");
        System.out.println("  Class UID: " + auth.getClass_uid());
        System.out.println("  Category UID: " + auth.getCategory_uid());
        System.out.println("  Activity ID: " + auth.getActivity_id());
        System.out.println("  Status ID: " + auth.getStatus_id());
        System.out.println("  Severity ID: " + auth.getSeverity_id());
        System.out.println("  Time: " + auth.getTime());

        if (auth.getSrc_endpoint() != null) {
            System.out.println("  Source Endpoint IP: " + auth.getSrc_endpoint().getIp_address());
        }
        if (auth.getDst_endpoint() != null) {
            System.out.println("  Destination Endpoint Hostname: " + auth.getDst_endpoint().getHostname());
        }
        if (auth.getUser() != null) {
            System.out.println("  User: " + auth.getUser().getName());
        }
        if (auth.getAuth_user() != null) {
            System.out.println("  Auth User: " + auth.getAuth_user().getName());
        }

        System.out.println("  Organization: " + auth.getMetadata().getOrg_id());
        System.out.println("  Product: " + auth.getMetadata().getProduct().getName());

        if (!auth.getUnmapped().isEmpty()) {
            System.out.println("  Unmapped fields: " + auth.getUnmapped());
        }

        // Serialize to JSON using Jackson
        try {
            ObjectMapper mapper = new ObjectMapper();
            String json = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(auth);
            System.out.println("  JSON Serialization:\n" + json);
        } catch (Exception e) {
            System.err.println("  Error serializing to JSON: " + e.getMessage());
        }
    }
}


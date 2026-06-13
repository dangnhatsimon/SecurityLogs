package org.example.normalizer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.*;

import java.text.SimpleDateFormat;
import java.util.Iterator;
import java.util.Set;

/**
 * Normalizer for AWS CloudTrail authentication events.
 *
 * CloudTrail → OCSF field mapping:
 *   eventTime                       → time
 *   sourceIPAddress                 → src_endpoint.ip_address
 *   userIdentity.userName           → user.name
 *   userIdentity.type               → user.type
 *   userIdentity.arn                → user.uid
 *   responseElements.ConsoleLogin   → status_id  (Success=1, other=2)
 *   awsRegion, eventSource, eventName, eventVersion → unmapped
 */
public class CloudTrailNormalizer implements Normalizer {

    private static final String SOURCE_TYPE = "cloudtrail";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Authentication normalize(String rawJson, String org_id) throws NormalizationException {
        try {
            JsonNode root = MAPPER.readTree(rawJson);
            Authentication.Builder builder = Authentication.builder();

            // ── eventTime → time ─────────────────────────────────────────────
            if (root.has("eventTime") && !root.get("eventTime").isNull()) {
                builder.time(parseTimestamp(root.get("eventTime").asText()));
            }

            // ── sourceIPAddress → src_endpoint ───────────────────────────────
            if (root.has("sourceIPAddress") && !root.get("sourceIPAddress").isNull()) {
                builder.srcEndpoint(Endpoint.ofIp(root.get("sourceIPAddress").asText()));
            }

            // ── userIdentity → user ──────────────────────────────────────────
            if (root.has("userIdentity") && root.get("userIdentity").isObject()) {
                JsonNode ui = root.get("userIdentity");
                String name = ui.has("userName") && !ui.get("userName").isNull() ? ui.get("userName").asText() : null;
                String type = ui.has("type")     && !ui.get("type").isNull()     ? ui.get("type").asText()     : null;
                String uid  = ui.has("arn")      && !ui.get("arn").isNull()      ? ui.get("arn").asText()      : null;
                builder.user(new User(name, type, uid));
            }

            // ── responseElements.ConsoleLogin → status_id ────────────────────
            if (root.has("responseElements") && root.get("responseElements").isObject()) {
                JsonNode re = root.get("responseElements");
                if (re.has("ConsoleLogin") && !re.get("ConsoleLogin").isNull()) {
                    String result = re.get("ConsoleLogin").asText();
                    boolean success = result.equalsIgnoreCase("Success");
                    builder.statusId(success ? 1 : 2);
                    builder.severityId(success ? 1 : 3);
                }
            }

            // ── known AWS fields → unmapped ───────────────────────────────────
            for (String field : new String[]{"awsRegion", "eventSource", "eventName", "eventVersion"}) {
                if (root.has(field) && !root.get(field).isNull()) {
                    builder.unmappedField(field, root.get(field).asText());
                }
            }

            // ── any other top-level fields → unmapped ─────────────────────────
            captureUnmapped(root, builder, Set.of(
                    "eventTime","sourceIPAddress","userIdentity","responseElements",
                    "awsRegion","eventSource","eventName","eventVersion"));

            // ── metadata ───────────────────────────────────��──────────────────
            String version = root.has("eventVersion") ? root.get("eventVersion").asText() : "1.09";
            builder.metadata(new Metadata(new Product("AWS CloudTrail", version), org_id));

            return builder.build();

        } catch (com.fasterxml.jackson.core.JsonParseException e) {
            throw new NormalizationException("Failed to parse CloudTrail JSON: " + e.getMessage(), e);
        } catch (NormalizationException e) {
            throw e;
        } catch (Exception e) {
            throw new NormalizationException("Error normalizing CloudTrail event: " + e.getMessage(), e);
        }
    }

    private long parseTimestamp(String ts) throws NormalizationException {
        try {
            return new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'").parse(ts).getTime();
        } catch (Exception e) {
            throw new NormalizationException("Failed to parse CloudTrail timestamp: " + ts, e);
        }
    }

    private void captureUnmapped(JsonNode root, Authentication.Builder builder, Set<String> skip) {
        Iterator<String> names = root.fieldNames();
        while (names.hasNext()) {
            String key = names.next();
            if (skip.contains(key)) continue;
            JsonNode node = root.get(key);
            builder.unmappedField(key, node.isValueNode() ? node.asText() : node.toString());
        }
    }

    @Override public String getSourceType() { return SOURCE_TYPE; }
}

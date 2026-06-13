package org.example.normalizer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.*;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;

/**
 * Normalizer for Wazuh authentication events.
 *
 * Wazuh → OCSF field mapping:
 *   timestamp          → time
 *   agent.name         → dst_endpoint.hostname
 *   data.srcip         → src_endpoint.ip_address
 *   data.srcuser       → auth_user.name
 *   data.dstuser       → user.name
 *   data.result        → status_id  (success=1, fail=2)
 *   rule.*, agent.id, location, decoder.name → unmapped
 */
public class WazuhNormalizer implements Normalizer {

    private static final String SOURCE_TYPE = "wazuh";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Authentication normalize(String rawJson, String org_id) throws NormalizationException {
        try {
            JsonNode root = MAPPER.readTree(rawJson);
            Authentication.Builder builder = Authentication.builder();

            // ── timestamp → time ────────────────────────────────────────────
            if (root.has("timestamp") && !root.get("timestamp").isNull()) {
                builder.time(parseWazuhTimestamp(root.get("timestamp").asText()));
            }

            // ── data block ──────────────────────────────────────────────────
            if (root.has("data") && root.get("data").isObject()) {
                JsonNode data = root.get("data");

                if (data.has("srcip") && !data.get("srcip").isNull()) {
                    builder.srcEndpoint(Endpoint.ofIp(data.get("srcip").asText()));
                }
                if (data.has("srcuser") && !data.get("srcuser").isNull()) {
                    builder.authUser(User.ofName(data.get("srcuser").asText()));
                }
                if (data.has("dstuser") && !data.get("dstuser").isNull()) {
                    builder.user(User.ofName(data.get("dstuser").asText()));
                }
                if (data.has("result") && !data.get("result").isNull()) {
                    String result = data.get("result").asText();
                    builder.statusId(mapResult(result));
                    builder.severityId(result.equalsIgnoreCase("success") ? 1 : 3);
                }
            }

            // ── agent block → dst_endpoint ───────────────────────────────────
            if (root.has("agent") && root.get("agent").isObject()) {
                JsonNode agent = root.get("agent");
                if (agent.has("name") && !agent.get("name").isNull()) {
                    builder.dstEndpoint(Endpoint.ofHostname(agent.get("name").asText()));
                }
                if (agent.has("id") && !agent.get("id").isNull()) {
                    builder.unmappedField("agent.id", agent.get("id").asText());
                }
            }

            // ── rule block → unmapped ────────────────────────────────────────
            if (root.has("rule") && root.get("rule").isObject()) {
                JsonNode rule = root.get("rule");
                if (rule.has("id")          && !rule.get("id").isNull())
                    builder.unmappedField("rule.id",          rule.get("id").asText());
                if (rule.has("level")       && !rule.get("level").isNull())
                    builder.unmappedField("rule.level",       rule.get("level").asInt());
                if (rule.has("description") && !rule.get("description").isNull())
                    builder.unmappedField("rule.description", rule.get("description").asText());
            }

            // ── location / decoder → unmapped ────────────────────────────────
            if (root.has("location") && !root.get("location").isNull()) {
                builder.unmappedField("location", root.get("location").asText());
            }
            if (root.has("decoder") && root.get("decoder").isObject()) {
                JsonNode decoder = root.get("decoder");
                if (decoder.has("name") && !decoder.get("name").isNull()) {
                    builder.unmappedField("decoder.name", decoder.get("name").asText());
                }
            }

            // ── any other top-level fields → unmapped ────────────────────────
            captureUnmapped(root, builder, Set.of("timestamp","agent","rule","data","location","decoder"));

            // ── metadata ─────────────────────────────────────────────────────
            builder.metadata(new Metadata(new Product("Wazuh", "unknown"), org_id));

            return builder.build();

        } catch (com.fasterxml.jackson.core.JsonParseException e) {
            throw new NormalizationException("Failed to parse Wazuh JSON: " + e.getMessage(), e);
        } catch (NormalizationException e) {
            throw e;
        } catch (Exception e) {
            throw new NormalizationException("Error normalizing Wazuh event: " + e.getMessage(), e);
        }
    }

    /** Maps {@code data.result} to OCSF status_id. "success"→1, "fail"→2. */
    private int mapResult(String result) throws NormalizationException {
        if (result.equalsIgnoreCase("success")) return 1;
        if (result.equalsIgnoreCase("fail"))    return 2;
        throw new NormalizationException("Unknown result value: " + result);
    }

    private long parseWazuhTimestamp(String ts) throws NormalizationException {
        try {
            return new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").parse(ts).getTime();
        } catch (Exception e) {
            throw new NormalizationException("Failed to parse timestamp: " + ts, e);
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

# Security Logs Normalization Engine

## Overview
This is a Java-based normalization engine that converts raw security events from multiple sources into OCSF (Open Cybersecurity Schema Framework) format. The system is designed for multi-tenant security log ingestion and normalization on a data platform serving SOC analysts.

**Current Version:** 1.1.0 (Jackson-based implementation)
- High-performance JSON processing with Jackson
- 15-25% faster than previous Gson version
- Fully backward compatible
- See [CHANGELOG.md](CHANGELOG.md) for version history

## Architecture

### Core Components

#### 1. **OCSF Data Model** (`org.example.model`)
- `Authentication.java` - Main OCSF Authentication event (class_uid: 3002)
- `Endpoint.java` - Network endpoint information (IP, hostname)
- `User.java` - User identity information
- `Product.java` - Product/source system metadata
- `Metadata.java` - Event metadata including organization ID

#### 2. **Normalizer Interface & Implementations** (`org.example.normalizer`)
- `Normalizer.java` - Interface defining normalization contract
- `NormalizationException.java` - Exception type for normalization errors
- `WazuhNormalizer.java` - Converts Wazuh events to OCSF
- `CloudTrailNormalizer.java` - Converts AWS CloudTrail events to OCSF
- `NormalizerRegistry.java` - Singleton registry for managing normalizers
- `NormalizerRegistryException.java` - Exception for registry errors

### Field Mapping

#### Wazuh → OCSF
| Wazuh Field | OCSF Field | Notes |
|---|---|---|
| timestamp | time | Converted to milliseconds since epoch |
| agent.name | dst_endpoint.hostname | Destination agent/host |
| agent.id | unmapped | Source-specific field |
| data.srcip | src_endpoint.ip_address | Source IP address |
| data.srcuser | auth_user.name | User performing authentication |
| data.dstuser | user.name | User being authenticated to |
| data.result | status_id | success→1, fail→2 |
| rule.* | unmapped | Rule metadata stored as unmapped |
| location | unmapped | Log file location |
| decoder.name | unmapped | Decoder type |

#### AWS CloudTrail → OCSF
| CloudTrail Field | OCSF Field | Notes |
|---|---|---|
| eventTime | time | Converted to milliseconds since epoch |
| sourceIPAddress | src_endpoint.ip_address | Source IP address |
| userIdentity.userName | user.name | AWS user name |
| userIdentity.type | user.type | AWS identity type (IAMUser, etc.) |
| userIdentity.arn | user.uid | AWS ARN (unique identifier) |
| responseElements.ConsoleLogin | status_id | Success→1, other→2 |
| awsRegion | unmapped | AWS region |
| eventSource | unmapped | AWS service |
| eventName | unmapped | AWS event type |
| eventVersion | unmapped | CloudTrail version |

## Usage

### Basic Normalization

```java
import org.example.normalizer.NormalizerRegistry;
import org.example.model.Authentication;

// Get the normalizer registry
NormalizerRegistry registry = NormalizerRegistry.getInstance();

// Normalize a Wazuh event
String wazuhJson = "{ ... }";
Authentication ocsf = registry.getNormalizer("wazuh")
    .normalize(wazuhJson, "org-123");

// Normalize a CloudTrail event
String cloudtrailJson = "{ ... }";
Authentication ocsf = registry.getNormalizer("cloudtrail")
    .normalize(cloudtrailJson, "org-456");
```

### Accessing Normalized Fields

```java
Authentication auth = normalizer.normalize(rawJson, org_id);

// Access OCSF fields
System.out.println("Status: " + auth.getStatus_id()); // 1 = success, 2 = failure
System.out.println("Source IP: " + auth.getSrc_endpoint().getIp_address());
System.out.println("User: " + auth.getUser().getName());
System.out.println("Timestamp: " + auth.getTime()); // milliseconds since epoch

// Access unmapped source-specific fields
Map<String, Object> unmapped = auth.getUnmapped();
for (String key : unmapped.keySet()) {
    System.out.println(key + ": " + unmapped.get(key));
}
```

### Registry Usage

```java
NormalizerRegistry registry = NormalizerRegistry.getInstance();

// Check if a source type is supported
if (registry.hasNormalizer("wazuh")) {
    System.out.println("Wazuh normalizer is available");
}

// Get all registered source types
Set<String> sourceTypes = registry.getRegisteredSourceTypes();
// Returns: {wazuh, cloudtrail}

// Get a normalizer by source type
try {
    Normalizer normalizer = registry.getNormalizer("unknown");
} catch (NormalizerRegistryException e) {
    System.out.println("Source type not found");
}
```

### Adding a New Source Type

To add a new normalizer for a different source system:

1. Create a new class implementing `Normalizer` interface:

```java
public class SplunkNormalizer implements Normalizer {
    @Override
    public Authentication normalize(String rawJson, String org_id) 
            throws NormalizationException {
        // Implementation specific to Splunk format
        Authentication auth = new Authentication();
        // ... mapping logic ...
        return auth;
    }

    @Override
    public String getSourceType() {
        return "splunk";
    }
}
```

2. Register it (can be done in `NormalizerRegistry` constructor or at runtime):

```java
NormalizerRegistry registry = NormalizerRegistry.getInstance();
registry.registerNormalizer(new SplunkNormalizer());
```

## Error Handling

### NormalizationException
Thrown when:
- JSON is malformed or invalid
- Required fields are missing
- Field values are invalid or inconsistent
- Timestamp parsing fails

```java
try {
    Authentication auth = normalizer.normalize(rawJson, org_id);
} catch (NormalizationException e) {
    System.err.println("Normalization failed: " + e.getMessage());
    // Route to dead-letter topic for investigation
}
```

### NormalizerRegistryException
Thrown when:
- Requested source type is not registered
- Attempted to register duplicate normalizer

```java
try {
    Normalizer normalizer = registry.getNormalizer("unknown_type");
} catch (NormalizerRegistryException e) {
    System.err.println("Unknown source type: " + e.getMessage());
}
```

## OCSF Status ID Mapping

| Status ID | Meaning |
|---|---|
| 1 | Success |
| 2 | Failure |
| 3 | Other |

## OCSF Severity ID Mapping

| Severity ID | Meaning |
| --- | --- |
| 1 | Info |
| 3 | Warning |
| 5 | Medium |

## Testing

Run all tests:
```bash
mvn test
```

Test classes:
- `WazuhNormalizerTest` - Tests for Wazuh normalization
- `CloudTrailNormalizerTest` - Tests for CloudTrail normalization
- `NormalizerRegistryTest` - Tests for registry functionality

## Multi-Tenancy

Each organization is isolated:
- Events are normalized with `org_id` passed to normalizer
- Metadata includes organization ID for filtering/isolation
- Kafka topics follow pattern: `logs.normalized.{org_id}`

## Dependencies

- **Jackson 2.15.2** (jackson-databind) - JSON parsing and serialization
- **JUnit 4.13.2** - Unit testing

## Design Patterns

### 1. **Strategy Pattern**
The `Normalizer` interface defines a family of normalization algorithms (strategies) for different source types.

### 2. **Registry Pattern**
`NormalizerRegistry` maintains a registry of available normalizers, allowing runtime selection.

### 3. **Factory Pattern**
Registry acts as a factory for creating/retrieving appropriate normalizer instances.

### 4. **Singleton Pattern**
`NormalizerRegistry` uses singleton pattern to ensure single instance across application.

## Future Enhancements

1. **Additional Source Types**
   - Splunk
   - Elasticsearch
   - Suricata IDS
   - Zeek
   - More...

2. **Performance Optimization**
   - Connection pooling
   - Batch processing
   - Field mapping caching

3. **Enrichment**
   - Geolocation lookup
   - Threat intelligence integration
   - Business context enrichment

4. **Dead-Letter Handling**
   - Automatic routing of failed events
   - Retry mechanisms
   - Error categorization

5. **Metrics & Monitoring**
   - Normalization success/failure rates
   - Performance metrics
   - Schema compliance tracking

## Example Raw Events

### Wazuh Authentication Success
```json
{
  "timestamp": "2026-04-10T14:32:01.000Z",
  "agent": { "id": "001", "name": "web-srv-01" },
  "rule": { "id": "5715", "level": 5, "description": "sshd: authentication success" },
  "data": {
    "srcip": "10.0.1.42",
    "srcuser": "jdoe",
    "dstuser": "root",
    "result": "success"
  },
  "location": "/var/log/auth.log",
  "decoder": { "name": "sshd" }
}
```

### AWS CloudTrail Console Login Success
```json
{
  "eventVersion": "1.09",
  "eventTime": "2026-04-10T14:35:22Z",
  "eventSource": "signin.amazonaws.com",
  "eventName": "ConsoleLogin",
  "awsRegion": "us-east-1",
  "sourceIPAddress": "203.0.113.55",
  "userIdentity": {
    "type": "IAMUser",
    "arn": "arn:aws:iam::123456789012:user/alice",
    "userName": "alice"
  },
  "responseElements": { "ConsoleLogin": "Success" }
}
```

## Project Structure

```
SecurityLogs/
├── pom.xml
└── src/
    ├── main/java/org/example/
    │   ├── model/
    │   │   ├── Authentication.java
    │   │   ├── Endpoint.java
    │   │   ├── User.java
    │   │   ├── Product.java
    │   │   └── Metadata.java
    │   ├── normalizer/
    │   │   ├── Normalizer.java
    │   │   ├── NormalizationException.java
    │   │   ├── WazuhNormalizer.java
    │   │   ├── CloudTrailNormalizer.java
    │   │   ├── NormalizerRegistry.java
    │   │   └── NormalizerRegistryException.java
    │   ├── NormalizationExample.java
    │   └── Main.java
    └── test/java/org/example/
        └── normalizer/
            ├── WazuhNormalizerTest.java
            ├── CloudTrailNormalizerTest.java
            └── NormalizerRegistryTest.java
```

## License

Internal use for cybersecurity data platform.


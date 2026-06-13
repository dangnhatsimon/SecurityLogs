package org.example.normalizer;

import org.junit.Test;

import static org.junit.Assert.*;

/**
 * Unit tests for NormalizerRegistry.
 */
public class NormalizerRegistryTest {

    @Test
    public void testRegistryReturnsCorrectWazuhNormalizer() throws NormalizerRegistryException {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        Normalizer normalizer = registry.getNormalizer("wazuh");

        assertNotNull(normalizer);
        assertEquals("wazuh", normalizer.getSourceType());
        assertTrue(normalizer instanceof WazuhNormalizer);
    }

    @Test
    public void testRegistryReturnsCorrectCloudTrailNormalizer() throws NormalizerRegistryException {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        Normalizer normalizer = registry.getNormalizer("cloudtrail");

        assertNotNull(normalizer);
        assertEquals("cloudtrail", normalizer.getSourceType());
        assertTrue(normalizer instanceof CloudTrailNormalizer);
    }

    @Test
    public void testRegistrySourceTypeIsCaseInsensitive() throws NormalizerRegistryException {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();

        Normalizer wazuh1 = registry.getNormalizer("wazuh");
        Normalizer wazuh2 = registry.getNormalizer("WAZUH");
        Normalizer wazuh3 = registry.getNormalizer("Wazuh");

        assertEquals(wazuh1, wazuh2);
        assertEquals(wazuh2, wazuh3);
    }

    @Test
    public void testRegistryThrowsForUnknownSourceType() {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();

        assertThrows(NormalizerRegistryException.class, () -> {
            registry.getNormalizer("unknown_source");
        });
    }

    @Test
    public void testHasNormalizerMethod() {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();

        assertTrue(registry.hasNormalizer("wazuh"));
        assertTrue(registry.hasNormalizer("cloudtrail"));
        assertFalse(registry.hasNormalizer("unknown_source"));
    }

    @Test
    public void testGetRegisteredSourceTypes() {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        var sourceTypes = registry.getRegisteredSourceTypes();

        assertTrue(sourceTypes.contains("wazuh"));
        assertTrue(sourceTypes.contains("cloudtrail"));
    }

    @Test
    public void testSingletonPattern() {
        NormalizerRegistry registry1 = NormalizerRegistry.getInstance();
        NormalizerRegistry registry2 = NormalizerRegistry.getInstance();

        assertEquals(registry1, registry2);
    }

    @Test
    public void testRegisterCustomNormalizer() throws NormalizerRegistryException {
        // Create a fresh instance for this test (in a real scenario, you might reset the registry)
        // For now, we'll test with a mock normalizer
        Normalizer mockNormalizer = new Normalizer() {
            @Override
            public org.example.model.Authentication normalize(String rawJson, String org_id) throws NormalizationException {
                return null;
            }

            @Override
            public String getSourceType() {
                return "custom_source";
            }
        };

        NormalizerRegistry registry = NormalizerRegistry.getInstance();
        try {
            registry.registerNormalizer(mockNormalizer);
            assertTrue(registry.hasNormalizer("custom_source"));
            assertEquals("custom_source", registry.getNormalizer("custom_source").getSourceType());
        } catch (IllegalArgumentException e) {
            // Expected if already registered in a previous test run
            // (Registry is singleton, so normalizers persist)
            assertTrue(registry.hasNormalizer("custom_source"));
        }
    }

    @Test
    public void testDuplicateNormalizerRegistrationThrowsException() throws NormalizerRegistryException {
        NormalizerRegistry registry = NormalizerRegistry.getInstance();

        // Create a normalizer with the same source type as Wazuh
        Normalizer duplicateNormalizer = new Normalizer() {
            @Override
            public org.example.model.Authentication normalize(String rawJson, String org_id) throws NormalizationException {
                return null;
            }

            @Override
            public String getSourceType() {
                return "wazuh";
            }
        };

        assertThrows(IllegalArgumentException.class, () -> {
            registry.registerNormalizer(duplicateNormalizer);
        });
    }
}


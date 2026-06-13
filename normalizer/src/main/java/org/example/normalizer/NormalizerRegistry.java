package org.example.normalizer;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Registry for Normalizer implementations.
 * Allows selecting the correct normalizer based on source_type identifier.
 * Supports easy addition of new source types without modifying existing code.
 */
public class NormalizerRegistry {
    private static final Map<String, Normalizer> registry = new HashMap<>();
    private static final NormalizerRegistry INSTANCE = new NormalizerRegistry();

    private NormalizerRegistry() {
        // Initialize with built-in normalizers
        registerNormalizer(new WazuhNormalizer());
        registerNormalizer(new CloudTrailNormalizer());
    }

    /**
     * Get the singleton instance of NormalizerRegistry.
     */
    public static NormalizerRegistry getInstance() {
        return INSTANCE;
    }

    /**
     * Register a normalizer.
     *
     * @param normalizer The normalizer to register
     * @throws IllegalArgumentException if a normalizer with the same source type already exists
     */
    public void registerNormalizer(Normalizer normalizer) {
        String sourceType = normalizer.getSourceType().toLowerCase();
        if (registry.containsKey(sourceType)) {
            throw new IllegalArgumentException("Normalizer for source type '" + sourceType + "' is already registered");
        }
        registry.put(sourceType, normalizer);
    }

    /**
     * Get a normalizer by source type.
     *
     * @param sourceType The source type identifier (e.g., "wazuh", "cloudtrail")
     * @return The normalizer for the given source type
     * @throws NormalizerRegistryException if no normalizer is registered for the source type
     */
    public Normalizer getNormalizer(String sourceType) throws NormalizerRegistryException {
        String key = sourceType.toLowerCase();
        if (!registry.containsKey(key)) {
            throw new NormalizerRegistryException("No normalizer registered for source type: " + sourceType);
        }
        return registry.get(key);
    }

    /**
     * Check if a normalizer exists for the given source type.
     *
     * @param sourceType The source type identifier
     * @return true if a normalizer is registered for this source type
     */
    public boolean hasNormalizer(String sourceType) {
        return registry.containsKey(sourceType.toLowerCase());
    }

    /**
     * Get all registered source types.
     *
     * @return A copy of the set of registered source types
     */
    public Set<String> getRegisteredSourceTypes() {
        return new java.util.HashSet<>(registry.keySet());
    }
}



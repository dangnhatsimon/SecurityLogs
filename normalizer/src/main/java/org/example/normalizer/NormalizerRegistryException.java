package org.example.normalizer;

/**
 * Custom exception for normalizer registry errors.
 */
public class NormalizerRegistryException extends Exception {
    public NormalizerRegistryException(String message) {
        super(message);
    }

    public NormalizerRegistryException(String message, Throwable cause) {
        super(message, cause);
    }
}


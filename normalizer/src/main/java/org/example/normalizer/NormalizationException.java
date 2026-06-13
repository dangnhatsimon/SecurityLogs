package org.example.normalizer;

/**
 * Custom exception for normalization errors.
 */
public class NormalizationException extends Exception {
    public NormalizationException(String message) {
        super(message);
    }

    public NormalizationException(String message, Throwable cause) {
        super(message, cause);
    }
}


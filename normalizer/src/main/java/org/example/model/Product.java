package org.example.model;

import java.io.Serializable;

/**
 * Source product / vendor metadata in OCSF.
 */
public record Product(String name, String version) implements Serializable {}

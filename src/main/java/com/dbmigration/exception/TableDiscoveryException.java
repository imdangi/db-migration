package com.dbmigration.exception;

/**
 * Thrown when a table cannot be discovered from source DB metadata.
 * This is non-retryable – bad configuration must be corrected.
 */
public class TableDiscoveryException extends RuntimeException {
    public TableDiscoveryException(String message, Throwable cause) {
        super(message, cause);
    }
}

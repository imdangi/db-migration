package com.dbmigration.exception;

/**
 * Marks import failures that should NOT be retried (e.g. schema mismatch, constraint violation).
 */
public class NonRetryableImportException extends RuntimeException {
    public NonRetryableImportException(String message, Throwable cause) {
        super(message, cause);
    }
    public NonRetryableImportException(String message) {
        super(message);
    }
}

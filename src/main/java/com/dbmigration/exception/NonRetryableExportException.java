package com.dbmigration.exception;

/**
 * Marks export failures that should NOT be retried (e.g. file-system full, bad SQL).
 * Spring Batch will skip rather than retry these.
 */
public class NonRetryableExportException extends RuntimeException {
    public NonRetryableExportException(String message, Throwable cause) {
        super(message, cause);
    }
    public NonRetryableExportException(String message) {
        super(message);
    }
}

package com.dbmigration.exception;

import lombok.Getter;
import org.springframework.batch.core.BatchStatus;

/**
 * Wraps Spring Batch job launch/management errors for the REST layer.
 */
@Getter
public class MigrationJobException extends RuntimeException {
    private final BatchStatus batchStatus;

    public MigrationJobException(String message, BatchStatus batchStatus) {
        super(message);
        this.batchStatus = batchStatus;
    }

    public MigrationJobException(String message, Throwable cause) {
        super(message, cause);
        this.batchStatus = BatchStatus.FAILED;
    }

}

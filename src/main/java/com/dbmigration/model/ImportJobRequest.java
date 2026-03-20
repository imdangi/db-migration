package com.dbmigration.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;

/** REST request body for launching an import job. */
@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ImportJobRequest {

    /** Directory containing the CSV files to import. Defaults to application.yml setting. */
    private String inputDir;

    /** Specific tables to import; empty / null = import ALL CSV files found. */
    private List<String> tables;

    /** Override chunk size (optional). */
    private Integer chunkSize;

    /** Truncate target table before importing each CSV file. */
    @Builder.Default
    private boolean truncateBeforeImport = false;

    /** Whether to resume a previously failed job with the same parameters. */
    @Builder.Default
    private boolean resume = false;
}

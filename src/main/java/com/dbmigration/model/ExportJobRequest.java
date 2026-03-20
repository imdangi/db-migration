package com.dbmigration.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/** REST request body for launching an export job. */
@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ExportJobRequest {

    /** Specific tables to export; empty / null = export ALL tables. */
    private List<String> tables;

    /** Override output directory (optional). */
    private String outputDir;

    /** Override chunk size (optional). */
    private Integer chunkSize;

    /** Whether to resume a previously failed job with the same parameters. */
    @Builder.Default
    private boolean resume = false;
}


package com.dbmigration.controller;

import com.dbmigration.model.*;
import com.dbmigration.service.MigrationJobService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.JobExecution;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * REST API for triggering and monitoring export/import migration jobs.
 *
 * <p>Base path: {@code /migration/api/v1/jobs} (see application.yml context-path)
 */
@RestController
@RequestMapping("/api/v1/jobs")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Migration Jobs", description = "Export / Import migration job management endpoints")
public class MigrationController {

    private final MigrationJobService migrationJobService;

    // ── Export ───────────────────────────────────────────────────────────────────

    @PostMapping("/export")
    @Operation(
        summary = "Launch export job",
        description = "Exports all (or specified) tables from source DB to CSV files. "
                    + "Set resume=true to restart a previously failed export."
    )
    public ResponseEntity<JobResponse> launchExport(
            @Valid @RequestBody(required = false) ExportJobRequest request) {

        ExportJobRequest req = (request != null) ? request
                : ExportJobRequest.builder().build();

        log.info("REST: Launch export job. Tables: {}, Resume: {}",
                req.getTables(), req.isResume());

        JobResponse response = migrationJobService.launchExportJob(req);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    // ── Import ───────────────────────────────────────────────────────────────────

    @PostMapping("/import")
    @Operation(
        summary = "Launch import job",
        description = "Imports all CSV files (or specified tables) from the export directory "
                    + "into the target DB. Set resume=true to restart a failed import."
    )
    public ResponseEntity<JobResponse> launchImport(
            @Valid @RequestBody(required = false) ImportJobRequest request) {

        ImportJobRequest req = (request != null) ? request
                : ImportJobRequest.builder().build();

        log.info("REST: Launch import job. Tables: {}, Truncate: {}, Resume: {}",
                req.getTables(), req.isTruncateBeforeImport(), req.isResume());

        JobResponse response = migrationJobService.launchImportJob(req);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    // ── Status ───────────────────────────────────────────────────────────────────

    @GetMapping("/status/{executionId}")
    @Operation(summary = "Get job execution status by ID")
    public ResponseEntity<JobResponse> getStatus(
            @PathVariable @Parameter(description = "Spring Batch JobExecution ID") Long executionId) {

        return ResponseEntity.ok(migrationJobService.getJobStatus(executionId));
    }

    @GetMapping("/history/{jobName}")
    @Operation(summary = "Get recent job history",
               description = "Returns the last N executions for exportJob or importJob.")
    public ResponseEntity<List<JobResponse>> getHistory(
            @PathVariable @Parameter(description = "Job name: exportJob | importJob") String jobName,
            @RequestParam(defaultValue = "10") int limit) {

        return ResponseEntity.ok(migrationJobService.getJobHistory(jobName, limit));
    }

    @GetMapping("/running/{jobName}")
    @Operation(summary = "List currently running executions for a job")
    public ResponseEntity<List<Map<String, Object>>> getRunning(
            @PathVariable String jobName) {

        List<JobExecution> running = migrationJobService.getRunningExecutions(jobName);
        List<Map<String, Object>> summary = running.stream()
                .map(e -> Map.<String, Object>of(
                        "executionId", e.getId(),
                        "status", e.getStatus(),
                        "startTime", e.getStartTime() != null ? e.getStartTime().toString() : "N/A",
                        "stepCount", e.getStepExecutions().size()))
                .collect(Collectors.toList());

        return ResponseEntity.ok(summary);
    }

    // ── Control ──────────────────────────────────────────────────────────────────

    @PostMapping("/stop/{executionId}")
    @Operation(summary = "Gracefully stop a running job execution")
    public ResponseEntity<JobResponse> stopJob(
            @PathVariable Long executionId) {

        log.info("REST: Stop job execution {}", executionId);
        return ResponseEntity.ok(migrationJobService.stopJob(executionId));
    }
}

package com.dbmigration.service;

import com.dbmigration.exception.MigrationJobException;
import com.dbmigration.model.ExportJobRequest;
import com.dbmigration.model.ImportJobRequest;
import com.dbmigration.model.JobResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.ZoneId;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Service layer responsible for launching, stopping, restarting and querying
 * Spring Batch export/import jobs via the JobLauncher / JobExplorer APIs.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class MigrationJobService {

    private final JobLauncher jobLauncher;
    private final JobExplorer jobExplorer;
    private final JobRepository jobRepository;
    private final JobOperator jobOperator;

    @Qualifier("exportJob")
    private final Job exportJob;

    @Qualifier("importJob")
    private final Job importJob;

    // ── Export ───────────────────────────────────────────────────────────────────

    /**
     * Launches (or resumes) an export job.
     */
    public JobResponse launchExportJob(ExportJobRequest request) {
        log.info("Launching export job. Resume: {}", request.isResume());
        JobParameters params = buildExportParams(request);

        try {
            // If resume is requested, find and restart the last failed execution
            if (request.isResume()) {
                return restartLastFailedJob("exportJob");
            }

            JobExecution execution = jobLauncher.run(exportJob, params);
            return toJobResponse(execution);
        } catch (Exception e) {
            log.error("Failed to launch export job: {}", e.getMessage(), e);
            throw new MigrationJobException("Export job launch failed: " + e.getMessage(), e);
        }
    }

    // ── Import ───────────────────────────────────────────────────────────────────

    /**
     * Launches (or resumes) an import job.
     */
    public JobResponse launchImportJob(ImportJobRequest request) {
        log.info("Launching import job. Resume: {}", request.isResume());
        JobParameters params = buildImportParams(request);

        try {
            if (request.isResume()) {
                return restartLastFailedJob("importJob");
            }

            JobExecution execution = jobLauncher.run(importJob, params);
            return toJobResponse(execution);
        } catch (Exception e) {
            log.error("Failed to launch import job: {}", e.getMessage(), e);
            throw new MigrationJobException("Import job launch failed: " + e.getMessage(), e);
        }
    }

    // ── Stop ─────────────────────────────────────────────────────────────────────

    /**
     * Gracefully stops a running job execution.
     */
    public JobResponse stopJob(Long executionId) {
        try {
            jobOperator.stop(executionId);
            log.info("Stop signal sent to job execution: {}", executionId);
            return getJobStatus(executionId);
        } catch (Exception e) {
            throw new MigrationJobException("Failed to stop job execution " + executionId, e);
        }
    }

    // ── Status ───────────────────────────────────────────────────────────────────

    public JobResponse getJobStatus(Long executionId) {
        JobExecution execution = jobExplorer.getJobExecution(executionId);
        if (execution == null) {
            throw new MigrationJobException("No job execution found for ID: " + executionId,
                    BatchStatus.UNKNOWN);
        }
        return toJobResponse(execution);
    }

    public List<JobResponse> getJobHistory(String jobName, int limit) {
        return jobExplorer.getJobInstances(jobName, 0, limit).stream()
                .flatMap(instance -> jobExplorer.getJobExecutions(instance).stream())
                .sorted(Comparator.comparing(JobExecution::getId).reversed())
                .map(this::toJobResponse)
                .collect(Collectors.toList());
    }

    public List<JobExecution> getRunningExecutions(String jobName) {
        return new ArrayList<>(jobExplorer.findRunningJobExecutions(jobName));
    }

    // ── Private helpers ──────────────────────────────────────────────────────────

    private JobResponse restartLastFailedJob(String jobName) throws Exception {
        // Find the last failed/stopped job instance
        List<JobInstance> instances = jobExplorer.getJobInstances(jobName, 0, 10);
        for (JobInstance instance : instances) {
            List<JobExecution> executions = new ArrayList<>(jobExplorer.getJobExecutions(instance));
            executions.sort(Comparator.comparing(JobExecution::getId).reversed());

            Optional<JobExecution> failedExec = executions.stream()
                    .filter(e -> e.getStatus() == BatchStatus.FAILED
                            || e.getStatus() == BatchStatus.STOPPED)
                    .findFirst();

            if (failedExec.isPresent()) {
                long restartedId = jobOperator.restart(failedExec.get().getId());
                log.info("Restarted job {} with new execution ID: {}", jobName, restartedId);
                return getJobStatus(restartedId);
            }
        }
        throw new MigrationJobException("No failed/stopped job found to restart for: " + jobName,
                BatchStatus.UNKNOWN);
    }

    private JobParameters buildExportParams(ExportJobRequest request) {
        JobParametersBuilder builder = new JobParametersBuilder()
                .addLong("runAt", System.currentTimeMillis())
                .addString("requestedBy", "REST-API");

        if (request.getOutputDir() != null) {
            builder.addString("outputDir", request.getOutputDir());
        }
        if (request.getTables() != null && !request.getTables().isEmpty()) {
            builder.addString("tables", String.join(",", request.getTables()));
        }
        if (request.getChunkSize() != null) {
            builder.addLong("chunkSize", request.getChunkSize().longValue());
        }
        return builder.toJobParameters();
    }

    private JobParameters buildImportParams(ImportJobRequest request) {
        JobParametersBuilder builder = new JobParametersBuilder()
                .addLong("runAt", System.currentTimeMillis())
                .addString("requestedBy", "REST-API");

        if (request.getInputDir() != null) {
            builder.addString("inputDir", request.getInputDir());
        }
        if (request.getTables() != null && !request.getTables().isEmpty()) {
            builder.addString("tables", String.join(",", request.getTables()));
        }
        if (request.getChunkSize() != null) {
            builder.addLong("chunkSize", request.getChunkSize().longValue());
        }
        builder.addString("truncate", String.valueOf(request.isTruncateBeforeImport()));
        return builder.toJobParameters();
    }

    private JobResponse toJobResponse(JobExecution execution) {
        Map<String, JobResponse.StepInfo> stepDetails = execution.getStepExecutions().stream()
                .collect(Collectors.toMap(
                        StepExecution::getStepName,
                        se -> JobResponse.StepInfo.builder()
                                .stepName(se.getStepName())
                                .status(se.getStatus())
                                .readCount(se.getReadCount())
                                .writeCount(se.getWriteCount())
                                .skipCount(se.getSkipCount())
                                .commitCount(se.getCommitCount())
                                .rollbackCount(se.getRollbackCount())
                                .startTime(se.getStartTime() != null
                                        ? se.getStartTime().atZone(ZoneId.systemDefault()).toLocalDateTime()
                                        : null)
                                .endTime(se.getEndTime() != null
                                        ? se.getEndTime().atZone(ZoneId.systemDefault()).toLocalDateTime()
                                        : null)
                                .build(),
                        (a, b) -> b  // keep last on duplicate step name
                ));

        Map<String, Object> jobParams = new LinkedHashMap<>();
        execution.getJobParameters().getParameters()
                .forEach((k, v) -> jobParams.put(k, v.getValue()));

        return JobResponse.builder()
                .jobInstanceId(execution.getJobInstance().getInstanceId())
                .jobExecutionId(execution.getId())
                .jobName(execution.getJobInstance().getJobName())
                .status(execution.getStatus())
                .exitCode(execution.getExitStatus().getExitCode())
                .exitDescription(execution.getExitStatus().getExitDescription())
                .startTime(execution.getStartTime() != null
                        ? execution.getStartTime().atZone(ZoneId.systemDefault()).toLocalDateTime()
                        : null)
                .endTime(execution.getEndTime() != null
                        ? execution.getEndTime().atZone(ZoneId.systemDefault()).toLocalDateTime()
                        : null)
                .jobParameters(jobParams)
                .stepDetails(stepDetails)
                .build();
    }
}

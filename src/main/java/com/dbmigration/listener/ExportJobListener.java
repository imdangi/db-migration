package com.dbmigration.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;

@Component
@Slf4j
public class ExportJobListener implements JobExecutionListener {

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║  EXPORT JOB STARTED  | Execution ID: {}",
                jobExecution.getId());
        log.info("║  Parameters: {}", jobExecution.getJobParameters());
        log.info("╚══════════════════════════════════════════════════════════════╝");
        jobExecution.getExecutionContext().put("jobStartTime", System.currentTimeMillis());
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        long startMs = jobExecution.getExecutionContext().containsKey("jobStartTime")
                ? jobExecution.getExecutionContext().getLong("jobStartTime")
                : System.currentTimeMillis();
        long elapsedSec = (System.currentTimeMillis() - startMs) / 1000;

        long totalRead = jobExecution.getStepExecutions().stream()
                .mapToLong(s -> s.getReadCount()).sum();
        long totalWrite = jobExecution.getStepExecutions().stream()
                .mapToLong(s -> s.getWriteCount()).sum();
        long totalSkip = jobExecution.getStepExecutions().stream()
                .mapToLong(s -> s.getSkipCount()).sum();

        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║  EXPORT JOB FINISHED | Status: {} | Elapsed: {}s",
                jobExecution.getStatus(), elapsedSec);
        log.info("║  Read: {} | Written: {} | Skipped: {}", totalRead, totalWrite, totalSkip);
        log.info("╚══════════════════════════════════════════════════════════════╝");
    }
}

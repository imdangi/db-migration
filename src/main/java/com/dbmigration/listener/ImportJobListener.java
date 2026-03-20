package com.dbmigration.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class ImportJobListener implements JobExecutionListener {

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║  IMPORT JOB STARTED  | Execution ID: {}", jobExecution.getId());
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

        long totalRead  = jobExecution.getStepExecutions().stream().mapToLong(s -> s.getReadCount()).sum();
        long totalWrite = jobExecution.getStepExecutions().stream().mapToLong(s -> s.getWriteCount()).sum();
        long totalSkip  = jobExecution.getStepExecutions().stream().mapToLong(s -> s.getSkipCount()).sum();

        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║  IMPORT JOB FINISHED | Status: {} | Elapsed: {}s",
                jobExecution.getStatus(), elapsedSec);
        log.info("║  Read: {} | Written: {} | Skipped: {}", totalRead, totalWrite, totalSkip);
        log.info("╚══════════════════════════════════════════════════════════════╝");
    }
}

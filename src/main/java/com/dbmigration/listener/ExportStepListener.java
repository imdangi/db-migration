package com.dbmigration.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ExportStepListener implements StepExecutionListener {

    @Override
    public void beforeStep(StepExecution stepExecution) {
        log.info("  ▶ Step STARTED: {} | Partition: {}",
                stepExecution.getStepName(),
                stepExecution.getExecutionContext().getString("partitionName", "N/A"));
    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        log.info("  ■ Step FINISHED: {} | Status: {} | Read: {} | Write: {} | Skip: {} | Rollback: {}",
                stepExecution.getStepName(),
                stepExecution.getStatus(),
                stepExecution.getReadCount(),
                stepExecution.getWriteCount(),
                stepExecution.getSkipCount(),
                stepExecution.getRollbackCount());

        if (stepExecution.getSkipCount() > 0) {
            log.warn("  ⚠ {} records skipped in step {}",
                    stepExecution.getSkipCount(), stepExecution.getStepName());
        }
        return stepExecution.getExitStatus();
    }
}

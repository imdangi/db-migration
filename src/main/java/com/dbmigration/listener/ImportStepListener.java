package com.dbmigration.listener;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ImportStepListener implements StepExecutionListener {

    @Override
    public void beforeStep(StepExecution stepExecution) {
        String csvFile = stepExecution.getExecutionContext().getString("csvFile", "N/A");
        log.info("  ▶ Import Step STARTED: {} | File: {}",
                stepExecution.getStepName(), csvFile);
    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        log.info("  ■ Import Step FINISHED: {} | Status: {} | Read: {} | Write: {} | Skip: {} | Rollback: {}",
                stepExecution.getStepName(),
                stepExecution.getStatus(),
                stepExecution.getReadCount(),
                stepExecution.getWriteCount(),
                stepExecution.getSkipCount(),
                stepExecution.getRollbackCount());

        if (stepExecution.getSkipCount() > 0) {
            log.warn("  ⚠ {} records skipped in import step {}",
                    stepExecution.getSkipCount(), stepExecution.getStepName());
            stepExecution.getSkipCount();
        }
        return stepExecution.getExitStatus();
    }
}

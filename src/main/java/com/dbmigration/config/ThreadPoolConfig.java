package com.dbmigration.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread-pool configuration for parallel batch processing.
 * Two pools are created – one for export, one for import – so that
 * simultaneous jobs don't starve each other.
 */
@Configuration
@RequiredArgsConstructor
@Slf4j
public class ThreadPoolConfig {

    private final MigrationProperties migrationProperties;

    @Bean(name = "exportTaskExecutor")
    public TaskExecutor exportTaskExecutor() {
        int poolSize = migrationProperties.getExport().getThreadPoolSize();
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(poolSize);
        executor.setMaxPoolSize(poolSize * 2);
        executor.setQueueCapacity(poolSize * 10);
        executor.setThreadFactory(namedThreadFactory("export-worker"));
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(300);
        executor.setThreadNamePrefix("export-worker-");
        executor.initialize();
        log.info("Export TaskExecutor initialised with {} core threads", poolSize);
        return executor;
    }

    @Bean(name = "importTaskExecutor")
    public TaskExecutor importTaskExecutor() {
        int poolSize = migrationProperties.getImportConfig().getThreadPoolSize();
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(poolSize);
        executor.setMaxPoolSize(poolSize * 2);
        executor.setQueueCapacity(poolSize * 10);
        executor.setThreadFactory(namedThreadFactory("import-worker"));
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(300);
        executor.setThreadNamePrefix("import-worker-");
        executor.initialize();
        log.info("Import TaskExecutor initialised with {} core threads", poolSize);
        return executor;
    }

    private ThreadFactory namedThreadFactory(String prefix) {
        AtomicInteger counter = new AtomicInteger(1);
        return runnable -> {
            Thread t = new Thread(runnable, prefix + "-" + counter.getAndIncrement());
            t.setDaemon(false);
            t.setUncaughtExceptionHandler((thread, ex) ->
                    log.error("Uncaught exception in thread {}: {}", thread.getName(), ex.getMessage(), ex));
            return t;
        };
    }
}

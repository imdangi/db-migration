package com.dbmigration.config;

import com.dbmigration.batch.export.DynamicJdbcItemReaderFactory;
import com.dbmigration.batch.export.RolloverFlatFileItemWriter;
import com.dbmigration.batch.export.TableExportPartitioner;
import com.dbmigration.exception.NonRetryableExportException;
import com.dbmigration.listener.ExportJobListener;
import com.dbmigration.listener.ExportStepListener;
import com.dbmigration.model.TableMetadata;
import com.dbmigration.service.TableDiscoveryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.builder.SimpleJobBuilder;
import org.springframework.batch.core.partition.support.TaskExecutorPartitionHandler;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.database.JdbcPagingItemReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskExecutor;
import org.springframework.retry.backoff.FixedBackOffPolicy;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.*;

/**
 * Spring Batch export job: reads every table from the source MS SQL database
 * and writes it to CSV files (with automatic rollover).
 *
 * <p><b>Architecture:</b>
 * <pre>
 *  exportJob
 *    └─ for each table: tableExportMasterStep (partitioned)
 *         ├─ partition_1 → workerStep (JdbcPagingItemReader → RolloverFlatFileItemWriter)
 *         ├─ partition_2 → workerStep
 *         └─ ...
 * </pre>
 */
@Configuration
@RequiredArgsConstructor
@Slf4j
public class ExportJobConfig {

    private final JobRepository jobRepository;
    private final MigrationProperties migrationProperties;
    private final TableDiscoveryService tableDiscoveryService;
    private final ExportJobListener exportJobListener;
    private final ExportStepListener exportStepListener;

    @Qualifier("sourceDataSource")
    private final DataSource sourceDataSource;

    @Qualifier("sourceTransactionManager")
    private final PlatformTransactionManager sourceTransactionManager;

    @Qualifier("exportTaskExecutor")
    private final TaskExecutor exportTaskExecutor;

    // ── Job ─────────────────────────────────────────────────────────────────────

    @Bean(name = "exportJob")
    public Job exportJob() {
        List<TableMetadata> tables = tableDiscoveryService.discoverTables();

        if (tables.isEmpty()) {
            throw new IllegalStateException("No tables discovered in source database. "
                    + "Check schema/exclude-tables configuration.");
        }

        // ── SimpleJobBuilder.next(Step) always returns SimpleJobBuilder ──────────
        // This is type-stable across loop iterations in Spring Batch 5, unlike the
        // JobBuilder.flow() API whose .next() changes the generic return type and
        // cannot be reassigned to the same variable.
        SimpleJobBuilder jobBuilder = new JobBuilder("exportJob", jobRepository)
                .listener(exportJobListener)
                .start(tableExportMasterStep(tables.get(0)));

        for (int i = 1; i < tables.size(); i++) {
            jobBuilder.next(tableExportMasterStep(tables.get(i)));
        }

        return jobBuilder.build();
    }

    // ── Master step (partitioner) per table ─────────────────────────────────────

    public Step tableExportMasterStep(TableMetadata table) {
        String stepName = "exportMaster_" + table.getQualifiedName().replace(".", "_");
        String outputDir = migrationProperties.getExport().getOutputDir();
        int gridSize = migrationProperties.getExport().getThreadPoolSize();

        TableExportPartitioner partitioner = new TableExportPartitioner(
                table, outputDir, migrationProperties);

        TaskExecutorPartitionHandler partitionHandler = new TaskExecutorPartitionHandler();
        partitionHandler.setTaskExecutor(exportTaskExecutor);
        partitionHandler.setStep(workerStep());
        partitionHandler.setGridSize(gridSize);

        return new StepBuilder(stepName, jobRepository)
                .partitioner(workerStep().getName(), partitioner)
                .partitionHandler(partitionHandler)
                .listener(exportStepListener)
                .build();
    }

    // ── Worker step (actual read/write) ──────────────────────────────────────────

    @Bean(name = "exportWorkerStep")
    public Step workerStep() {
        MigrationProperties.Export exportCfg = migrationProperties.getExport();
        int chunkSize = exportCfg.getChunkSize();
        int maxRetry = exportCfg.getMaxRetry();
        long backOffMs = exportCfg.getRetryBackoffMs();
        int skipLimit = exportCfg.getSkipLimit();

        FixedBackOffPolicy backOff = new FixedBackOffPolicy();
        backOff.setBackOffPeriod(backOffMs);

        return new StepBuilder("exportWorkerStep", jobRepository)
                .<Map<String, Object>, Map<String, Object>>chunk(chunkSize, sourceTransactionManager)
                .reader(exportItemReader(null, null, null, null, null))
                .writer(exportItemWriter(null, null, null))
                .faultTolerant()
                    .retryLimit(maxRetry)
                    .retry(Exception.class)
                    .noRetry(NonRetryableExportException.class)
                    .skipLimit(skipLimit)
                    .skip(Exception.class)
                    .noSkip(NonRetryableExportException.class)
                    .backOffPolicy(backOff)
                .listener(exportStepListener)
                .build();
    }

    // ── Step-scoped reader (instantiated per partition) ──────────────────────────

    @Bean
    @StepScope
    public JdbcPagingItemReader<Map<String, Object>> exportItemReader(
            @Value("#{stepExecutionContext['tableName']}") String tableName,
            @Value("#{stepExecutionContext['schemaName']}") String schemaName,
            @Value("#{stepExecutionContext['columnNames']}") String columnNamesCsv,
            @Value("#{stepExecutionContext['numericPkColumn']}") String pkColumn,
            @Value("#{stepExecutionContext['partitionType']}") String partitionType) {

        // During bean definition phase these values are null (Spring proxy) – guard
        if (tableName == null) return null;

        MigrationProperties.Export exportCfg = migrationProperties.getExport();
        List<String> columns = columnNamesCsv == null || columnNamesCsv.isEmpty()
                ? Collections.emptyList()
                : Arrays.asList(columnNamesCsv.split(","));

        try {
            if (TableExportPartitioner.PARTITION_TYPE_PK.equals(partitionType)) {
                return DynamicJdbcItemReaderFactory.forPkRange(
                        sourceDataSource,
                        schemaName, tableName, columns, pkColumn,
                        /* minValue= */ 0L, /* maxValue= */ Long.MAX_VALUE, // overridden by step params
                        exportCfg.getChunkSize(),
                        exportCfg.getFetchSize());
            } else {
                return DynamicJdbcItemReaderFactory.forOffset(
                        sourceDataSource,
                        schemaName, tableName, columns,
                        /* offset= */ 0L, /* limit= */ Long.MAX_VALUE,
                        exportCfg.getChunkSize(),
                        exportCfg.getFetchSize());
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to create reader for table: " + tableName, e);
        }
    }

    // ── Step-scoped writer (instantiated per partition) ──────────────────────────

    @Bean
    @StepScope
    public RolloverFlatFileItemWriter exportItemWriter(
            @Value("#{stepExecutionContext['tableName']}") String tableName,
            @Value("#{stepExecutionContext['columnNames']}") String columnNamesCsv,
            @Value("#{stepExecutionContext['outputDir']}") String outputDirStr) {

        if (tableName == null) return null;

        MigrationProperties.Export exportCfg = migrationProperties.getExport();
        MigrationProperties.Csv csvCfg = exportCfg.getCsv();
        String effectiveOutputDir = (outputDirStr != null) ? outputDirStr : exportCfg.getOutputDir();

        Path outputPath = Path.of(effectiveOutputDir, tableName);
        try {
            Files.createDirectories(outputPath.getParent() == null ? Path.of(".") : outputPath.getParent());
            Files.createDirectories(Path.of(effectiveOutputDir));
        } catch (IOException e) {
            throw new RuntimeException("Cannot create output directory: " + effectiveOutputDir, e);
        }

        List<String> columns = columnNamesCsv == null || columnNamesCsv.isEmpty()
                ? Collections.emptyList()
                : Arrays.asList(columnNamesCsv.split(","));

        return new RolloverFlatFileItemWriter(
                Path.of(effectiveOutputDir),
                tableName,
                columns,
                csvCfg.getRolloverSizeMb(),
                csvCfg.getDelimiter().charAt(0),
                csvCfg.getQuoteCharacter(),
                csvCfg.getNullValue());
    }
}

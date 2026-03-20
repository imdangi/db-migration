package com.dbmigration.config;

import com.dbmigration.batch.importjob.CsvFilePartitioner;
import com.dbmigration.batch.importjob.DynamicJdbcBatchItemWriter;
import com.dbmigration.exception.NonRetryableImportException;
import com.dbmigration.listener.ImportJobListener;
import com.dbmigration.listener.ImportStepListener;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.springframework.batch.core.*;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.support.TaskExecutorPartitionHandler;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.batch.item.support.SynchronizedItemStreamReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskExecutor;
import org.springframework.retry.backoff.FixedBackOffPolicy;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Spring Batch import job: reads CSV files from the output directory and
 * inserts all rows into the target MS SQL Server database.
 *
 * <p><b>Architecture:</b>
 * <pre>
 *  importJob
 *    └─ importMasterStep (partitioned – one partition per CSV file)
 *         ├─ partition_1 → workerStep (CsvReader → DynamicJdbcBatchItemWriter)
 *         ├─ partition_2 → workerStep
 *         └─ ...
 * </pre>
 */
@Configuration
@RequiredArgsConstructor
@Slf4j
public class ImportJobConfig {

    private final JobRepository jobRepository;
    private final MigrationProperties migrationProperties;
    private final ImportJobListener importJobListener;
    private final ImportStepListener importStepListener;

    @Qualifier("targetDataSource")
    private final DataSource targetDataSource;

    @Qualifier("targetTransactionManager")
    private final PlatformTransactionManager targetTransactionManager;

    @Qualifier("importTaskExecutor")
    private final TaskExecutor importTaskExecutor;

    // ── Job ─────────────────────────────────────────────────────────────────────

    @Bean(name = "importJob")
    public Job importJob() {
        return new JobBuilder("importJob", jobRepository)
                .listener(importJobListener)
                .start(importMasterStep(Collections.emptyList(), null))
                .build();
    }

    // ── Master step ──────────────────────────────────────────────────────────────

    public Step importMasterStep(List<String> filterTables, String inputDirOverride) {
        MigrationProperties.Import importCfg = migrationProperties.getImportConfig();
        String inputDir = (inputDirOverride != null) ? inputDirOverride : importCfg.getInputDir();
        int gridSize = importCfg.getThreadPoolSize();

        CsvFilePartitioner partitioner = new CsvFilePartitioner(
                Path.of(inputDir), "dbo", filterTables);

        TaskExecutorPartitionHandler partitionHandler = new TaskExecutorPartitionHandler();
        partitionHandler.setTaskExecutor(importTaskExecutor);
        partitionHandler.setStep(importWorkerStep());
        partitionHandler.setGridSize(gridSize);

        return new StepBuilder("importMasterStep", jobRepository)
                .partitioner(importWorkerStep().getName(), partitioner)
                .partitionHandler(partitionHandler)
                .listener(importStepListener)
                .build();
    }

    // ── Worker step ──────────────────────────────────────────────────────────────

    @Bean(name = "importWorkerStep")
    public Step importWorkerStep() {
        MigrationProperties.Import importCfg = migrationProperties.getImportConfig();

        FixedBackOffPolicy backOff = new FixedBackOffPolicy();
        backOff.setBackOffPeriod(importCfg.getRetryBackoffMs());

        return new StepBuilder("importWorkerStep", jobRepository)
                .<Map<String, Object>, Map<String, Object>>chunk(
                        importCfg.getChunkSize(), targetTransactionManager)
                .reader(csvItemReader(null, null, null))
                .writer(csvItemWriter(null, null, null))
                .faultTolerant()
                    .retryLimit(importCfg.getMaxRetry())
                    .retry(Exception.class)
                    .noRetry(NonRetryableImportException.class)
                    .skipLimit(importCfg.getSkipLimit())
                    .skip(Exception.class)
                    .noSkip(NonRetryableImportException.class)
                    .backOffPolicy(backOff)
                .listener(importStepListener)
                .build();
    }

    // ── Step-scoped CSV reader ────────────────────────────────────────────────────

    @Bean
    @StepScope
    public ItemReader<Map<String, Object>> csvItemReader(
            @Value("#{stepExecutionContext['csvFile']}") String csvFilePath,
            @Value("#{stepExecutionContext['tableName']}") String tableName,
            @Value("#{stepExecutionContext['schemaName']}") String schemaName) {

        if (csvFilePath == null) return () -> null;

        MigrationProperties.Csv csvCfg = migrationProperties.getExport().getCsv();

        // Build a thread-safe, resumable CSV item reader
        CsvMapItemReader delegate = new CsvMapItemReader(
                Path.of(csvFilePath), csvCfg.getNullValue(), csvCfg.getDelimiter().charAt(0));

        SynchronizedItemStreamReader<Map<String, Object>> reader = new SynchronizedItemStreamReader<>();
        reader.setDelegate(delegate);
        return reader;
    }

    // ── Step-scoped JDBC writer ───────────────────────────────────────────────────

    @Bean
    @StepScope
    public ItemWriter<Map<String, Object>> csvItemWriter(
            @Value("#{stepExecutionContext['csvFile']}") String csvFilePath,
            @Value("#{stepExecutionContext['tableName']}") String tableName,
            @Value("#{stepExecutionContext['schemaName']}") String schemaName) {

        if (csvFilePath == null || tableName == null) return chunk -> {};

        MigrationProperties.Import importCfg = migrationProperties.getImportConfig();
        MigrationProperties.Csv csvCfg = migrationProperties.getExport().getCsv();

        // Read headers from first line of CSV to know column order
        List<String> headers = readCsvHeaders(Path.of(csvFilePath), csvCfg.getDelimiter().charAt(0));

        DynamicJdbcBatchItemWriter writer = new DynamicJdbcBatchItemWriter(
                targetDataSource,
                schemaName != null ? schemaName : "dbo",
                tableName,
                headers,
                importCfg.getBatchInsertSize(),
                csvCfg.getNullValue());

        if (importCfg.isTruncateBeforeImport()) {
            writer.truncateTable();
        }

        return writer;
    }

    // ── Inner CSV reader ─────────────────────────────────────────────────────────

    /**
     * Resumable Apache Commons CSV reader producing {@code Map<String, Object>} per row.
     */
    public static class CsvMapItemReader implements
            org.springframework.batch.item.ItemStreamReader<Map<String, Object>> {

        private static final String CTX_RECORDS_READ = "csv.records.read";

        private final Path filePath;
        private final String nullMarker;
        private final char delimiter;

        private CSVParser csvParser;
        private Iterator<CSVRecord> iterator;
        private List<String> headers;
        private long recordsRead = 0;

        public CsvMapItemReader(Path filePath, String nullMarker, char delimiter) {
            this.filePath = filePath;
            this.nullMarker = nullMarker;
            this.delimiter = delimiter;
        }

        @Override
        public void open(org.springframework.batch.item.ExecutionContext executionContext)
                throws org.springframework.batch.item.ItemStreamException {
            long skip = executionContext.containsKey(CTX_RECORDS_READ)
                    ? executionContext.getLong(CTX_RECORDS_READ) : 0L;
            try {
                CSVFormat format = CSVFormat.DEFAULT.builder()
                        .setHeader()
                        .setSkipHeaderRecord(true)
                        .setDelimiter(delimiter)
                        .setIgnoreEmptyLines(true)
                        .setTrim(true)
                        .build();

                BufferedReader reader = Files.newBufferedReader(filePath, StandardCharsets.UTF_8);
                csvParser = new CSVParser(reader, format);
                headers = csvParser.getHeaderNames();
                iterator = csvParser.iterator();

                // Skip already-processed records on restart
                for (long i = 0; i < skip && iterator.hasNext(); i++) {
                    iterator.next();
                    recordsRead++;
                }
            } catch (IOException e) {
                throw new org.springframework.batch.item.ItemStreamException(
                        "Cannot open CSV: " + filePath, e);
            }
        }

        @Override
        public Map<String, Object> read() {
            if (iterator == null || !iterator.hasNext()) return null;
            CSVRecord record = iterator.next();
            recordsRead++;

            Map<String, Object> row = new LinkedHashMap<>(headers.size());
            for (String header : headers) {
                String value = record.get(header);
                row.put(header, (value == null || value.equals(nullMarker)) ? null : value);
            }
            return row;
        }

        @Override
        public void update(org.springframework.batch.item.ExecutionContext executionContext) {
            executionContext.putLong(CTX_RECORDS_READ, recordsRead);
        }

        @Override
        public void close() throws org.springframework.batch.item.ItemStreamException {
            try {
                if (csvParser != null) csvParser.close();
            } catch (IOException e) {
                throw new org.springframework.batch.item.ItemStreamException("Cannot close CSV parser", e);
            }
        }
    }

    // ── Utility ──────────────────────────────────────────────────────────────────

    private List<String> readCsvHeaders(Path csvFile, char delimiter) {
        try (BufferedReader reader = Files.newBufferedReader(csvFile, StandardCharsets.UTF_8)) {
            String headerLine = reader.readLine();
            if (headerLine == null) return Collections.emptyList();
            return Arrays.asList(headerLine.split(String.valueOf(delimiter)));
        } catch (IOException e) {
            throw new RuntimeException("Cannot read CSV headers from: " + csvFile, e);
        }
    }
}

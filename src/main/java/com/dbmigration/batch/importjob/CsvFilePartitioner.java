package com.dbmigration.batch.importjob;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;

import java.io.IOException;
import java.nio.file.*;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Partitions the set of CSV files found in the input directory so that each
 * worker step processes exactly one file.
 *
 * <p>Roll-over CSVs ({@code tableName_part_002.csv}, …) for the <em>same</em>
 * table are handed to separate partitions, ensuring a single file per worker.
 */
@Slf4j
@RequiredArgsConstructor
public class CsvFilePartitioner implements Partitioner {

    public static final String KEY_CSV_FILE     = "csvFile";
    public static final String KEY_TABLE_NAME   = "tableName";
    public static final String KEY_SCHEMA_NAME  = "schemaName";

    private final Path inputDir;
    private final String defaultSchema;
    private final List<String> filterTables;   // empty = all

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> partitions = new HashMap<>();

        List<Path> csvFiles = discoverCsvFiles();
        log.info("Found {} CSV file(s) in {}", csvFiles.size(), inputDir);

        for (int i = 0; i < csvFiles.size(); i++) {
            Path file = csvFiles.get(i);
            String rawName = file.getFileName().toString();
            String tableName = extractTableName(rawName);

            if (!filterTables.isEmpty() && !filterTables.contains(tableName)) {
                log.debug("Skipping CSV file {} (not in filter list)", rawName);
                continue;
            }

            String partitionKey = "import_partition_" + (i + 1);
            ExecutionContext ctx = new ExecutionContext();
            ctx.putString(KEY_CSV_FILE, file.toAbsolutePath().toString());
            ctx.putString(KEY_TABLE_NAME, tableName);
            ctx.putString(KEY_SCHEMA_NAME, defaultSchema);

            partitions.put(partitionKey, ctx);
            log.debug("Partition {}: {} → table {}", partitionKey, rawName, tableName);
        }

        return partitions;
    }

    // ── Private helpers ──────────────────────────────────────────────────────────

    private List<Path> discoverCsvFiles() {
        try (Stream<Path> stream = Files.walk(inputDir, 1)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().toLowerCase().endsWith(".csv"))
                    .sorted()
                    .collect(Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException("Cannot list CSV files in: " + inputDir, e);
        }
    }

    /**
     * Strips rollover suffix and {@code .csv} extension.
     * <pre>
     *   orders.csv           → orders
     *   orders_part_002.csv  → orders
     * </pre>
     */
    private String extractTableName(String fileName) {
        String base = fileName.replaceFirst("\\.csv$", "");
        // Remove _part_NNN suffix
        return base.replaceFirst("_part_\\d+$", "");
    }
}

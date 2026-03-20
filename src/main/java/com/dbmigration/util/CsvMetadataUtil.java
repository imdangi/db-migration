package com.dbmigration.util;

import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Utility methods for CSV file discovery and header introspection.
 * Uses Java 8 functional idioms throughout.
 */
@UtilityClass
@Slf4j
public class CsvMetadataUtil {

    /**
     * Discovers all CSV files in {@code dir}, optionally filtered by table names.
     *
     * @param dir          root directory to scan
     * @param tableFilter  if non-empty, only files whose base name matches are returned
     * @return ordered list of matching CSV paths
     */
    public static List<Path> discoverCsvFiles(Path dir, List<String> tableFilter) {
        try (Stream<Path> stream = Files.walk(dir, 1)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().toLowerCase().endsWith(".csv"))
                    .filter(p -> tableFilter.isEmpty()
                            || tableFilter.contains(extractTableName(p.getFileName().toString())))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .collect(Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException("Cannot list CSV files in: " + dir, e);
        }
    }

    /**
     * Reads the header row from a CSV file and returns column names.
     */
    public static List<String> readHeaders(Path csvFile, char delimiter) {
        CSVFormat format = CSVFormat.DEFAULT.builder()
                .setDelimiter(delimiter)
                .build();

        try (BufferedReader reader = Files.newBufferedReader(csvFile, StandardCharsets.UTF_8);
             CSVParser parser = new CSVParser(reader, format)) {

            Iterator<org.apache.commons.csv.CSVRecord> it = parser.iterator();
            if (!it.hasNext()) return Collections.emptyList();

            return it.next().stream().collect(Collectors.toList());
        } catch (IOException e) {
            throw new RuntimeException("Cannot read headers from: " + csvFile, e);
        }
    }

    /**
     * Returns the total line count of a file (excluding header).
     * Uses NIO for memory-efficient streaming.
     */
    public static long countDataLines(Path csvFile) {
        try (Stream<String> lines = Files.lines(csvFile, StandardCharsets.UTF_8)) {
            return Math.max(0, lines.count() - 1); // subtract header line
        } catch (IOException e) {
            log.warn("Cannot count lines in {}: {}", csvFile, e.getMessage());
            return 0;
        }
    }

    /**
     * Groups roll-over CSV files by their table name.
     *
     * <pre>
     *   orders.csv, orders_part_002.csv, orders_part_003.csv  →  "orders" → [...]
     *   products.csv                                           →  "products" → [...]
     * </pre>
     */
    public static Map<String, List<Path>> groupByTable(List<Path> csvFiles) {
        return csvFiles.stream()
                .collect(Collectors.groupingBy(
                        p -> extractTableName(p.getFileName().toString()),
                        TreeMap::new,
                        Collectors.toList()));
    }

    /**
     * Strips rollover suffix and {@code .csv} extension.
     * <pre>
     *   orders.csv           → orders
     *   orders_part_002.csv  → orders
     * </pre>
     */
    public static String extractTableName(String fileName) {
        String base = fileName.replaceFirst("\\.csv$", "");
        return base.replaceFirst("_part_\\d+$", "");
    }

    /**
     * Returns human-readable file size string.
     */
    public static String humanReadableSize(Path file) {
        try {
            long bytes = Files.size(file);
            if (bytes < 1024) return bytes + " B";
            if (bytes < 1024 * 1024) return "%.2f KB".formatted(bytes / 1024.0);
            if (bytes < 1024L * 1024 * 1024) return "%.2f MB".formatted(bytes / (1024.0 * 1024));
            return "%.2f GB".formatted(bytes / (1024.0 * 1024 * 1024));
        } catch (IOException e) {
            return "unknown";
        }
    }
}

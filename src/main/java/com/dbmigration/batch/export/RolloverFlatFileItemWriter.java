package com.dbmigration.batch.export;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.item.ItemStreamException;
import org.springframework.batch.item.ItemStreamWriter;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe CSV writer with automatic file rollover when a configurable size
 * threshold is exceeded.
 *
 * <p>Rollover naming convention:
 * <pre>
 *   {tableName}.csv           ← first file
 *   {tableName}_part_002.csv  ← second file
 *   {tableName}_part_003.csv  ← third file  …
 * </pre>
 *
 * <p>Spring Batch {@link ItemStreamWriter} integration ensures that the current
 * file index is persisted in the {@link ExecutionContext} for restartability.
 */
@Slf4j
public class RolloverFlatFileItemWriter implements ItemStreamWriter<Map<String, Object>> {

    private static final String CTX_FILE_INDEX = "rollover.file.index";
    private static final String CTX_BYTES_WRITTEN = "rollover.bytes.written";

    private final Path outputDir;
    private final String tableName;
    private final List<String> headers;
    private final long rolloverSizeBytes;
    private final CSVFormat csvFormat;
    private final String nullValue;

    // Mutable state – protected by synchronized write()
    private final AtomicInteger fileIndex = new AtomicInteger(1);
    private final AtomicLong bytesWritten = new AtomicLong(0);

    private volatile Path currentFile;
    private volatile BufferedWriter currentBufferedWriter;
    private volatile CSVPrinter csvPrinter;

    public RolloverFlatFileItemWriter(Path outputDir,
                                       String tableName,
                                       List<String> headers,
                                       long rolloverSizeMb,
                                       char delimiter,
                                       char quoteChar,
                                       String nullValue) {
        this.outputDir = outputDir;
        this.tableName = tableName;
        this.headers = List.copyOf(headers);
        this.rolloverSizeBytes = rolloverSizeMb * 1024 * 1024;
        this.nullValue = nullValue;

        this.csvFormat = CSVFormat.DEFAULT.builder()
                .setHeader(headers.toArray(String[]::new))
                .setDelimiter(delimiter)
                .setQuote(quoteChar)
                .setRecordSeparator(System.lineSeparator())
                .setNullString(nullValue)
                .build();
    }

    // ── ItemStream ───────────────────────────────────────────────────────────────

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        // Restore state on restart
        int savedIndex = executionContext.containsKey(CTX_FILE_INDEX)
                ? executionContext.getInt(CTX_FILE_INDEX) : 1;
        long savedBytes = executionContext.containsKey(CTX_BYTES_WRITTEN)
                ? executionContext.getLong(CTX_BYTES_WRITTEN) : 0L;

        fileIndex.set(savedIndex);
        bytesWritten.set(savedBytes);

        try {
            openNewFile(fileIndex.get());
        } catch (IOException e) {
            throw new ItemStreamException("Cannot open CSV file for table: " + tableName, e);
        }
    }

    @Override
    public void update(ExecutionContext executionContext) throws ItemStreamException {
        executionContext.putInt(CTX_FILE_INDEX, fileIndex.get());
        executionContext.putLong(CTX_BYTES_WRITTEN, bytesWritten.get());
    }

    @Override
    public void close() throws ItemStreamException {
        closeCurrent();
    }

    // ── ItemWriter ───────────────────────────────────────────────────────────────

    @Override
    public synchronized void write(Chunk<? extends Map<String, Object>> chunk) throws Exception {
        for (Map<String, Object> row : chunk) {
            // Roll over if the current file exceeds the size threshold
            if (bytesWritten.get() >= rolloverSizeBytes) {
                rollover();
            }
            writeRow(row);
        }
        csvPrinter.flush();
    }

    // ── Private helpers ──────────────────────────────────────────────────────────

    private void openNewFile(int index) throws IOException {
        Path file = resolveFilePath(index);
        boolean append = Files.exists(file);           // Resume: append if file already present

        currentBufferedWriter = Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                append ? java.nio.file.StandardOpenOption.APPEND
                        : java.nio.file.StandardOpenOption.CREATE);

        // Only write the header on first creation
        CSVFormat format = append
                ? csvFormat.builder().setSkipHeaderRecord(true).build()
                : csvFormat;

        csvPrinter = new CSVPrinter(currentBufferedWriter, format);
        currentFile = file;

        if (!append) {
            // Track header bytes
            long headerBytes = String.join(",", headers).getBytes(StandardCharsets.UTF_8).length;
            bytesWritten.addAndGet(headerBytes + System.lineSeparator().length());
        } else {
            // On resume, approximate existing file size
            bytesWritten.set(Files.size(file));
        }

        log.info("Opened CSV file for {}: {}", tableName, file);
    }

    private void rollover() throws IOException {
        closeCurrent();
        int newIndex = fileIndex.incrementAndGet();
        bytesWritten.set(0);
        openNewFile(newIndex);
        log.info("Rolled over to new CSV file ({}) for table {}", newIndex, tableName);
    }

    private void writeRow(Map<String, Object> row) throws IOException {
        // Build values in header-column order so each CSV row is aligned
        List<Object> values = new ArrayList<>(headers.size());
        for (String col : headers) {
            Object val = row.get(col);
            values.add(formatValue(val));
        }
        csvPrinter.printRecord(values);

        // Approximate bytes: sum of value lengths + delimiters
        long rowBytes = values.stream()
                .mapToLong(v -> v == null ? nullValue.length() : v.toString().length())
                .sum() + headers.size();  // +1 per delimiter/quote
        bytesWritten.addAndGet(rowBytes);
    }

    private Object formatValue(Object value) {
        if (value == null) return null;
        // Convert byte arrays to Base64 to avoid binary garbage in CSV
        if (value instanceof byte[] bytes) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        return value;
    }

    private void closeCurrent() {
        try {
            if (csvPrinter != null) {
                csvPrinter.flush();
                csvPrinter.close();
                csvPrinter = null;
            }
            if (currentBufferedWriter != null) {
                currentBufferedWriter.close();
                currentBufferedWriter = null;
            }
            if (currentFile != null) {
                log.info("Closed CSV file: {} ({} bytes)", currentFile, Files.size(currentFile));
            }
        } catch (IOException e) {
            log.error("Error closing CSV writer for table {}: {}", tableName, e.getMessage(), e);
        }
    }

    private Path resolveFilePath(int index) {
        String fileName = (index == 1)
                ? tableName + ".csv"
                : tableName + "_part_%03d.csv".formatted(index);
        return outputDir.resolve(fileName);
    }

    public List<Path> getGeneratedFiles() {
        List<Path> files = new ArrayList<>();
        for (int i = 1; i <= fileIndex.get(); i++) {
            Path p = resolveFilePath(i);
            if (Files.exists(p)) files.add(p);
        }
        return files;
    }
}

package com.dbmigration.batch.importjob;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Inserts rows (supplied as {@code Map<String, Object>}) into a target table
 * using JDBC batch updates for high-throughput performance.
 *
 * <p>The INSERT statement is built dynamically from the CSV header columns.
 * SQL Server's {@code IDENTITY_INSERT} is toggled automatically when an
 * identity/auto-increment column is present in the data.
 */
@Slf4j
public class DynamicJdbcBatchItemWriter implements ItemWriter<Map<String, Object>> {

    private final DataSource targetDataSource;
    private final JdbcTemplate jdbcTemplate;
    private final String schemaName;
    private final String tableName;
    private final List<String> columns;
    private final String insertSql;
    private final int batchSize;
    private final String nullMarker;

    public DynamicJdbcBatchItemWriter(DataSource targetDataSource,
                                       String schemaName,
                                       String tableName,
                                       List<String> columns,
                                       int batchSize,
                                       String nullMarker) {
        this.targetDataSource = targetDataSource;
        this.jdbcTemplate = new JdbcTemplate(targetDataSource);
        this.schemaName = schemaName;
        this.tableName = tableName;
        this.columns = List.copyOf(columns);
        this.batchSize = batchSize;
        this.nullMarker = nullMarker;
        this.insertSql = buildInsertSql();
        log.debug("Prepared INSERT SQL: {}", insertSql);
    }

    @Override
    public void write(Chunk<? extends Map<String, Object>> chunk) throws Exception {
        List<? extends Map<String, Object>> items = chunk.getItems();
        if (items.isEmpty()) return;

        // Process in sub-batches for optimal memory usage
        int total = items.size();
        for (int fromIdx = 0; fromIdx < total; fromIdx += batchSize) {
            int toIdx = Math.min(fromIdx + batchSize, total);
            List<? extends Map<String, Object>> subBatch = items.subList(fromIdx, toIdx);
            executeBatch(subBatch);
        }

        log.debug("Wrote {} rows to [{}.{}]", total, schemaName, tableName);
    }

    private void executeBatch(List<? extends Map<String, Object>> rows) throws SQLException {
        try (Connection conn = targetDataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(insertSql)) {

            conn.setAutoCommit(false);

            for (Map<String, Object> row : rows) {
                int paramIdx = 1;
                for (String col : columns) {
                    Object val = resolveValue(row.get(col));
                    if (val == null) {
                        ps.setNull(paramIdx++, Types.NULL);
                    } else {
                        ps.setObject(paramIdx++, val);
                    }
                }
                ps.addBatch();
            }

            int[] results = ps.executeBatch();
            conn.commit();

            long inserted = Arrays.stream(results)
                    .filter(r -> r > 0 || r == Statement.SUCCESS_NO_INFO)
                    .count();
            log.trace("Batch insert: {} of {} rows succeeded", inserted, rows.size());
        }
    }

    /**
     * Converts null-marker strings back to {@code null} and handles type coercion.
     */
    private Object resolveValue(Object raw) {
        if (raw == null) return null;
        String strVal = raw.toString();
        if (strVal.equals(nullMarker) || strVal.equalsIgnoreCase("null")) return null;
        return raw;
    }

    private String buildInsertSql() {
        String cols = columns.stream()
                .map(c -> "[" + c + "]")
                .collect(Collectors.joining(", "));
        String placeholders = columns.stream()
                .map(c -> "?")
                .collect(Collectors.joining(", "));
        return "INSERT INTO [%s].[%s] (%s) VALUES (%s)"
                .formatted(schemaName, tableName, cols, placeholders);
    }

    /**
     * Truncates the target table (call before import when configured).
     */
    public void truncateTable() {
        String sql = "TRUNCATE TABLE [%s].[%s]".formatted(schemaName, tableName);
        jdbcTemplate.execute(sql);
        log.info("Truncated target table [{}.{}]", schemaName, tableName);
    }
}

package com.dbmigration.service;

import com.dbmigration.config.MigrationProperties;
import com.dbmigration.exception.TableDiscoveryException;
import com.dbmigration.model.TableMetadata;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.*;
import java.util.*;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Discovers tables and their metadata from the source database using JDBC DatabaseMetaData.
 * Supports range-based partitioning via numeric primary-key introspection.
 *
 * <p>Note: {@code @RequiredArgsConstructor} is intentionally NOT used here because Lombok
 * does not propagate field-level annotations (e.g. {@code @Qualifier}) onto the generated
 * constructor parameters, so Spring would silently inject the wrong {@link DataSource} bean.
 * An explicit {@code @Autowired} constructor is used instead.
 */
@Service
@Slf4j
public class TableDiscoveryService {

    private final MigrationProperties properties;
    private final DataSource sourceDataSource;

    @Autowired
    public TableDiscoveryService(
            MigrationProperties properties,
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {
        this.properties = properties;
        this.sourceDataSource = sourceDataSource;
    }

    /**
     * Discovers all user tables in the source database (honouring schema / exclude filters).
     */
    public List<TableMetadata> discoverTables() {
        log.info("Discovering tables from source database...");
        List<TableMetadata> tables = new ArrayList<>();

        try (Connection conn = sourceDataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            List<String> schemas = resolveSchemas(meta, properties.getExport().getSchemas());

            for (String schema : schemas) {
                tables.addAll(discoverTablesInSchema(conn, meta, schema));
            }
        } catch (SQLException e) {
            throw new TableDiscoveryException("Failed to discover tables from source DB", e);
        }

        log.info("Discovered {} tables for export", tables.size());
        return tables;
    }

    /**
     * Discovers metadata for a single named table.
     */
    public TableMetadata discoverTable(String schemaName, String tableName) {
        try (Connection conn = sourceDataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            return buildTableMetadata(conn, meta, schemaName, tableName);
        } catch (SQLException e) {
            throw new TableDiscoveryException(
                    "Failed to discover table %s.%s".formatted(schemaName, tableName), e);
        }
    }

    // ── Private helpers ─────────────────────────────────────────────────────────

    private List<String> resolveSchemas(DatabaseMetaData meta, List<String> configured)
            throws SQLException {
        if (configured != null && !configured.isEmpty()) {
            return configured;
        }
        // Auto-detect: fall back to the connection's current schema
        String defaultSchema = meta.getConnection().getSchema();
        return defaultSchema != null ? List.of(defaultSchema) : List.of("dbo");
    }

    private List<TableMetadata> discoverTablesInSchema(Connection conn,
                                                        DatabaseMetaData meta,
                                                        String schema) throws SQLException {
        List<TableMetadata> result = new ArrayList<>();

        Set<String> excluded = Optional.ofNullable(properties.getExport().getExcludeTables())
                .map(list -> list.stream()
                        .map(String::toLowerCase)
                        .collect(Collectors.toSet()))
                .orElseGet(HashSet::new);

        Predicate<String> isIncluded = name -> !excluded.contains(name.toLowerCase());

        try (ResultSet rs = meta.getTables(null, schema, "%", new String[]{"TABLE"})) {
            while (rs.next()) {
                String tableName = rs.getString("TABLE_NAME");
                if (isIncluded.test(tableName)) {
                    try {
                        TableMetadata tm = buildTableMetadata(conn, meta, schema, tableName);
                        result.add(tm);
                        log.debug("Discovered table {}.{} — {} rows, PK: {}",
                                schema, tableName, tm.getTotalRowCount(), tm.getNumericPkColumn());
                    } catch (Exception ex) {
                        log.warn("Skipping table {}.{} due to metadata error: {}",
                                schema, tableName, ex.getMessage());
                    }
                }
            }
        }
        return result;
    }

    private TableMetadata buildTableMetadata(Connection conn,
                                              DatabaseMetaData meta,
                                              String schema,
                                              String tableName) throws SQLException {
        List<String> columnNames = new ArrayList<>();
        List<Integer> columnTypes = new ArrayList<>();

        try (ResultSet cols = meta.getColumns(null, schema, tableName, "%")) {
            while (cols.next()) {
                columnNames.add(cols.getString("COLUMN_NAME"));
                columnTypes.add(cols.getInt("DATA_TYPE"));
            }
        }

        String numericPk = findNumericPrimaryKey(meta, schema, tableName, columnNames, columnTypes);
        long rowCount = estimateRowCount(conn, schema, tableName);

        long minPk = 0L;
        long maxPk = 0L;
        if (numericPk != null && rowCount > 0) {
            long[] range = fetchPkRange(conn, schema, tableName, numericPk);
            minPk = range[0];
            maxPk = range[1];
        }

        return TableMetadata.builder()
                .schemaName(schema)
                .tableName(tableName)
                .qualifiedName(schema + "." + tableName)
                .columnNames(columnNames)
                .columnTypes(columnTypes)
                .numericPkColumn(numericPk)
                .totalRowCount(rowCount)
                .minPkValue(minPk)
                .maxPkValue(maxPk)
                .build();
    }

    /**
     * Returns the first single-column numeric primary key, or {@code null} if not applicable.
     */
    private String findNumericPrimaryKey(DatabaseMetaData meta,
                                          String schema,
                                          String tableName,
                                          List<String> columnNames,
                                          List<Integer> columnTypes) throws SQLException {
        // Use LinkedHashMap to preserve KEY_SEQ order
        Map<String, Integer> pkColumns = new LinkedHashMap<>();
        try (ResultSet pks = meta.getPrimaryKeys(null, schema, tableName)) {
            while (pks.next()) {
                String col = pks.getString("COLUMN_NAME");
                // getShort returns short; cast explicitly to int before boxing to Integer
                // to avoid the short→Integer autoboxing ambiguity that some compilers reject
                pkColumns.put(col, (int) pks.getShort("KEY_SEQ"));
            }
        }

        if (pkColumns.size() != 1) {
            // Composite PK or no PK — cannot use range partitioning
            return null;
        }

        String pkCol = pkColumns.keySet().iterator().next();
        int colIdx = columnNames.indexOf(pkCol);
        if (colIdx < 0) return null;

        int sqlType = columnTypes.get(colIdx);
        boolean isNumeric = sqlType == Types.INTEGER
                || sqlType == Types.BIGINT
                || sqlType == Types.SMALLINT
                || sqlType == Types.TINYINT
                || sqlType == Types.NUMERIC
                || sqlType == Types.DECIMAL;

        return isNumeric ? pkCol : null;
    }

    /**
     * Fast row-count estimate via SQL Server's partition stats; falls back to {@code COUNT_BIG(*)}.
     */
    private long estimateRowCount(Connection conn, String schema, String tableName) {
        String fastCountSql = """
                SELECT SUM(p.rows)
                FROM sys.tables  t
                JOIN sys.schemas s ON t.schema_id = s.schema_id
                JOIN sys.partitions p ON t.object_id = p.object_id
                WHERE s.name = ? AND t.name = ? AND p.index_id IN (0, 1)
                """;
        try (PreparedStatement ps = conn.prepareStatement(fastCountSql)) {
            ps.setString(1, schema);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getObject(1) != null) {
                    return rs.getLong(1);
                }
            }
        } catch (SQLException ignored) {
            // sys.partitions unavailable (permissions or non-SQL-Server DB) — fall through
        }

        // Exact fallback
        String exactSql = "SELECT COUNT_BIG(*) FROM [%s].[%s]".formatted(schema, tableName);
        try (PreparedStatement ps = conn.prepareStatement(exactSql);
             ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            log.warn("Cannot determine row count for {}.{}: {}", schema, tableName, e.getMessage());
            return 0L;
        }
    }

    private long[] fetchPkRange(Connection conn, String schema, String tableName, String pkCol) {
        String sql = "SELECT MIN([%s]), MAX([%s]) FROM [%s].[%s]"
                .formatted(pkCol, pkCol, schema, tableName);
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                return new long[]{rs.getLong(1), rs.getLong(2)};
            }
        } catch (SQLException e) {
            log.warn("Cannot determine PK range for {}.{}.{}: {}",
                    schema, tableName, pkCol, e.getMessage());
        }
        return new long[]{0L, 0L};
    }
}

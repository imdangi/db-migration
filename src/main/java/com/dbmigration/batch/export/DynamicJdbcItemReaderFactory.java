package com.dbmigration.batch.export;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.database.JdbcPagingItemReader;
import org.springframework.batch.item.database.Order;
import org.springframework.batch.item.database.support.SqlServerPagingQueryProvider;
import org.springframework.jdbc.core.ColumnMapRowMapper;

import javax.sql.DataSource;
import java.util.*;

/**
 * Factory that creates a pre-configured {@link JdbcPagingItemReader} reading
 * all columns of a given table as {@code Map<String, Object>}.
 *
 * <p>Two modes are supported:
 * <ul>
 *   <li><b>PK-range mode</b>: {@code WHERE pk BETWEEN :minValue AND :maxValue}</li>
 *   <li><b>Offset mode</b>: relies on the paging provider's built-in OFFSET/FETCH</li>
 * </ul>
 *
 * <p>SQL Server's {@link SqlServerPagingQueryProvider} is used to generate
 * efficient {@code OFFSET … FETCH NEXT …} paging SQL.
 */
@Slf4j
public class DynamicJdbcItemReaderFactory {

    private DynamicJdbcItemReaderFactory() {}

    /**
     * Builds a paging reader for a PK-range partition.
     */
    public static JdbcPagingItemReader<Map<String, Object>> forPkRange(
            DataSource dataSource,
            String schemaName,
            String tableName,
            List<String> columns,
            String pkColumn,
            long minValue,
            long maxValue,
            int pageSize,
            int fetchSize) throws Exception {

        SqlServerPagingQueryProvider provider = new SqlServerPagingQueryProvider();
        provider.setSelectClause(buildSelectClause(columns));
        provider.setFromClause("FROM [%s].[%s] WITH (NOLOCK)".formatted(schemaName, tableName));
        provider.setWhereClause("WHERE [%s] BETWEEN :minValue AND :maxValue".formatted(pkColumn));
        provider.setSortKeys(Map.of(pkColumn, Order.ASCENDING));
        // Spring Batch 5: init() requires a DataSource to introspect DB product name
        provider.init(dataSource);

        Map<String, Object> params = Map.of("minValue", minValue, "maxValue", maxValue);

        return buildReader(dataSource, provider, params, pageSize, fetchSize,
                "%s.%s[%d-%d]".formatted(schemaName, tableName, minValue, maxValue));
    }

    /**
     * Builds a paging reader for an OFFSET-based partition.
     */
    public static JdbcPagingItemReader<Map<String, Object>> forOffset(
            DataSource dataSource,
            String schemaName,
            String tableName,
            List<String> columns,
            long offset,
            long limit,
            int pageSize,
            int fetchSize) throws Exception {

        // Determine a stable sort column — use (SELECT NULL) if no ordering exists
        // to avoid non-deterministic paging
        String sortColumn = columns.isEmpty() ? "(SELECT NULL)" : columns.get(0);

        SqlServerPagingQueryProvider provider = new SqlServerPagingQueryProvider();
        provider.setSelectClause(buildSelectClause(columns));
        provider.setFromClause("FROM [%s].[%s] WITH (NOLOCK)".formatted(schemaName, tableName));
        // Offset partitions use the paging reader's built-in OFFSET; we cap via maxItemCount
        provider.setSortKeys(Map.of(sortColumn, Order.ASCENDING));
        // Spring Batch 5: init() requires a DataSource to introspect DB product name
        provider.init(dataSource);

        JdbcPagingItemReader<Map<String, Object>> reader =
                buildReader(dataSource, provider, Collections.emptyMap(), pageSize, fetchSize,
                        "%s.%s[offset=%d,limit=%d]".formatted(schemaName, tableName, offset, limit));

        // Set the starting offset on the reader (Spring Batch internal mechanism)
        if (offset > 0) {
            reader.setCurrentItemCount((int) Math.min(offset, Integer.MAX_VALUE));
        }
        reader.setMaxItemCount((int) Math.min(limit, Integer.MAX_VALUE));

        return reader;
    }

    // ── Helpers ──────────────────────────────────────────────────────────────────

    private static JdbcPagingItemReader<Map<String, Object>> buildReader(
            DataSource dataSource,
            SqlServerPagingQueryProvider provider,
            Map<String, Object> params,
            int pageSize,
            int fetchSize,
            String name) throws Exception {

        JdbcPagingItemReader<Map<String, Object>> reader = new JdbcPagingItemReader<>();
        reader.setName(name);
        reader.setDataSource(dataSource);
        reader.setQueryProvider(provider);
        reader.setRowMapper(new ColumnMapRowMapper());
        reader.setPageSize(pageSize);
        reader.setFetchSize(fetchSize);
        reader.setSaveState(true);  // Enables restart from last checkpoint

        if (!params.isEmpty()) {
            reader.setParameterValues(params);
        }

        reader.afterPropertiesSet();
        log.debug("Created JDBC paging reader: {}", name);
        return reader;
    }

    private static String buildSelectClause(List<String> columns) {
        if (columns.isEmpty()) return "SELECT *";
        return "SELECT " + columns.stream()
                .map(c -> "[" + c + "]")
                .reduce((a, b) -> a + ", " + b)
                .orElse("*");
    }
}

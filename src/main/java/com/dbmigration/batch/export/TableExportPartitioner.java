package com.dbmigration.batch.export;

import com.dbmigration.config.MigrationProperties;
import com.dbmigration.model.TableMetadata;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;

import java.util.HashMap;
import java.util.Map;

/**
 * Partitions a single table's data into N equal (or near-equal) ranges.
 *
 * <p><b>Strategy:</b>
 * <ul>
 *   <li>If the table has a numeric PK: partition by [minPk … maxPk] range.</li>
 *   <li>Otherwise: partition by OFFSET / FETCH paging.</li>
 * </ul>
 *
 * <p>Each partition stores its parameters in the {@link ExecutionContext} so that
 * the worker step can read exactly its slice.
 */
@Slf4j
@RequiredArgsConstructor
public class TableExportPartitioner implements Partitioner {

    public static final String KEY_TABLE_METADATA = "tableMetadata";
    public static final String KEY_MIN_VALUE      = "minValue";
    public static final String KEY_MAX_VALUE      = "maxValue";
    public static final String KEY_OFFSET         = "offset";
    public static final String KEY_LIMIT          = "limit";
    public static final String KEY_PARTITION_TYPE = "partitionType";
    public static final String KEY_PARTITION_NAME = "partitionName";
    public static final String KEY_OUTPUT_DIR     = "outputDir";

    public static final String PARTITION_TYPE_PK     = "PK_RANGE";
    public static final String PARTITION_TYPE_OFFSET = "OFFSET";

    private final TableMetadata tableMetadata;
    private final String outputDir;
    private final MigrationProperties properties;

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> partitions = new HashMap<>();
        long totalRows = tableMetadata.getTotalRowCount();
        int chunkSize = properties.getExport().getChunkSize();

        if (totalRows == 0) {
            // Single empty partition so the step still runs and writes a header-only CSV
            ExecutionContext ctx = new ExecutionContext();
            populateCommon(ctx, "partition_1");
            ctx.putString(KEY_PARTITION_TYPE, PARTITION_TYPE_OFFSET);
            ctx.putLong(KEY_OFFSET, 0);
            ctx.putLong(KEY_LIMIT, 0);
            partitions.put("partition_1", ctx);
            return partitions;
        }

        if (tableMetadata.isPartitionableByPk()) {
            return buildPkRangePartitions(gridSize);
        } else {
            return buildOffsetPartitions(gridSize, totalRows, chunkSize);
        }
    }

    /**
     * Splits [minPk … maxPk] into gridSize equal ranges.
     */
    private Map<String, ExecutionContext> buildPkRangePartitions(int gridSize) {
        Map<String, ExecutionContext> partitions = new HashMap<>();
        long minPk = tableMetadata.getMinPkValue();
        long maxPk = tableMetadata.getMaxPkValue();
        long range = maxPk - minPk;
        long step = Math.max(1, range / gridSize);

        long currentMin = minPk;
        int partIndex = 1;

        while (currentMin <= maxPk) {
            long currentMax = Math.min(currentMin + step - 1, maxPk);
            String name = "partition_%d".formatted(partIndex++);

            ExecutionContext ctx = new ExecutionContext();
            populateCommon(ctx, name);
            ctx.putString(KEY_PARTITION_TYPE, PARTITION_TYPE_PK);
            ctx.putLong(KEY_MIN_VALUE, currentMin);
            ctx.putLong(KEY_MAX_VALUE, currentMax);

            partitions.put(name, ctx);
            currentMin = currentMax + 1;
        }

        log.info("Table {} → {} PK-range partitions [{} … {}]",
                tableMetadata.getQualifiedName(), partitions.size(), minPk, maxPk);
        return partitions;
    }

    /**
     * Splits by OFFSET / FETCH for tables without a numeric PK.
     */
    private Map<String, ExecutionContext> buildOffsetPartitions(int gridSize,
                                                                 long totalRows,
                                                                 int chunkSize) {
        Map<String, ExecutionContext> partitions = new HashMap<>();
        // Use gridSize to divide total rows, but ensure each slice is at least chunkSize
        long rowsPerPartition = Math.max((long) Math.ceil((double) totalRows / gridSize), chunkSize);
        long offset = 0;
        int partIndex = 1;

        while (offset < totalRows) {
            long limit = Math.min(rowsPerPartition, totalRows - offset);
            String name = "partition_%d".formatted(partIndex++);

            ExecutionContext ctx = new ExecutionContext();
            populateCommon(ctx, name);
            ctx.putString(KEY_PARTITION_TYPE, PARTITION_TYPE_OFFSET);
            ctx.putLong(KEY_OFFSET, offset);
            ctx.putLong(KEY_LIMIT, rowsPerPartition);

            partitions.put(name, ctx);
            offset += limit;
        }

        log.info("Table {} → {} OFFSET partitions (totalRows={})",
                tableMetadata.getQualifiedName(), partitions.size(), totalRows);
        return partitions;
    }

    private void populateCommon(ExecutionContext ctx, String partitionName) {
        // Store serializable-safe fields (TableMetadata is NOT serializable by default
        // so we store individual fields)
        ctx.putString("tableName", tableMetadata.getTableName());
        ctx.putString("schemaName", tableMetadata.getSchemaName());
        ctx.putString("qualifiedName", tableMetadata.getQualifiedName());
        ctx.putString("columnNames", String.join(",", tableMetadata.getColumnNames()));
        ctx.putString("numericPkColumn",
                tableMetadata.getNumericPkColumn() == null ? "" : tableMetadata.getNumericPkColumn());
        ctx.putLong("totalRowCount", tableMetadata.getTotalRowCount());
        ctx.putString(KEY_PARTITION_NAME, partitionName);
        ctx.putString(KEY_OUTPUT_DIR, outputDir);
    }
}

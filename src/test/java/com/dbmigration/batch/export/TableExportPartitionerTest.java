package com.dbmigration.batch.export;

import com.dbmigration.config.MigrationProperties;
import com.dbmigration.model.TableMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.batch.item.ExecutionContext;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

class TableExportPartitionerTest {

    private final MigrationProperties properties = buildProperties();

    @Test
    @DisplayName("Should create PK-range partitions for table with numeric PK")
    void shouldPartitionByPkRange() {
        TableMetadata table = TableMetadata.builder()
                .schemaName("dbo")
                .tableName("Orders")
                .qualifiedName("dbo.Orders")
                .columnNames(List.of("OrderId", "Name"))
                .columnTypes(List.of(4, 12))
                .numericPkColumn("OrderId")
                .totalRowCount(100_000)
                .minPkValue(1)
                .maxPkValue(100_000)
                .build();

        TableExportPartitioner partitioner = new TableExportPartitioner(
                table, "./output", properties);

        Map<String, ExecutionContext> partitions = partitioner.partition(8);

        assertThat(partitions).hasSizeBetween(1, 10);
        partitions.values().forEach(ctx -> {
            assertThat(ctx.getString(TableExportPartitioner.KEY_PARTITION_TYPE))
                    .isEqualTo(TableExportPartitioner.PARTITION_TYPE_PK);
            assertThat(ctx.getLong(TableExportPartitioner.KEY_MIN_VALUE))
                    .isLessThanOrEqualTo(ctx.getLong(TableExportPartitioner.KEY_MAX_VALUE));
        });
    }

    @Test
    @DisplayName("Should create OFFSET partitions for table without numeric PK")
    void shouldPartitionByOffset() {
        TableMetadata table = TableMetadata.builder()
                .schemaName("dbo")
                .tableName("AuditLog")
                .qualifiedName("dbo.AuditLog")
                .columnNames(List.of("Message"))
                .columnTypes(List.of(12))
                .numericPkColumn(null)
                .totalRowCount(50_000)
                .build();

        TableExportPartitioner partitioner = new TableExportPartitioner(
                table, "./output", properties);

        Map<String, ExecutionContext> partitions = partitioner.partition(4);

        assertThat(partitions).isNotEmpty();
        partitions.values().forEach(ctx ->
                assertThat(ctx.getString(TableExportPartitioner.KEY_PARTITION_TYPE))
                        .isEqualTo(TableExportPartitioner.PARTITION_TYPE_OFFSET));
    }

    @Test
    @DisplayName("Should return single empty partition for zero-row table")
    void shouldHandleEmptyTable() {
        TableMetadata table = TableMetadata.builder()
                .schemaName("dbo").tableName("Empty")
                .qualifiedName("dbo.Empty")
                .columnNames(List.of("id"))
                .columnTypes(List.of(4))
                .totalRowCount(0)
                .build();

        TableExportPartitioner partitioner = new TableExportPartitioner(
                table, "./output", properties);

        Map<String, ExecutionContext> partitions = partitioner.partition(8);

        assertThat(partitions).hasSize(1);
        assertThat(partitions.get("partition_1").getLong("totalRowCount")).isZero();
    }

    private MigrationProperties buildProperties() {
        MigrationProperties p = new MigrationProperties();
        MigrationProperties.Export e = new MigrationProperties.Export();
        e.setChunkSize(5000);
        e.setThreadPoolSize(8);
        p.setExport(e);
        return p;
    }
}

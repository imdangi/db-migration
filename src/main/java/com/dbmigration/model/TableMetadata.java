package com.dbmigration.model;

import lombok.Builder;
import lombok.Data;

import java.util.List;

/**
 * Describes a database table discovered from source DatabaseMetaData.
 */
@Data
@Builder
public class TableMetadata {

    /** Schema that owns the table (e.g. {@code dbo}). */
    private String schemaName;

    /** Table name without schema prefix. */
    private String tableName;

    /** Fully qualified name: {@code schema.table}. */
    private String qualifiedName;

    /** Ordered list of column names as returned by JDBC metadata. */
    private List<String> columnNames;

    /** Column data-types (java.sql.Types constants). */
    private List<Integer> columnTypes;

    /** Name of the numeric primary-key column (used for range partitioning). May be null. */
    private String numericPkColumn;

    /** Estimated total row count from sys.dm_db_partition_stats or COUNT(*). */
    private long totalRowCount;

    /** MIN value of the numeric PK (for range partitioning). */
    private long minPkValue;

    /** MAX value of the numeric PK (for range partitioning). */
    private long maxPkValue;

    /** True when the table has a numeric PK that can be used for range partitioning. */
    public boolean isPartitionableByPk() {
        return numericPkColumn != null && maxPkValue > minPkValue;
    }

    public String getFullTableName() {
        return schemaName != null ? schemaName + "." + tableName : tableName;
    }
}

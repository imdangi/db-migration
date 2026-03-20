package com.dbmigration.service;

import com.dbmigration.config.MigrationProperties;
import com.dbmigration.model.TableMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;

import javax.sql.DataSource;
import java.sql.*;
import java.util.List;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TableDiscoveryServiceTest {

    @Mock private DataSource sourceDataSource;
    @Mock private Connection connection;
    @Mock private DatabaseMetaData databaseMetaData;
    @Mock private ResultSet tablesRs;
    @Mock private ResultSet columnsRs;
    @Mock private ResultSet primaryKeysRs;
    @Mock private PreparedStatement preparedStatement;
    @Mock private ResultSet countRs;

    // TableDiscoveryService now has an explicit constructor — instantiate directly
    // rather than relying on @InjectMocks, which uses field injection and can't
    // distinguish between the two DataSource beans.
    private TableDiscoveryService tableDiscoveryService;

    @BeforeEach
    void setup() throws Exception {
        MigrationProperties properties = new MigrationProperties();
        MigrationProperties.Export exportCfg = new MigrationProperties.Export();
        exportCfg.setSchemas(List.of("dbo"));
        exportCfg.setExcludeTables(List.of("sysdiagrams"));
        properties.setExport(exportCfg);

        // Use the explicit constructor — no reflection hacks needed
        tableDiscoveryService = new TableDiscoveryService(properties, sourceDataSource);

        // Common stubs used by every test
        when(sourceDataSource.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(databaseMetaData);
        // NOTE: connection.getSchema() and databaseMetaData.getConnection() are ONLY
        // needed when schemas list is empty (auto-detect path). Since we configure
        // List.of("dbo") above, resolveSchemas() returns early and those two calls
        // are never made. Stubbing them here would cause UnnecessaryStubbingException
        // in tests that don't trigger the auto-detect path.
    }

    @Test
    @DisplayName("Should discover tables and exclude sysdiagrams")
    void shouldDiscoverTablesAndExclude() throws Exception {
        // Arrange — two tables: Orders (kept), sysdiagrams (excluded)
        when(databaseMetaData.getTables(any(), eq("dbo"), eq("%"), eq(new String[]{"TABLE"})))
                .thenReturn(tablesRs);
        when(tablesRs.next()).thenReturn(true, true, false);
        when(tablesRs.getString("TABLE_NAME")).thenReturn("Orders", "sysdiagrams");

        // Columns for Orders
        when(databaseMetaData.getColumns(any(), eq("dbo"), eq("Orders"), eq("%")))
                .thenReturn(columnsRs);
        when(columnsRs.next()).thenReturn(true, true, false);
        when(columnsRs.getString("COLUMN_NAME")).thenReturn("OrderId", "CustomerName");
        when(columnsRs.getInt("DATA_TYPE")).thenReturn(Types.INTEGER, Types.VARCHAR);

        // PK for Orders — single numeric PK column
        when(databaseMetaData.getPrimaryKeys(any(), eq("dbo"), eq("Orders")))
                .thenReturn(primaryKeysRs);
        when(primaryKeysRs.next()).thenReturn(true, false);
        when(primaryKeysRs.getString("COLUMN_NAME")).thenReturn("OrderId");
        when(primaryKeysRs.getShort("KEY_SEQ")).thenReturn((short) 1);

        // All PreparedStatement calls (row count + PK range) share the same mock.
        // countRs.next() must return true TWICE:
        //   call 1 — estimateRowCount (sys.partitions fast path)
        //   call 2 — fetchPkRange (MIN/MAX query)
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeQuery()).thenReturn(countRs);
        when(countRs.next()).thenReturn(true, true, false);
        when(countRs.getObject(1)).thenReturn(5000L);    // non-null check in estimateRowCount
        when(countRs.getLong(1)).thenReturn(5000L, 1L);  // rowCount=5000, minPk=1
        when(countRs.getLong(2)).thenReturn(5000L);      // maxPk=5000  → maxPk(5000) > minPk(1) ✓

        // Act
        List<TableMetadata> tables = tableDiscoveryService.discoverTables();

        // Assert
        assertThat(tables).hasSize(1);
        TableMetadata tm = tables.get(0);
        assertThat(tm.getTableName()).isEqualTo("Orders");
        assertThat(tm.getNumericPkColumn()).isEqualTo("OrderId");
        assertThat(tm.isPartitionableByPk()).isTrue();   // maxPk(5000) > minPk(1)
        assertThat(tm.getColumnNames()).containsExactly("OrderId", "CustomerName");
    }

    @Test
    @DisplayName("Should handle table with no numeric PK as non-partitionable")
    void shouldHandleNoPkTable() throws Exception {
        when(databaseMetaData.getTables(any(), eq("dbo"), eq("%"), eq(new String[]{"TABLE"})))
                .thenReturn(tablesRs);
        when(tablesRs.next()).thenReturn(true, false);
        when(tablesRs.getString("TABLE_NAME")).thenReturn("AuditLog");

        when(databaseMetaData.getColumns(any(), eq("dbo"), eq("AuditLog"), eq("%")))
                .thenReturn(columnsRs);
        when(columnsRs.next()).thenReturn(true, false);
        when(columnsRs.getString("COLUMN_NAME")).thenReturn("Message");
        when(columnsRs.getInt("DATA_TYPE")).thenReturn(Types.VARCHAR);

        // No PK at all — size() == 0, so findNumericPrimaryKey returns null immediately
        when(databaseMetaData.getPrimaryKeys(any(), eq("dbo"), eq("AuditLog")))
                .thenReturn(primaryKeysRs);
        when(primaryKeysRs.next()).thenReturn(false);

        // Row count only — fetchPkRange is never called when numericPk is null
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeQuery()).thenReturn(countRs);
        when(countRs.next()).thenReturn(true, false);
        when(countRs.getObject(1)).thenReturn(1000L);
        when(countRs.getLong(1)).thenReturn(1000L);

        // Act
        List<TableMetadata> tables = tableDiscoveryService.discoverTables();

        // Assert
        assertThat(tables).hasSize(1);
        assertThat(tables.get(0).getNumericPkColumn()).isNull();
        assertThat(tables.get(0).isPartitionableByPk()).isFalse();
    }
}

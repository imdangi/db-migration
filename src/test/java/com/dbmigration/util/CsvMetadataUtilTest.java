package com.dbmigration.util;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

import static org.assertj.core.api.Assertions.*;

class CsvMetadataUtilTest {

    @TempDir Path tempDir;

    @Test
    @DisplayName("extractTableName should strip .csv and rollover suffix")
    void shouldExtractTableName() {
        assertThat(CsvMetadataUtil.extractTableName("orders.csv")).isEqualTo("orders");
        assertThat(CsvMetadataUtil.extractTableName("orders_part_002.csv")).isEqualTo("orders");
        assertThat(CsvMetadataUtil.extractTableName("customer_data_part_010.csv")).isEqualTo("customer_data");
    }

    @Test
    @DisplayName("readHeaders should return header columns from CSV")
    void shouldReadHeaders() throws IOException {
        Path csv = tempDir.resolve("test.csv");
        Files.writeString(csv, "id,name,amount\n1,Widget,99.99\n", StandardCharsets.UTF_8);

        List<String> headers = CsvMetadataUtil.readHeaders(csv, ',');
        assertThat(headers).containsExactly("id", "name", "amount");
    }

    @Test
    @DisplayName("countDataLines should return number of data rows (excluding header)")
    void shouldCountDataLines() throws IOException {
        Path csv = tempDir.resolve("data.csv");
        Files.writeString(csv, "id,name\n1,A\n2,B\n3,C\n", StandardCharsets.UTF_8);

        long count = CsvMetadataUtil.countDataLines(csv);
        assertThat(count).isEqualTo(3);
    }

    @Test
    @DisplayName("discoverCsvFiles should find all CSVs and filter by table name")
    void shouldDiscoverAndFilterCsvFiles() throws IOException {
        Files.writeString(tempDir.resolve("orders.csv"), "id\n1\n", StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("orders_part_002.csv"), "id\n2\n", StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("products.csv"), "id\n3\n", StandardCharsets.UTF_8);

        // No filter
        List<Path> all = CsvMetadataUtil.discoverCsvFiles(tempDir, Collections.emptyList());
        assertThat(all).hasSize(3);

        // Filter by table
        List<Path> ordersOnly = CsvMetadataUtil.discoverCsvFiles(tempDir, List.of("orders"));
        assertThat(ordersOnly).hasSize(2);
        ordersOnly.forEach(p -> assertThat(p.getFileName().toString()).startsWith("orders"));
    }

    @Test
    @DisplayName("groupByTable should group rollover files under same table key")
    void shouldGroupRolloverFiles() throws IOException {
        Path f1 = tempDir.resolve("orders.csv");
        Path f2 = tempDir.resolve("orders_part_002.csv");
        Path f3 = tempDir.resolve("products.csv");
        for (Path p : List.of(f1, f2, f3)) Files.writeString(p, "id\n1\n", StandardCharsets.UTF_8);

        Map<String, List<Path>> grouped = CsvMetadataUtil.groupByTable(List.of(f1, f2, f3));

        assertThat(grouped).containsOnlyKeys("orders", "products");
        assertThat(grouped.get("orders")).hasSize(2);
        assertThat(grouped.get("products")).hasSize(1);
    }
}

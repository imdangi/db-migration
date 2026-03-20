package com.dbmigration.batch.export;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ExecutionContext;

import java.nio.file.*;
import java.util.*;

import static org.assertj.core.api.Assertions.*;

class RolloverFlatFileItemWriterTest {

    @TempDir
    Path tempDir;

    private RolloverFlatFileItemWriter writer;

    @BeforeEach
    void setUp() {
        writer = new RolloverFlatFileItemWriter(
                tempDir,
                "orders",
                List.of("id", "name", "amount"),
                /* rolloverSizeMb= */ 1,   // 1 MB so rollover doesn't trigger in basic tests
                ',',
                '"',
                "NULL");
    }

    @AfterEach
    void tearDown() {
        writer.close();
    }

    @Test
    @DisplayName("Should write rows and create orders.csv")
    void shouldWriteRowsToFirstFile() throws Exception {
        writer.open(new ExecutionContext());

        List<Map<String, Object>> rows = List.of(
                Map.of("id", 1, "name", "Widget", "amount", 99.99),
                Map.of("id", 2, "name", "Gadget", "amount", 149.50)
        );

        writer.write(new Chunk<>(rows));

        List<Path> generated = writer.getGeneratedFiles();
        assertThat(generated).hasSize(1);

        String content = Files.readString(generated.get(0));
        assertThat(content).contains("id,name,amount"); // header
        assertThat(content).contains("Widget");
        assertThat(content).contains("Gadget");
    }

    @Test
    @DisplayName("Should roll over to new file when size threshold exceeded")
    void shouldRollOverWhenSizeExceeded() throws Exception {
        // Use 1-byte rollover size to force rollover on each write
        writer = new RolloverFlatFileItemWriter(
                tempDir, "big_table", List.of("id", "data"),
                /* rolloverSizeMb= */ 0,   // effectively 0 bytes → immediate rollover
                ',', '"', "NULL");

        writer.open(new ExecutionContext());

        // Write first chunk
        writer.write(new Chunk<>(List.of(Map.of("id", 1, "data", "row1"))));
        // Write second chunk – should trigger rollover
        writer.write(new Chunk<>(List.of(Map.of("id", 2, "data", "row2"))));

        List<Path> generated = writer.getGeneratedFiles();
        assertThat(generated.size()).isGreaterThanOrEqualTo(2);
    }

    @Test
    @DisplayName("Should handle null values using configured null marker")
    void shouldHandleNullValues() throws Exception {
        writer.open(new ExecutionContext());

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 42);
        row.put("name", null);
        row.put("amount", 0.0);

        writer.write(new Chunk<>(List.of(row)));

        String content = Files.readString(writer.getGeneratedFiles().get(0));
        assertThat(content).contains("NULL");
    }

    @Test
    @DisplayName("Should persist state in ExecutionContext for restartability")
    void shouldPersistStateInExecutionContext() throws Exception {
        ExecutionContext ctx = new ExecutionContext();
        writer.open(ctx);
        writer.write(new Chunk<>(List.of(Map.of("id", 1, "name", "test", "amount", 1.0))));
        writer.update(ctx);

        assertThat(ctx.containsKey("rollover.file.index")).isTrue();
        assertThat(ctx.containsKey("rollover.bytes.written")).isTrue();
        assertThat(ctx.getInt("rollover.file.index")).isEqualTo(1);
    }
}

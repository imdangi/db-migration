package com.dbmigration.controller;

import com.dbmigration.model.TableMetadata;
import com.dbmigration.service.TableDiscoveryService;
import com.dbmigration.util.CsvMetadataUtil;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Utility endpoints – table discovery and CSV file inventory.
 */
@RestController
@RequestMapping("/api/v1/discovery")
@RequiredArgsConstructor
@Tag(name = "Discovery", description = "Table and CSV file discovery endpoints")
public class DiscoveryController {

    private final TableDiscoveryService tableDiscoveryService;

    @Value("${migration.export.output-dir:./export-output}")
    private String outputDir;

    @GetMapping("/tables")
    @Operation(summary = "List all discoverable tables in the source database")
    public ResponseEntity<List<Map<String, Object>>> discoverTables() {
        List<TableMetadata> tables = tableDiscoveryService.discoverTables();

        List<Map<String, Object>> result = tables.stream()
                .map(t -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("schema", t.getSchemaName());
                    m.put("table", t.getTableName());
                    m.put("qualifiedName", t.getQualifiedName());
                    m.put("estimatedRowCount", t.getTotalRowCount());
                    m.put("numericPkColumn", t.getNumericPkColumn());
                    m.put("partitionable", t.isPartitionableByPk());
                    m.put("columnCount", t.getColumnNames().size());
                    return m;
                })
                .collect(Collectors.toList());

        return ResponseEntity.ok(result);
    }

    @GetMapping("/csv-files")
    @Operation(summary = "List all CSV export files in the output directory")
    public ResponseEntity<Map<String, Object>> listCsvFiles() {
        Path dir = Path.of(outputDir);
        List<Path> files = CsvMetadataUtil.discoverCsvFiles(dir, Collections.emptyList());
        Map<String, List<Path>> byTable = CsvMetadataUtil.groupByTable(files);

        List<Map<String, Object>> fileList = files.stream()
                .map(f -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("file", f.getFileName().toString());
                    m.put("table", CsvMetadataUtil.extractTableName(f.getFileName().toString()));
                    m.put("size", CsvMetadataUtil.humanReadableSize(f));
                    m.put("estimatedRows", CsvMetadataUtil.countDataLines(f));
                    return m;
                })
                .collect(Collectors.toList());

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("outputDirectory", dir.toAbsolutePath().toString());
        response.put("totalFiles", files.size());
        response.put("totalTables", byTable.size());
        response.put("files", fileList);
        return ResponseEntity.ok(response);
    }
}

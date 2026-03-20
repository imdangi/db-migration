package com.dbmigration.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties(prefix = "migration")
@Validated
@Data
public class MigrationProperties {

    private Export export = new Export();
    private Import importConfig = new Import();

    @Data
    public static class Export {

        @NotBlank
        private String outputDir = "./export-output";

        private Csv csv = new Csv();

        @Min(100)
        private int chunkSize = 5000;

        @Min(100)
        private int fetchSize = 10000;

        @Min(1)
        private int partitionSize = 10; // In thousands

        @Min(1)
        private int threadPoolSize = 8;

        @Min(1)
        private int maxRetry = 3;

        private long retryBackoffMs = 2000;

        private int skipLimit = 100;

        private List<String> schemas = new ArrayList<>();

        private List<String> excludeTables = new ArrayList<>();
    }

    @Data
    public static class Import {

        @NotBlank
        private String inputDir = "./export-output";

        @Min(100)
        private int chunkSize = 5000;

        @Min(1)
        private int threadPoolSize = 8;

        @Min(1)
        private int maxRetry = 3;

        private long retryBackoffMs = 2000;

        private int skipLimit = 100;

        private int batchInsertSize = 1000;

        private boolean truncateBeforeImport = false;

        private boolean createTableIfNotExists = false;
    }

    @Data
    public static class Csv {

        private long rolloverSizeMb = 100;

        private String delimiter = ",";

        private boolean includeHeader = true;

        private char quoteCharacter = '"';

        private char escapeCharacter = '\\';

        private String nullValue = "NULL";

        private String dateFormat = "yyyy-MM-dd HH:mm:ss.SSS";
    }
}

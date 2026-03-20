package com.dbmigration;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableBatchProcessing(dataSourceRef = "batchDataSource", transactionManagerRef = "batchTransactionManager")
@EnableAsync
@ConfigurationPropertiesScan
@Slf4j
public class DbMigrationServiceApplication {

    public static void main(String[] args) {
        log.info("==========================================================");
        log.info("  DB Migration Service - Export/Import Utility");
        log.info("  Spring Boot 3.4 | Spring Batch 5 | Java 21");
        log.info("==========================================================");
        SpringApplication.run(DbMigrationServiceApplication.class, args);
    }
}

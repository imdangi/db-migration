package com.dbmigration.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.batch.BatchDataSource;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * Multi-DataSource configuration:
 * <ul>
 *   <li><b>batchDataSource</b>  – H2 in-memory, stores Spring Batch metadata (Primary)</li>
 *   <li><b>sourceDataSource</b> – MS SQL Server, data origin</li>
 *   <li><b>targetDataSource</b> – MS SQL Server, data destination</li>
 * </ul>
 */
@Configuration
@Slf4j
public class DataSourceConfig {

    // ──────────────────────────────────────────────────────────────
    // Batch metadata DataSource (H2) - Primary / @BatchDataSource
    // ──────────────────────────────────────────────────────────────

    @Bean
    @Primary
    @BatchDataSource
    @ConfigurationProperties("spring.datasource")
    public DataSourceProperties batchDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "batchDataSource")
    @Primary
    @BatchDataSource
    public DataSource batchDataSource(
            @Qualifier("batchDataSourceProperties") DataSourceProperties props) {
        DataSource ds = props.initializeDataSourceBuilder().build();
        log.info("Batch metadata DataSource initialised: {}", props.getUrl());
        return ds;
    }

    @Bean(name = "batchTransactionManager")
    @Primary
    public PlatformTransactionManager batchTransactionManager(
            @Qualifier("batchDataSource") DataSource batchDataSource) {
        return new DataSourceTransactionManager(batchDataSource);
    }

    // ──────────────────────────────────────────────────────────────
    // Source DataSource (MS SQL Server)
    // ──────────────────────────────────────────────────────────────

    @Bean
    @ConfigurationProperties("source.datasource")
    public DataSourceProperties sourceDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "sourceDataSource")
    @ConfigurationProperties("source.datasource.hikari")
    public DataSource sourceDataSource(
            @Qualifier("sourceDataSourceProperties") DataSourceProperties props) {
        HikariDataSource ds = props.initializeDataSourceBuilder()
                .type(HikariDataSource.class)
                .build();
        // Optimise for large read-only workloads
        ds.setReadOnly(true);
        ds.setAutoCommit(false);   // Cursor-based streaming needs explicit tx
        log.info("Source DataSource initialised: {}", props.getUrl());
        return ds;
    }

    @Bean(name = "sourceJdbcTemplate")
    public JdbcTemplate sourceJdbcTemplate(
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {
        JdbcTemplate jt = new JdbcTemplate(sourceDataSource);
        jt.setFetchSize(10_000);   // Hint for server-side cursor streaming
        return jt;
    }

    @Bean(name = "sourceTransactionManager")
    public PlatformTransactionManager sourceTransactionManager(
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {
        return new DataSourceTransactionManager(sourceDataSource);
    }

    // ──────────────────────────────────────────────────────────────
    // Target DataSource (MS SQL Server)
    // ──────────────────────────────────────────────────────────────

    @Bean
    @ConfigurationProperties("target.datasource")
    public DataSourceProperties targetDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "targetDataSource")
    @ConfigurationProperties("target.datasource.hikari")
    public DataSource targetDataSource(
            @Qualifier("targetDataSourceProperties") DataSourceProperties props) {
        HikariDataSource ds = props.initializeDataSourceBuilder()
                .type(HikariDataSource.class)
                .build();
        log.info("Target DataSource initialised: {}", props.getUrl());
        return ds;
    }

    @Bean(name = "targetJdbcTemplate")
    public JdbcTemplate targetJdbcTemplate(
            @Qualifier("targetDataSource") DataSource targetDataSource) {
        JdbcTemplate jt = new JdbcTemplate(targetDataSource);
        jt.setFetchSize(10_000);
        return jt;
    }

    @Bean(name = "targetTransactionManager")
    public PlatformTransactionManager targetTransactionManager(
            @Qualifier("targetDataSource") DataSource targetDataSource) {
        return new DataSourceTransactionManager(targetDataSource);
    }
}

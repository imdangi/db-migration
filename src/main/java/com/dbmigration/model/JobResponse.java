package com.dbmigration.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;
import org.springframework.batch.core.BatchStatus;

import java.time.LocalDateTime;
import java.util.Map;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class JobResponse {

    private Long jobInstanceId;
    private Long jobExecutionId;
    private String jobName;
    private BatchStatus status;
    private String exitCode;
    private String exitDescription;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private String message;
    private Map<String, Object> jobParameters;
    private Map<String, StepInfo> stepDetails;

    @Data
    @Builder
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class StepInfo {
        private String stepName;
        private BatchStatus status;
        private long readCount;
        private long writeCount;
        private long skipCount;
        private long commitCount;
        private long rollbackCount;
        private LocalDateTime startTime;
        private LocalDateTime endTime;
    }
}

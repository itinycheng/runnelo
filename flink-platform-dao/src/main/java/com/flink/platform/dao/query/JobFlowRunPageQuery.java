package com.flink.platform.dao.query;

import com.flink.platform.common.enums.ExecutionStatus;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.springframework.format.annotation.DateTimeFormat;

import java.time.LocalDateTime;
import java.util.List;

import static com.flink.platform.common.util.DateUtil.GLOBAL_DATE_TIME_FORMAT;

/** Query parameters for paging workflow runs. */
@Data
@EqualsAndHashCode(callSuper = true)
public class JobFlowRunPageQuery extends BasePageQuery {

    private Long id;
    private Long folderId;
    private String name;
    private ExecutionStatus status;
    private List<ExecutionStatus> statuses;
    private String tag;

    @DateTimeFormat(pattern = GLOBAL_DATE_TIME_FORMAT)
    private LocalDateTime startTime;

    @DateTimeFormat(pattern = GLOBAL_DATE_TIME_FORMAT)
    private LocalDateTime endTime;

    public List<ExecutionStatus> getStatuses() {
        if (statuses != null && !statuses.isEmpty()) {
            return statuses;
        }
        return status == null ? List.of() : List.of(status);
    }
}

package com.flink.platform.dao.view;

import com.flink.platform.common.enums.ExecutionStatus;

import java.time.LocalDate;

/** Count of workflow runs that ended on a date with the same status. */
public record FlowRunDailyStatusCount(LocalDate date, ExecutionStatus status, long count) {}

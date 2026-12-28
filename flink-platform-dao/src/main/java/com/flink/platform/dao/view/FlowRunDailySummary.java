package com.flink.platform.dao.view;

import com.flink.platform.common.enums.ExecutionStatus;

import java.time.LocalDate;
import java.util.Map;

/** Workflow runs that ended on a date, counted by status. */
public record FlowRunDailySummary(LocalDate date, Map<ExecutionStatus, Long> counts) {}

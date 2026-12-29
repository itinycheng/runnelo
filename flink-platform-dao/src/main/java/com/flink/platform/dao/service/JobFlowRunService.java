package com.flink.platform.dao.service;

import com.baomidou.dynamic.datasource.annotation.DS;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.spring.service.impl.ServiceImpl;
import com.flink.platform.common.enums.ExecutionStatus;
import com.flink.platform.common.exception.ExecutionRejectedException;
import com.flink.platform.dao.entity.JobFlowRun;
import com.flink.platform.dao.mapper.JobFlowRunMapper;
import com.flink.platform.dao.query.JobFlowRunPageQuery;
import com.flink.platform.dao.view.FlowRunDailyStatusCount;
import com.flink.platform.dao.view.FlowRunDailySummary;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.flink.platform.common.constants.Constant.HOST_IP;
import static com.flink.platform.common.enums.ExecutionStatus.EXECUTABLE_STATUSES;
import static com.flink.platform.common.enums.ExecutionStatus.KILLING;
import static com.flink.platform.common.enums.ExecutionStatus.RUNNING;
import static com.flink.platform.common.enums.ExecutionStatus.UNFINISHED_STATUSES;
import static com.flink.platform.common.enums.ExecutionStatus.WAITING;
import static com.flink.platform.common.exception.ExecutionRejectedException.Reason.MISSING_STATE;
import static java.util.Objects.nonNull;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toMap;
import static org.apache.commons.collections4.CollectionUtils.isNotEmpty;

/** job config info. */
@Slf4j
@Service
@DS("master_platform")
@RequiredArgsConstructor(onConstructor_ = @Autowired)
public class JobFlowRunService extends ServiceImpl<JobFlowRunMapper, JobFlowRun> {

    public IPage<JobFlowRun> pageRuns(JobFlowRunPageQuery query) {
        var statuses = query.getStatuses();
        var queryWrapper = new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(JobFlowRun.class, field -> !"flow".equals(field.getProperty()))
                .eq(nonNull(query.getId()), JobFlowRun::getId, query.getId())
                .eq(nonNull(query.getFolderId()), JobFlowRun::getFolderId, query.getFolderId())
                .in(!statuses.isEmpty(), JobFlowRun::getStatus, statuses)
                .likeRight(StringUtils.isNotEmpty(query.getName()), JobFlowRun::getName, query.getName())
                .like(StringUtils.isNotEmpty(query.getTag()), JobFlowRun::getTags, query.getTag())
                .nested(nonNull(query.getStartTime()) && nonNull(query.getEndTime()), qw -> qw.isNull(
                                JobFlowRun::getEndTime)
                        .or()
                        .between(JobFlowRun::getEndTime, query.getStartTime(), query.getEndTime()));
        if ("-id".equals(query.getSort())) {
            queryWrapper.orderByDesc(JobFlowRun::getId);
        }

        return page(new Page<JobFlowRun>(query.getPage(), query.getSize()), queryWrapper);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public @Nullable JobFlowRun lockForUpdate(Long flowRunId) {
        return getOne(new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(
                        JobFlowRun::getId,
                        JobFlowRun::getStatus,
                        JobFlowRun::getHost,
                        JobFlowRun::getStartTime,
                        JobFlowRun::getEndTime,
                        JobFlowRun::getParams)
                .eq(JobFlowRun::getId, flowRunId)
                .last("FOR UPDATE"));
    }

    public int updateStatusFromAnyTo(
            Long flowRunId,
            Collection<ExecutionStatus> expectedStatuses,
            @Nullable String expectedHost,
            ExecutionStatus target) {
        if (flowRunId == null || expectedStatuses.isEmpty()) {
            return 0;
        }

        var now = LocalDateTime.now();
        var update = new JobFlowRun();
        update.setStatus(target);
        if (target == RUNNING) {
            update.setStartTime(now);
        } else if (target.isTerminalState()) {
            update.setEndTime(now);
        }

        return baseMapper.update(
                update,
                new QueryWrapper<JobFlowRun>()
                        .lambda()
                        .eq(JobFlowRun::getId, flowRunId)
                        .in(JobFlowRun::getStatus, expectedStatuses)
                        .eq(expectedHost != null, JobFlowRun::getHost, expectedHost));
    }

    public int updateHostsIfOwnedBy(
            List<Long> flowRunIds, String expectedHost, String targetHost, List<ExecutionStatus> expectedStatuses) {
        if (flowRunIds.isEmpty() || expectedStatuses.isEmpty()) {
            return 0;
        }

        var update = new JobFlowRun();
        update.setHost(targetHost);
        return baseMapper.update(
                update,
                new QueryWrapper<JobFlowRun>()
                        .lambda()
                        .in(JobFlowRun::getId, flowRunIds)
                        .eq(JobFlowRun::getHost, expectedHost)
                        .in(JobFlowRun::getStatus, expectedStatuses));
    }

    public JobFlowRun getLiteByIdOrNull(Long flowRunId) {
        try {
            return getLiteById(flowRunId);
        } catch (Exception e) {
            log.warn("Get lite flow run {} failed", flowRunId, e);
            return null;
        }
    }

    public @Nullable JobFlowRun getLiteById(Long flowRunId) {
        return getOne(new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(JobFlowRun.class, info -> info.getTypeHandler() == null)
                .eq(JobFlowRun::getId, flowRunId));
    }

    public List<JobFlowRun> listHostByIds(Collection<Long> flowRunIds) {
        if (flowRunIds.isEmpty()) {
            return List.of();
        }

        return list(new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(JobFlowRun::getId, JobFlowRun::getHost)
                .in(JobFlowRun::getId, flowRunIds));
    }

    public List<JobFlowRun> listWaitingRunsOnHost() {
        return list(new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(
                        JobFlowRun::getId,
                        JobFlowRun::getName,
                        JobFlowRun::getType,
                        JobFlowRun::getFlowId,
                        JobFlowRun::getCronExpr,
                        JobFlowRun::getDependsOn,
                        JobFlowRun::getAlerts,
                        JobFlowRun::getScheduleTime,
                        JobFlowRun::getCreateTime,
                        JobFlowRun::getStatus)
                .eq(JobFlowRun::getHost, HOST_IP)
                .eq(JobFlowRun::getStatus, WAITING));
    }

    public List<JobFlowRun> listKillingRunsOnHost(Collection<Long> excludeRunIds, int limit) {
        return list(new QueryWrapper<JobFlowRun>()
                .lambda()
                .select(JobFlowRun::getId, JobFlowRun::getStatus, JobFlowRun::getHost, JobFlowRun::getType)
                .eq(JobFlowRun::getHost, HOST_IP)
                .eq(JobFlowRun::getStatus, KILLING)
                .notIn(isNotEmpty(excludeRunIds), JobFlowRun::getId, excludeRunIds)
                .orderByAsc(JobFlowRun::getId)
                .last("LIMIT " + limit));
    }

    public List<JobFlowRun> listExecutableRunsOnHost(Collection<Long> excludeRunIds, int limit) {
        return list(new QueryWrapper<JobFlowRun>()
                .lambda()
                .eq(JobFlowRun::getHost, HOST_IP)
                .in(JobFlowRun::getStatus, EXECUTABLE_STATUSES)
                .notIn(isNotEmpty(excludeRunIds), JobFlowRun::getId, excludeRunIds)
                .orderByDesc(JobFlowRun::getPriority)
                .orderByAsc(JobFlowRun::getId)
                .last("LIMIT " + limit));
    }

    public LocalDateTime getScheduleTimeOrNow(Long flowRunId) {
        if (flowRunId == null) {
            return LocalDateTime.now();
        }

        return getOne(new QueryWrapper<JobFlowRun>()
                        .lambda()
                        .select(JobFlowRun::getScheduleTime)
                        .eq(JobFlowRun::getId, flowRunId))
                .getScheduleTime();
    }

    public List<JobFlowRun> listUnfinishedRuns(Long flowId) {
        return list(new QueryWrapper<JobFlowRun>()
                .lambda()
                .eq(JobFlowRun::getFlowId, flowId)
                .in(JobFlowRun::getStatus, UNFINISHED_STATUSES));
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void lockAndOverwriteParams(Long flowRunId, Map<String, Object> inputParams) {
        if (MapUtils.isEmpty(inputParams)) {
            return;
        }

        var flowRun = lockForUpdate(flowRunId);
        if (flowRun == null) {
            throw new ExecutionRejectedException(MISSING_STATE, "Flow run not found: " + flowRunId);
        }

        var existingParams = flowRun.getParams();
        var params = existingParams != null ? new HashMap<>(existingParams) : new HashMap<String, Object>();
        inputParams.forEach((key, value) -> {
            if (value != null) {
                params.put(key, value.toString());
            }
        });

        if (params.equals(existingParams)) {
            return;
        }

        var newFlowRun = new JobFlowRun();
        newFlowRun.setId(flowRunId);
        newFlowRun.setParams(params);
        updateById(newFlowRun);
    }

    public List<Map<String, Object>> countJobFlowRunGroupByStatus(
            Long workspaceId, LocalDateTime startTime, LocalDateTime endTime) {
        return baseMapper.countJobFlowRunGroupByStatus(workspaceId, startTime, endTime);
    }

    public List<FlowRunDailySummary> listDailyStatusTrend(Long workspaceId, LocalDate rangeStart, LocalDate rangeEnd) {
        var countResult = baseMapper
                .selectFlowRunCountsByDayAndStatus(workspaceId, rangeStart.atStartOfDay(), rangeEnd.atStartOfDay())
                .stream()
                .collect(groupingBy(
                        FlowRunDailyStatusCount::date,
                        toMap(FlowRunDailyStatusCount::status, FlowRunDailyStatusCount::count)));
        return rangeStart
                .datesUntil(rangeEnd)
                .map(date -> new FlowRunDailySummary(date, countResult.getOrDefault(date, Map.of())))
                .toList();
    }
}

package com.flink.platform.dao.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.flink.platform.dao.entity.JobFlowRun;
import com.flink.platform.dao.view.FlowRunDailyStatusCount;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/** job flow run instance Mapper. */
public interface JobFlowRunMapper extends BaseMapper<JobFlowRun> {

    @Select("""
            <script>
                SELECT status, count(id) as count
                FROM t_job_flow_run
                WHERE workspace_id = #{workspaceId}
                <if test="startTime != null and endTime != null">
                    AND (end_time IS NULL OR end_time BETWEEN #{startTime} AND #{endTime})
                </if>
                GROUP BY status
            </script>
            """)
    List<Map<String, Object>> countJobFlowRunGroupByStatus(
            @Param("workspaceId") Long workspaceId,
            @Param("startTime") LocalDateTime startTime,
            @Param("endTime") LocalDateTime endTime);

    @Select("""
            SELECT DATE(end_time) AS run_date, status, COUNT(1) AS count
            FROM t_job_flow_run
            WHERE workspace_id = #{workspaceId}
              AND end_time >= #{startTime}
              AND end_time < #{endTime}
            GROUP BY DATE(end_time), status
            """)
    List<FlowRunDailyStatusCount> selectFlowRunCountsByDayAndStatus(
            @Param("workspaceId") Long workspaceId,
            @Param("startTime") LocalDateTime startTime,
            @Param("endTime") LocalDateTime endTime);
}

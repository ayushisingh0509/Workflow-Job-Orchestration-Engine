package com.workflow.engine.control.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class SchedulerLockRepository {
    private final JdbcTemplate jdbcTemplate;

    public SchedulerLockRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void lockGlobalScheduling() {
        jdbcTemplate.queryForObject(
                "SELECT lock_key FROM scheduler_locks WHERE lock_key = 'global' FOR UPDATE",
                String.class);
    }
}

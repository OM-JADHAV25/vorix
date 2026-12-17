package com.vorix.gitservice.domain.repository;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

@Repository
public class GitHubOAuthStateJdbcRepository {

    private final JdbcClient jdbcClient;

    public GitHubOAuthStateJdbcRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    public void saveState(String stateHash, UUID userId, Instant expiresAt) {
        jdbcClient.sql("""
                        INSERT INTO github_oauth_states (state_hash, user_id, expires_at, created_at)
                        VALUES (:hash, :userId, :expiresAt, NOW())
                        """)
                .param("hash", stateHash)
                .param("userId", userId)
                .param("expiresAt", OffsetDateTime.ofInstant(expiresAt, ZoneOffset.UTC))
                .update();
    }

    /**
     * Atomically consumes a single-use CSRF/OAuth state bound to the authenticated caller (Q-B2).
     */
    public boolean consumeStateAtomically(String stateHash, UUID userId) {
        List<String> consumed = jdbcClient.sql("""
                        DELETE FROM github_oauth_states
                        WHERE state_hash = :hash
                          AND user_id = :userId
                          AND expires_at > NOW()
                        RETURNING state_hash
                        """)
                .param("hash", stateHash)
                .param("userId", userId)
                .query(String.class)
                .list();
        return !consumed.isEmpty();
    }
}

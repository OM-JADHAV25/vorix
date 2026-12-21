package com.vorix.contextservice.infrastructure.persistence;

import com.vorix.contextservice.application.model.DatabaseExtensionsStatus;
import com.vorix.contextservice.application.port.DatabaseReadinessPort;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
@RequiredArgsConstructor
public class PostgresReadinessJdbcAdapter implements DatabaseReadinessPort {

    private final JdbcClient jdbcClient;

    @Override
    public DatabaseExtensionsStatus inspectDatabaseExtensions() {
        int serverVersionNum = jdbcClient.sql("SELECT current_setting('server_version_num')::INTEGER")
                .query(Integer.class)
                .single();

        Map<String, String> installed = new HashMap<>();
        jdbcClient.sql("""
                        SELECT extname, extversion
                        FROM pg_extension
                        WHERE extname IN ('vector', 'pg_trgm', 'pgcrypto')
                        """)
                .query(rs -> {
                    installed.put(rs.getString("extname"), rs.getString("extversion"));
                });

        return new DatabaseExtensionsStatus(
                serverVersionNum,
                installed.get("vector"),
                installed.containsKey("pg_trgm"),
                installed.containsKey("pgcrypto")
        );
    }
}

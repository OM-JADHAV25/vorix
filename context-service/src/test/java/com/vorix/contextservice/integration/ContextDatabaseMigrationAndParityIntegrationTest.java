package com.vorix.contextservice.integration;

import com.vorix.contextservice.application.model.DatabaseExtensionsStatus;
import com.vorix.contextservice.application.service.ContextFoundationReadinessService;
import com.vorix.contextservice.schema.FoundationSchemaComparator;
import com.vorix.contextservice.schema.FoundationSchemaModel.CheckConstraintDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ColumnDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ForeignKeyDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.IndexDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.SchemaDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.TableDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.UniqueConstraintDefinition;
import com.vorix.contextservice.schema.SqlFoundationSchemaParser;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
class ContextDatabaseMigrationAndParityIntegrationTest extends PostgresTestSupport {

    private static final List<String> FOUNDATION_TABLES = List.of(
            "context_project_lifecycle_state",
            "context_repository_state",
            "context_index_generations",
            "context_branch_index_state"
    );

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ContextFoundationReadinessService readinessService;

    @Test
    void shouldExecuteFlywayV1ToV3AndVerifyRequiredExtensions() {
        List<String> versions = jdbcClient.sql("""
                        SELECT version
                        FROM flyway_schema_history
                        WHERE success = TRUE AND version IS NOT NULL AND version <> '0'
                        ORDER BY installed_rank ASC
                        """)
                .query(String.class)
                .list();

        assertThat(versions).containsExactly("1", "2", "3", "4");

        DatabaseExtensionsStatus status = readinessService.inspectDatabaseReadiness();
        assertThat(status.isReady()).isTrue();
        assertThat(status.isPostgres16OrHigher()).isTrue();
        assertThat(status.isVector080OrHigher()).isTrue();
        assertThat(status.pgTrgmInstalled()).isTrue();
        assertThat(status.pgCryptoInstalled()).isTrue();
    }

    @Test
    void shouldMatchApprovedFoundationSqlInLivePostgresCatalog() throws Exception {
        String refSchema = "contract_ref_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String contractSql = Files.readString(resolveContractPath(), StandardCharsets.UTF_8);

        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA " + refSchema);
            stmt.execute("SET search_path TO " + refSchema + ", public");
            stmt.execute(contractSql);
            stmt.execute("SET search_path TO public");

            SchemaDefinition contractCatalog = introspectFoundationCatalog(conn, refSchema);
            SchemaDefinition migratedCatalog = introspectFoundationCatalog(conn, "public");

            List<String> diffs = FoundationSchemaComparator.compare(contractCatalog, migratedCatalog);
            assertThat(diffs)
                    .as("Live PostgreSQL pg_catalog structural parity between contract SQL and Flyway-migrated schema")
                    .isEmpty();
        } finally {
            dropSchemaQuietly(refSchema);
        }
    }

    @Test
    void shouldConvergeCleanlyWhenValidFoundationSchemaWasManuallyPreInitialized() throws Exception {
        String tempDb = "preinit_valid_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String contractSql = Files.readString(resolveContractPath(), StandardCharsets.UTF_8);

        createTempDatabase(tempDb);
        try {
            String tempUrl = buildDatabaseUrl(tempDb);
            try (Connection tempConn = DriverManager.getConnection(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
                 Statement stmt = tempConn.createStatement()) {
                stmt.execute(contractSql);
            }

            DataSource tempDs = new DriverManagerDataSource(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
            Flyway flyway = Flyway.configure()
                    .dataSource(tempDs)
                    .locations("classpath:db/migration")
                    .baselineOnMigrate(true)
                    .baselineVersion("0")
                    .load();
            flyway.migrate();

            try (Connection tempConn = tempDs.getConnection();
                 Connection mainConn = dataSource.getConnection()) {
                SchemaDefinition preinitMigrated = introspectFoundationCatalog(tempConn, "public");
                SchemaDefinition mainMigrated = introspectFoundationCatalog(mainConn, "public");
                assertThat(FoundationSchemaComparator.compare(mainMigrated, preinitMigrated)).isEmpty();
            }
        } finally {
            dropTempDatabaseQuietly(tempDb);
        }
    }

    @Test
    void shouldRejectIncompatiblePreExistingFoundationSchemaWithUnsupportedFailedStatus() throws Exception {
        String tempDb = "preinit_bad_st_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String driftedSql = Files.readString(resolveContractPath(), StandardCharsets.UTF_8)
                .replace(
                        "CHECK (status IN ('BUILDING', 'ACTIVE', 'SUPERSEDED', 'REVOKED'))",
                        "CHECK (status IN ('BUILDING', 'ACTIVE', 'SUPERSEDED', 'REVOKED', 'FAILED'))"
                );

        createTempDatabase(tempDb);
        try {
            String tempUrl = buildDatabaseUrl(tempDb);
            try (Connection tempConn = DriverManager.getConnection(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
                 Statement stmt = tempConn.createStatement()) {
                stmt.execute(driftedSql);
            }

            DataSource tempDs = new DriverManagerDataSource(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
            Flyway flyway = Flyway.configure()
                    .dataSource(tempDs)
                    .locations("classpath:db/migration")
                    .baselineOnMigrate(true)
                    .baselineVersion("0")
                    .load();

            assertThatThrownBy(flyway::migrate)
                    .isInstanceOf(FlywayException.class)
                    .hasMessageContaining("Incompatible pre-existing foundation schema");
        } finally {
            dropTempDatabaseQuietly(tempDb);
        }
    }

    @Test
    void shouldRejectIncompatiblePreExistingFoundationSchemaWithWrongProjectIdType() throws Exception {
        String tempDb = "preinit_bad_ty_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String driftedSql = Files.readString(resolveContractPath(), StandardCharsets.UTF_8)
                .replace(
                        "project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991)",
                        "project_id UUID NOT NULL"
                );

        createTempDatabase(tempDb);
        try {
            String tempUrl = buildDatabaseUrl(tempDb);
            try (Connection tempConn = DriverManager.getConnection(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
                 Statement stmt = tempConn.createStatement()) {
                stmt.execute(driftedSql);
            }

            DataSource tempDs = new DriverManagerDataSource(tempUrl, PostgresTestSupport.getUsername(), PostgresTestSupport.getPassword());
            Flyway flyway = Flyway.configure()
                    .dataSource(tempDs)
                    .locations("classpath:db/migration")
                    .baselineOnMigrate(true)
                    .baselineVersion("0")
                    .load();

            assertThatThrownBy(flyway::migrate)
                    .isInstanceOf(FlywayException.class)
                    .hasMessageContaining("Incompatible pre-existing foundation schema");
        } finally {
            dropTempDatabaseQuietly(tempDb);
        }
    }

    private SchemaDefinition introspectFoundationCatalog(Connection conn, String schemaName) throws Exception {
        Map<String, TableDefinition> tables = new LinkedHashMap<>();
        Map<String, IndexDefinition> indexes = new LinkedHashMap<>();

        for (String tableName : FOUNDATION_TABLES) {
            List<ColumnDefinition> columns = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT a.attname,
                           format_type(a.atttypid, a.atttypmod) AS full_type,
                           NOT a.attnotnull AS is_nullable,
                           pg_get_expr(ad.adbin, ad.adrelid) AS default_expr
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                    WHERE n.nspname = ?
                      AND c.relname = ?
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                    ORDER BY a.attnum ASC
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        columns.add(new ColumnDefinition(
                                rs.getString("attname"),
                                SqlFoundationSchemaParser.normalizeDataType(rs.getString("full_type")),
                                rs.getBoolean("is_nullable"),
                                SqlFoundationSchemaParser.normalizeDefault(rs.getString("default_expr"))
                        ));
                    }
                }
            }

            List<String> pkCols = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT a.attname
                    FROM pg_constraint con
                    JOIN pg_class c ON c.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.attnum
                    WHERE n.nspname = ?
                      AND c.relname = ?
                      AND con.contype = 'p'
                    ORDER BY u.ord ASC
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        pkCols.add(rs.getString(1));
                    }
                }
            }

            Set<ForeignKeyDefinition> fks = new LinkedHashSet<>();
            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT con.confdeltype,
                           con.confupdtype,
                           tgt.relname AS target_table,
                           (SELECT array_agg(a.attname::text ORDER BY u.ord)
                              FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                              JOIN pg_attribute a ON a.attrelid = src.oid AND a.attnum = u.attnum) AS src_cols,
                           (SELECT array_agg(a.attname::text ORDER BY u.ord)
                              FROM unnest(con.confkey) WITH ORDINALITY AS u(attnum, ord)
                              JOIN pg_attribute a ON a.attrelid = tgt.oid AND a.attnum = u.attnum) AS tgt_cols
                    FROM pg_constraint con
                    JOIN pg_class src ON src.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = src.relnamespace
                    JOIN pg_class tgt ON tgt.oid = con.confrelid
                    WHERE n.nspname = ?
                      AND src.relname = ?
                      AND con.contype = 'f'
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        fks.add(new ForeignKeyDefinition(
                                List.of((String[]) rs.getArray("src_cols").getArray()),
                                rs.getString("target_table"),
                                List.of((String[]) rs.getArray("tgt_cols").getArray()),
                                decodeRefAction(rs.getString("confdeltype")),
                                decodeRefAction(rs.getString("confupdtype"))
                        ));
                    }
                }
            }

            Set<UniqueConstraintDefinition> uniques = new LinkedHashSet<>();
            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT (SELECT array_agg(a.attname::text ORDER BY u.ord)
                              FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
                              JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.attnum) AS cols
                    FROM pg_constraint con
                    JOIN pg_class c ON c.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = ?
                      AND c.relname = ?
                      AND con.contype = 'u'
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        uniques.add(new UniqueConstraintDefinition(
                                List.of((String[]) rs.getArray("cols").getArray())
                        ));
                    }
                }
            }

            Set<CheckConstraintDefinition> checks = new LinkedHashSet<>();
            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT pg_get_constraintdef(con.oid) AS def
                    FROM pg_constraint con
                    JOIN pg_class c ON c.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = ?
                      AND c.relname = ?
                      AND con.contype = 'c'
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String def = rs.getString("def");
                        if (def.toUpperCase(Locale.ROOT).startsWith("CHECK")) {
                            def = def.substring("CHECK".length()).trim();
                        }
                        checks.add(new CheckConstraintDefinition(
                                SqlFoundationSchemaParser.normalizeExpression(def)
                        ));
                    }
                }
            }

            tables.put(tableName, new TableDefinition(
                    tableName, List.copyOf(columns), List.copyOf(pkCols),
                    Set.copyOf(fks), Set.copyOf(uniques), Set.copyOf(checks)
            ));

            try (PreparedStatement ps = conn.prepareStatement("""
                    SELECT idx.relname AS idx_name,
                           i.indisunique,
                           am.amname,
                           pg_get_expr(i.indpred, i.indrelid) AS pred,
                           (SELECT array_agg(a.attname::text ORDER BY u.ord)
                              FROM unnest(string_to_array(i.indkey::text, ' ')::int2[]) WITH ORDINALITY AS u(attnum, ord)
                              JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = u.attnum) AS cols
                    FROM pg_index i
                    JOIN pg_class idx ON idx.oid = i.indexrelid
                    JOIN pg_class t ON t.oid = i.indrelid
                    JOIN pg_namespace n ON n.oid = t.relnamespace
                    JOIN pg_am am ON am.oid = idx.relam
                    WHERE n.nspname = ?
                      AND t.relname = ?
                      AND NOT i.indisprimary
                    """)) {
                ps.setString(1, schemaName);
                ps.setString(2, tableName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String idxName = rs.getString("idx_name");
                        String pred = rs.getString("pred");
                        indexes.put(idxName, new IndexDefinition(
                                idxName,
                                tableName,
                                rs.getBoolean("indisunique"),
                                rs.getString("amname").toLowerCase(Locale.ROOT),
                                List.of((String[]) rs.getArray("cols").getArray()),
                                pred != null ? SqlFoundationSchemaParser.normalizeExpression(pred) : null
                        ));
                    }
                }
            }
        }

        return new SchemaDefinition(tables, indexes);
    }

    private static String decodeRefAction(String code) {
        if (code == null) {
            return "NO ACTION";
        }
        return switch (code) {
            case "c" -> "CASCADE";
            case "r" -> "RESTRICT";
            case "n" -> "SET NULL";
            case "d" -> "SET DEFAULT";
            default -> "NO ACTION";
        };
    }

    private static Path resolveContractPath() {
        List<Path> candidates = List.of(
                Path.of("../contracts/db/vorix_context_db_foundation.sql"),
                Path.of("contracts/db/vorix_context_db_foundation.sql")
        );
        for (Path p : candidates) {
            Path normalized = p.toAbsolutePath().normalize();
            if (Files.isRegularFile(normalized)) {
                return normalized;
            }
        }
        throw new IllegalStateException("Could not locate contracts/db/vorix_context_db_foundation.sql");
    }

    private void dropSchemaQuietly(String schema) {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        } catch (Exception ignored) {
        }
    }

    private void createTempDatabase(String dbName) throws Exception {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE " + dbName);
        }
    }

    private void dropTempDatabaseQuietly(String dbName) {
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + dbName + "' AND pid <> pg_backend_pid()");
            stmt.execute("DROP DATABASE IF EXISTS " + dbName);
        } catch (Exception ignored) {
        }
    }

    private static String buildDatabaseUrl(String dbName) {
        String baseUrl = PostgresTestSupport.getJdbcUrl();
        int queryIdx = baseUrl.indexOf('?');
        String query = queryIdx >= 0 ? baseUrl.substring(queryIdx) : "";
        String withoutQuery = queryIdx >= 0 ? baseUrl.substring(0, queryIdx) : baseUrl;
        int slashIdx = withoutQuery.lastIndexOf('/');
        return withoutQuery.substring(0, slashIdx + 1) + dbName + query;
    }
}

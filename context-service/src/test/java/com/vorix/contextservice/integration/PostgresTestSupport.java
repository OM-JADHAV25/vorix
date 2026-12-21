package com.vorix.contextservice.integration;

import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Reusable PostgreSQL 16 + pgvector integration-test support for Context Service.
 *
 * Behavior:
 * 1. Uses pinned Testcontainers image pgvector/pgvector:0.8.7-pg16 (shm_size=1GB) whenever Docker is available.
 * 2. When -Dvorix.test.requireTestcontainers=true (or VORIX_TEST_REQUIRE_TESTCONTAINERS=true) is set
 *    and Docker is unavailable, FAILS LOUDLY with IllegalStateException rather than falling back.
 * 3. When strict mode is false and Docker is unavailable, checks local PostgreSQL 16+ for pgvector >= 0.8.0,
 *    pg_trgm, and pgcrypto; if unavailable, reports an explicit skip diagnostic instead of mocking or using H2.
 */
@ExtendWith(PostgresAvailabilityCondition.class)
public abstract class PostgresTestSupport {

    public static final String PINNED_IMAGE = "pgvector/pgvector:0.8.7-pg16";
    public static final String REQUIRE_TESTCONTAINERS_PROPERTY = "vorix.test.requireTestcontainers";
    public static final String REQUIRE_TESTCONTAINERS_ENV = "VORIX_TEST_REQUIRE_TESTCONTAINERS";

    public enum BackendMode {
        TESTCONTAINERS,
        LOCAL_EPHEMERAL_POSTGRES,
        UNAVAILABLE
    }

    private static final Object LOCK = new Object();

    private static volatile boolean evaluated = false;
    private static volatile BackendMode backendMode = BackendMode.UNAVAILABLE;
    private static volatile String unavailableReason;
    private static volatile String jdbcUrl;
    private static volatile String username;
    private static volatile String password;

    public static ConditionEvaluationResult evaluateAvailability() {
        ensureEvaluated();
        if (backendMode == BackendMode.UNAVAILABLE) {
            if (isTestcontainersRequired()) {
                throw new IllegalStateException(unavailableReason);
            }
            return ConditionEvaluationResult.disabled(unavailableReason);
        }
        return ConditionEvaluationResult.enabled("PostgreSQL integration backend active: " + backendMode);
    }

    public static void ensurePostgresStarted() {
        ensureEvaluated();
        if (backendMode == BackendMode.UNAVAILABLE) {
            throw new IllegalStateException(unavailableReason);
        }
    }

    public static BackendMode getActiveBackendMode() {
        return backendMode;
    }

    public static String getJdbcUrl() {
        return jdbcUrl;
    }

    public static String getUsername() {
        return username;
    }

    public static String getPassword() {
        return password;
    }

    @DynamicPropertySource
    static void registerDatasourceProperties(DynamicPropertyRegistry registry) {
        ensurePostgresStarted();
        registry.add("spring.datasource.url", () -> jdbcUrl);
        registry.add("spring.datasource.username", () -> username);
        registry.add("spring.datasource.password", () -> password);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    }

    static void enforceStrictModeOrThrow(boolean dockerAvailable, boolean requireTestcontainers) {
        if (!dockerAvailable && requireTestcontainers) {
            throw new IllegalStateException(
                    "Testcontainers is required (" + REQUIRE_TESTCONTAINERS_PROPERTY + "=true / "
                            + REQUIRE_TESTCONTAINERS_ENV + "=true) "
                            + "but Docker is unavailable. Refusing silent fallback to local PostgreSQL or in-memory DB."
            );
        }
    }

    private static void ensureEvaluated() {
        if (evaluated) {
            return;
        }
        synchronized (LOCK) {
            if (evaluated) {
                return;
            }
            boolean dockerAvailable = isDockerAvailable();
            boolean strictMode = isTestcontainersRequired();
            enforceStrictModeOrThrow(dockerAvailable, strictMode);

            if (dockerAvailable) {
                PostgreSQLContainer pg = new PostgreSQLContainer(
                        DockerImageName.parse(PINNED_IMAGE).asCompatibleSubstituteFor("postgres")
                );
                pg.withDatabaseName("vorix_context_test")
                        .withUsername("vorix_test")
                        .withPassword("vorix_test")
                        .withCreateContainerCmdModifier(cmd ->
                                cmd.getHostConfig().withShmSize(1024L * 1024L * 1024L));
                pg.start();
                Runtime.getRuntime().addShutdownHook(new Thread(pg::close));
                jdbcUrl = pg.getJdbcUrl();
                username = pg.getUsername();
                password = pg.getPassword();
                backendMode = BackendMode.TESTCONTAINERS;
                evaluated = true;
                return;
            }

            // Controlled local ephemeral PostgreSQL fallback ONLY when PG >= 16 and pgvector >= 0.8.0 are present
            String adminUser = resolveEnvOrDefault("VORIX_TEST_PG_USER", "postgres");
            String adminPass = resolveLocalPgPassword();
            String adminUrl = resolveEnvOrDefault("VORIX_TEST_PG_ADMIN_URL", "jdbc:postgresql://localhost:5432/postgres");
            try (Connection conn = DriverManager.getConnection(adminUrl, adminUser, adminPass)) {
                String compatibilityError = verifyLocalPostgresCompatibility(conn);
                if (compatibilityError != null) {
                    backendMode = BackendMode.UNAVAILABLE;
                    unavailableReason = "Docker is unavailable and local PostgreSQL fallback does not satisfy requirements: "
                            + compatibilityError;
                    evaluated = true;
                    return;
                }
                String dbName = "vorix_it_context_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("CREATE DATABASE " + dbName);
                }
                Runtime.getRuntime().addShutdownHook(new Thread(() -> dropEphemeralDb(adminUrl, adminUser, adminPass, dbName)));
                jdbcUrl = replaceDatabaseName(adminUrl, dbName);
                username = adminUser;
                password = adminPass;
                backendMode = BackendMode.LOCAL_EPHEMERAL_POSTGRES;
            } catch (Exception ex) {
                backendMode = BackendMode.UNAVAILABLE;
                unavailableReason = "Docker is unavailable and local PostgreSQL (" + adminUrl
                        + ") could not be reached for ephemeral test DB creation: " + ex.getMessage();
            }
            evaluated = true;
        }
    }

    private static String verifyLocalPostgresCompatibility(Connection conn) throws Exception {
        try (Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT current_setting('server_version_num')::INTEGER")) {
                rs.next();
                int versionNum = rs.getInt(1);
                if (versionNum < 160000) {
                    return "PostgreSQL >= 16.0 required, found server_version_num=" + versionNum;
                }
            }
            Map<String, String> available = new HashMap<>();
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT name, COALESCE(installed_version, default_version) FROM pg_available_extensions "
                            + "WHERE name IN ('vector', 'pg_trgm', 'pgcrypto')"
            )) {
                while (rs.next()) {
                    available.put(rs.getString(1), rs.getString(2));
                }
            }
            String vectorVer = available.get("vector");
            if (vectorVer == null || !isVersionAtLeast080(vectorVer)) {
                return "pgvector >= 0.8.0 required, found " + (vectorVer != null ? vectorVer : "NONE");
            }
            if (!available.containsKey("pg_trgm")) {
                return "extension pg_trgm is not available";
            }
            if (!available.containsKey("pgcrypto")) {
                return "extension pgcrypto is not available";
            }
        }
        return null;
    }

    private static boolean isVersionAtLeast080(String version) {
        String numeric = version.replaceAll("[^0-9.].*$", "");
        String[] parts = numeric.split("\\.");
        int major = parts.length > 0 && !parts[0].isEmpty() ? Integer.parseInt(parts[0]) : 0;
        int minor = parts.length > 1 && !parts[1].isEmpty() ? Integer.parseInt(parts[1]) : 0;
        return major > 0 || minor >= 8;
    }

    private static String replaceDatabaseName(String adminUrl, String dbName) {
        int slash = adminUrl.lastIndexOf('/');
        if (slash < 0) {
            return "jdbc:postgresql://localhost:5432/" + dbName;
        }
        return adminUrl.substring(0, slash + 1) + dbName;
    }

    public static boolean isTestcontainersRequired() {
        return Boolean.parseBoolean(System.getProperty(REQUIRE_TESTCONTAINERS_PROPERTY, "false"))
                || Boolean.parseBoolean(System.getenv().getOrDefault(REQUIRE_TESTCONTAINERS_ENV, "false"));
    }

    private static boolean isDockerAvailable() {
        try {
            return DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable ex) {
            return false;
        }
    }

    private static String resolveEnvOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val != null && !val.isBlank()) ? val : fallback;
    }

    private static String resolveLocalPgPassword() {
        String env = System.getenv("VORIX_TEST_PG_PASSWORD");
        if (env != null && !env.isBlank()) {
            return env;
        }
        String dbPass = System.getenv("DB_PASSWORD");
        if (dbPass != null && !dbPass.isBlank()) {
            return dbPass;
        }
        for (Path candidate : List.of(Path.of(".env"), Path.of("../.env"))) {
            try {
                Path normalized = candidate.toAbsolutePath().normalize();
                if (Files.isRegularFile(normalized)) {
                    for (String line : Files.readAllLines(normalized)) {
                        if (line.startsWith("VORIX_TEST_PG_PASSWORD=")) {
                            return line.substring("VORIX_TEST_PG_PASSWORD=".length()).trim();
                        }
                        if (line.startsWith("DB_PASSWORD=")) {
                            return line.substring("DB_PASSWORD=".length()).trim();
                        }
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return "postgres";
    }

    private static void dropEphemeralDb(String adminUrl, String user, String pass, String dbName) {
        try (Connection conn = DriverManager.getConnection(adminUrl, user, pass);
             Statement stmt = conn.createStatement()) {
            stmt.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + dbName + "' AND pid <> pg_backend_pid()");
            stmt.execute("DROP DATABASE IF EXISTS " + dbName);
        } catch (Exception ignored) {
        }
    }
}

package com.vorix.projectservice.integration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.UUID;

/**
 * Provides real PostgreSQL for integration tests.
 * Uses pinned Testcontainers pgvector/pgvector:0.8.7-pg16 (shm_size=1GB) whenever Docker is available,
 * and falls back to an isolated ephemeral database on local PostgreSQL when Docker Desktop is stopped.
 */
public abstract class PostgresTestSupport {

    private static final String PINNED_IMAGE = "pgvector/pgvector:0.8.7-pg16";
    private static final Object LOCK = new Object();

    private static volatile boolean initialized = false;
    private static volatile String jdbcUrl;
    private static volatile String username;
    private static volatile String password;

    protected static void ensurePostgresStarted() {
        if (initialized) {
            return;
        }
        synchronized (LOCK) {
            if (initialized) {
                return;
            }
            if (isDockerAvailable()) {
                PostgreSQLContainer pg = new PostgreSQLContainer(
                        DockerImageName.parse(PINNED_IMAGE).asCompatibleSubstituteFor("postgres")
                );
                pg.withDatabaseName("vorix_project_test")
                        .withUsername("vorix_test")
                        .withPassword("vorix_test")
                        .withCreateContainerCmdModifier(cmd ->
                                cmd.getHostConfig().withShmSize(1024L * 1024L * 1024L));
                pg.start();
                Runtime.getRuntime().addShutdownHook(new Thread(pg::close));
                jdbcUrl = pg.getJdbcUrl();
                username = pg.getUsername();
                password = pg.getPassword();
            } else {
                if (isTestcontainersRequired()) {
                    throw new IllegalStateException(
                            "Testcontainers is required (vorix.test.requireTestcontainers=true / VORIX_TEST_REQUIRE_TESTCONTAINERS=true) "
                                    + "but Docker is unavailable. Refusing silent fallback to local PostgreSQL."
                    );
                }
                String dbName = "vorix_it_project_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
                String adminUser = resolveEnvOrDefault("VORIX_TEST_PG_USER", "postgres");
                String adminPass = resolveLocalPgPassword();
                String adminUrl = resolveEnvOrDefault("VORIX_TEST_PG_ADMIN_URL", "jdbc:postgresql://localhost:5432/postgres");
                try (Connection conn = DriverManager.getConnection(adminUrl, adminUser, adminPass);
                     Statement stmt = conn.createStatement()) {
                    stmt.execute("CREATE DATABASE " + dbName);
                } catch (Exception ex) {
                    throw new IllegalStateException(
                            "Docker is unavailable and local PostgreSQL ephemeral test database creation failed.", ex
                    );
                }
                Runtime.getRuntime().addShutdownHook(new Thread(() -> dropEphemeralDb(adminUrl, adminUser, adminPass, dbName)));
                jdbcUrl = "jdbc:postgresql://localhost:5432/" + dbName;
                username = adminUser;
                password = adminPass;
            }
            initialized = true;
        }
    }

    @DynamicPropertySource
    static void registerDatasourceProperties(DynamicPropertyRegistry registry) {
        ensurePostgresStarted();
        registry.add("spring.datasource.url", () -> jdbcUrl);
        registry.add("spring.datasource.username", () -> username);
        registry.add("spring.datasource.password", () -> password);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    }

    private static boolean isTestcontainersRequired() {
        return Boolean.parseBoolean(System.getProperty("vorix.test.requireTestcontainers", "false"))
                || Boolean.parseBoolean(System.getenv().getOrDefault("VORIX_TEST_REQUIRE_TESTCONTAINERS", "false"));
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
        try {
            Path envFile = Path.of("../.env").normalize();
            if (Files.isRegularFile(envFile)) {
                for (String line : Files.readAllLines(envFile)) {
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

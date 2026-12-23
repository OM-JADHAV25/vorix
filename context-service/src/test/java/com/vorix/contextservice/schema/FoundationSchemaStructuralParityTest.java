package com.vorix.contextservice.schema;

import com.vorix.contextservice.schema.FoundationSchemaModel.CheckConstraintDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.SchemaDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.TableDefinition;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

class FoundationSchemaStructuralParityTest {

    static Path resolveFoundationContractPath() {
        List<Path> candidates = List.of(
                Path.of("../contracts/db/vorix_context_db_foundation.sql"),
                Path.of("contracts/db/vorix_context_db_foundation.sql")
        );
        for (Path candidate : candidates) {
            Path normalized = candidate.toAbsolutePath().normalize();
            if (Files.isRegularFile(normalized)) {
                return normalized;
            }
        }
        throw new IllegalStateException("Could not locate contracts/db/vorix_context_db_foundation.sql");
    }

    static String readMigration(String fileName) throws IOException {
        List<Path> candidates = List.of(
                Path.of("src/main/resources/db/migration/" + fileName),
                Path.of("context-service/src/main/resources/db/migration/" + fileName)
        );
        for (Path candidate : candidates) {
            Path normalized = candidate.toAbsolutePath().normalize();
            if (Files.isRegularFile(normalized)) {
                return Files.readString(normalized, StandardCharsets.UTF_8);
            }
        }
        throw new IllegalStateException("Could not locate migration " + fileName);
    }

    @Test
    void shouldMatchApprovedFoundationSchemaStructurallyAcrossAllDimensions() throws IOException {
        String contractSql = Files.readString(resolveFoundationContractPath(), StandardCharsets.UTF_8);
        String v1Sql = readMigration("V1__context_db_foundation.sql");

        SchemaDefinition expected = SqlFoundationSchemaParser.parse(contractSql);
        SchemaDefinition actual = SqlFoundationSchemaParser.parse(v1Sql);

        List<String> diffs = FoundationSchemaComparator.compare(expected, actual);
        assertThat(diffs)
                .as("Structural drift between contracts/db/vorix_context_db_foundation.sql and V1__context_db_foundation.sql")
                .isEmpty();

        assertThat(actual.tables().keySet()).containsExactlyInAnyOrder(
                "context_project_lifecycle_state",
                "context_repository_state",
                "context_index_generations",
                "context_branch_index_state"
        );
        assertThat(actual.indexes().keySet()).containsExactly("idx_context_gen_active_lookup");

        TableDefinition generations = actual.tables().get("context_index_generations");
        assertThat(generations.checkConstraints())
                .extracting(CheckConstraintDefinition::normalizedExpression)
                .noneMatch(expr -> expr.contains("'FAILED'"));
    }

    @Test
    void shouldEnsureLaterMigrationsDoNotMutateFoundationTables() throws IOException {
        List<String> foundationTables = List.of(
                "context_project_lifecycle_state",
                "context_repository_state",
                "context_index_generations",
                "context_branch_index_state"
        );
        for (String migration : List.of(
                "V2__context_jobs_idempotency_and_outbox.sql",
                "V3__context_snapshots_symbols_chunks_and_vectors.sql",
                "V4__context_repository_snapshots_and_checkpoints.sql"
        )) {
            String sqlLower = readMigration(migration).toLowerCase(Locale.ROOT);
            for (String table : foundationTables) {
                assertThat(sqlLower).doesNotContain("alter table " + table);
                assertThat(sqlLower).doesNotContain("drop table " + table);
                assertThat(sqlLower).doesNotContain("drop table if exists " + table);
            }
            assertThat(sqlLower).doesNotContain("drop index idx_context_gen_active_lookup");
        }
    }

    @Test
    void shouldDetectEveryClassOfStructuralDrift() throws IOException {
        String contractSql = Files.readString(resolveFoundationContractPath(), StandardCharsets.UTF_8);
        SchemaDefinition baseline = SqlFoundationSchemaParser.parse(contractSql);

        // 1. Column data type drift (project_id UUID instead of BIGINT)
        assertDriftDetected(baseline, contractSql.replace(
                "project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991)",
                "project_id UUID NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991)"
        ), "Column type drift");

        // 2. Nullability drift (active_commit_sha NOT NULL instead of NULL)
        assertDriftDetected(baseline, contractSql.replace(
                "active_commit_sha VARCHAR(40) NULL",
                "active_commit_sha VARCHAR(40) NOT NULL"
        ), "Column nullability drift");

        // 3. Default drift (activation_seq DEFAULT 1 instead of DEFAULT 0)
        assertDriftDetected(baseline, contractSql.replace(
                "activation_seq BIGINT NOT NULL DEFAULT 0",
                "activation_seq BIGINT NOT NULL DEFAULT 1"
        ), "Column default drift");

        // 4. Primary key column order drift
        assertDriftDetected(baseline, contractSql.replace(
                "PRIMARY KEY (repository_id, link_version, ref_name)",
                "PRIMARY KEY (repository_id, ref_name, link_version)"
        ), "Primary key drift");

        // 5. Foreign key drift (missing REFERENCES)
        assertDriftDetected(baseline, contractSql.replace(
                "active_generation_id UUID NULL REFERENCES context_index_generations(generation_id)",
                "active_generation_id UUID NULL"
        ), "foreign key");

        // 6. Unexpected unique constraint drift
        assertDriftDetected(baseline, contractSql.replace(
                "ref_name VARCHAR(255) NOT NULL,\n    target_commit_sha",
                "ref_name VARCHAR(255) NOT NULL UNIQUE,\n    target_commit_sha"
        ), "Unexpected unique constraint");

        // 7. Check constraint drift (unsupported FAILED status added to context_index_generations)
        assertDriftDetected(baseline, contractSql.replace(
                "CHECK (status IN ('BUILDING', 'ACTIVE', 'SUPERSEDED', 'REVOKED'))",
                "CHECK (status IN ('BUILDING', 'ACTIVE', 'SUPERSEDED', 'REVOKED', 'FAILED'))"
        ), "check constraint");

        // 8. Index predicate drift (dropping WHERE status = 'ACTIVE')
        assertDriftDetected(baseline, contractSql.replace(
                "WHERE status = 'ACTIVE';",
                ";"
        ), "Index definition drift");

        // 9. Missing column drift
        assertDriftDetected(baseline, contractSql.replace(
                "    last_event_id UUID NOT NULL,\n",
                ""
        ), "Missing column");
    }

    private static void assertDriftDetected(SchemaDefinition baseline, String mutatedSql, String expectedMessageFragment) {
        SchemaDefinition mutated = SqlFoundationSchemaParser.parse(mutatedSql);
        List<String> diffs = FoundationSchemaComparator.compare(baseline, mutated);
        assertThat(diffs)
                .as("Expected comparator to detect drift containing '%s'", expectedMessageFragment)
                .isNotEmpty()
                .anySatisfy(diff -> assertThat(diff.toLowerCase(Locale.ROOT))
                        .contains(expectedMessageFragment.toLowerCase(Locale.ROOT)));
    }
}

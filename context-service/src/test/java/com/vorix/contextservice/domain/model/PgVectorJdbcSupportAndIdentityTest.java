package com.vorix.contextservice.domain.model;

import com.pgvector.PGvector;
import com.vorix.contextservice.domain.enums.IndexGenerationStatus;
import com.vorix.contextservice.domain.validation.ShaHexValidator;
import com.vorix.contextservice.infrastructure.persistence.PgVectorJdbcSupport;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PgVectorJdbcSupportAndIdentityTest {

    private final PgVectorJdbcSupport pgVectorJdbcSupport = new PgVectorJdbcSupport();

    @Test
    void shouldConvertValid1024DimensionVectorRoundTrip() {
        float[] raw = new float[1024];
        raw[0] = 0.5f;
        raw[1023] = -0.25f;

        PGvector pgVector = pgVectorJdbcSupport.toPgVector(raw, (short) 1024);
        float[] roundTripped = pgVectorJdbcSupport.fromPgVector(pgVector);

        assertThat(roundTripped).hasSize(1024);
        assertThat(roundTripped[0]).isEqualTo(0.5f);
        assertThat(roundTripped[1023]).isEqualTo(-0.25f);
    }

    @Test
    void shouldRejectMismatchedOrNonFiniteVectors() {
        assertThatThrownBy(() -> pgVectorJdbcSupport.toPgVector(new float[512], (short) 1024))
                .isInstanceOf(IllegalArgumentException.class);

        float[] withNan = new float[1024];
        withNan[10] = Float.NaN;
        assertThatThrownBy(() -> pgVectorJdbcSupport.toPgVector(withNan, (short) 1024))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldEnforceDistinctEmbeddingIdentityAndGenerationStatusGuardrails() {
        EmbeddingIdentity id = new EmbeddingIdentity("openai", "text-embedding-3-small", "v1:dim1024:cosine", (short) 1024);
        assertThat(id.dimensions()).isEqualTo((short) 1024);

        assertThatThrownBy(() -> new EmbeddingIdentity("", "text-embedding-3-small", "v1", (short) 1024))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShaHexValidator.requireNonZeroSha1Hex40(ShaHexValidator.ZERO_SHA1, "targetCommitSha"))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(Arrays.stream(IndexGenerationStatus.values()).map(Enum::name))
                .containsExactlyInAnyOrder("BUILDING", "ACTIVE", "SUPERSEDED", "REVOKED")
                .doesNotContain("FAILED");
    }
}

package com.vorix.contextservice.infrastructure.persistence;

import com.pgvector.PGvector;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Provides validated PGvector conversion and JDBC connection type registration.
 */
@Component
public class PgVectorJdbcSupport {

    public void registerVectorType(Connection connection) throws SQLException {
        PGvector.addVectorType(connection);
    }

    public PGvector toPgVector(float[] values, short expectedDimensions) {
        if (expectedDimensions <= 0) {
            throw new IllegalArgumentException("expectedDimensions must be positive");
        }
        if (values == null || values.length != expectedDimensions) {
            throw new IllegalArgumentException(
                    "Vector length must equal expected dimensions (" + expectedDimensions + ")"
            );
        }
        for (int i = 0; i < values.length; i++) {
            if (!Float.isFinite(values[i])) {
                throw new IllegalArgumentException("Vector element at index " + i + " must be finite");
            }
        }
        return new PGvector(values);
    }

    public float[] fromPgVector(PGvector vector) {
        if (vector == null) {
            throw new IllegalArgumentException("PGvector must not be null");
        }
        return vector.toArray();
    }
}

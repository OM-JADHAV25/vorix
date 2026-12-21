package com.vorix.contextservice.schema;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Normalized relational structural model extracted from DDL or PostgreSQL system catalogs.
 */
public final class FoundationSchemaModel {

    private FoundationSchemaModel() {
    }

    public record SchemaDefinition(
            Map<String, TableDefinition> tables,
            Map<String, IndexDefinition> indexes
    ) {
    }

    public record TableDefinition(
            String name,
            List<ColumnDefinition> columns,
            List<String> primaryKeyColumns,
            Set<ForeignKeyDefinition> foreignKeys,
            Set<UniqueConstraintDefinition> uniqueConstraints,
            Set<CheckConstraintDefinition> checkConstraints
    ) {
    }

    public record ColumnDefinition(
            String name,
            String canonicalDataType,
            boolean nullable,
            String normalizedDefault
    ) {
    }

    public record ForeignKeyDefinition(
            List<String> columns,
            String referencedTable,
            List<String> referencedColumns,
            String onDeleteAction,
            String onUpdateAction
    ) {
    }

    public record UniqueConstraintDefinition(
            List<String> columns
    ) {
    }

    public record CheckConstraintDefinition(
            String normalizedExpression
    ) {
    }

    public record IndexDefinition(
            String name,
            String tableName,
            boolean unique,
            String accessMethod,
            List<String> keyColumns,
            String normalizedWherePredicate
    ) {
    }
}

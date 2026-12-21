package com.vorix.contextservice.schema;

import com.vorix.contextservice.schema.FoundationSchemaModel.CheckConstraintDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ColumnDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ForeignKeyDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.IndexDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.SchemaDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.TableDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.UniqueConstraintDefinition;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Compares two normalized SchemaDefinitions across tables, columns, data types, nullability,
 * defaults, primary keys, foreign keys, unique constraints, check constraints, and indexes.
 */
public final class FoundationSchemaComparator {

    private FoundationSchemaComparator() {
    }

    public static List<String> compare(SchemaDefinition expected, SchemaDefinition actual) {
        List<String> diffs = new ArrayList<>();

        Set<String> expectedTables = expected.tables().keySet();
        Set<String> actualTables = actual.tables().keySet();

        for (String t : expectedTables) {
            if (!actualTables.contains(t)) {
                diffs.add("Missing table: " + t);
            }
        }
        for (String t : actualTables) {
            if (!expectedTables.contains(t)) {
                diffs.add("Unexpected extra table: " + t);
            }
        }

        for (String tableName : expectedTables) {
            if (!actualTables.contains(tableName)) {
                continue;
            }
            compareTable(expected.tables().get(tableName), actual.tables().get(tableName), diffs);
        }

        compareIndexes(expected.indexes(), actual.indexes(), diffs);
        return diffs;
    }

    private static void compareTable(TableDefinition exp, TableDefinition act, List<String> diffs) {
        String tbl = exp.name();

        Map<String, ColumnDefinition> expCols = exp.columns().stream()
                .collect(Collectors.toMap(ColumnDefinition::name, Function.identity()));
        Map<String, ColumnDefinition> actCols = act.columns().stream()
                .collect(Collectors.toMap(ColumnDefinition::name, Function.identity()));

        for (ColumnDefinition c : exp.columns()) {
            if (!actCols.containsKey(c.name())) {
                diffs.add("Missing column: " + tbl + "." + c.name());
            }
        }
        for (ColumnDefinition c : act.columns()) {
            if (!expCols.containsKey(c.name())) {
                diffs.add("Unexpected extra column: " + tbl + "." + c.name());
            }
        }
        for (ColumnDefinition ec : exp.columns()) {
            ColumnDefinition ac = actCols.get(ec.name());
            if (ac == null) {
                continue;
            }
            if (!Objects.equals(ec.canonicalDataType(), ac.canonicalDataType())) {
                diffs.add("Column type drift on " + tbl + "." + ec.name()
                        + ": expected=" + ec.canonicalDataType() + ", actual=" + ac.canonicalDataType());
            }
            if (ec.nullable() != ac.nullable()) {
                diffs.add("Column nullability drift on " + tbl + "." + ec.name()
                        + ": expected nullable=" + ec.nullable() + ", actual nullable=" + ac.nullable());
            }
            if (!Objects.equals(ec.normalizedDefault(), ac.normalizedDefault())) {
                diffs.add("Column default drift on " + tbl + "." + ec.name()
                        + ": expected=" + ec.normalizedDefault() + ", actual=" + ac.normalizedDefault());
            }
        }

        if (!Objects.equals(exp.primaryKeyColumns(), act.primaryKeyColumns())) {
            diffs.add("Primary key drift on " + tbl
                    + ": expected=" + exp.primaryKeyColumns() + ", actual=" + act.primaryKeyColumns());
        }

        for (ForeignKeyDefinition fk : exp.foreignKeys()) {
            if (!act.foreignKeys().contains(fk)) {
                diffs.add("Missing or mismatched foreign key on " + tbl + ": " + fk);
            }
        }
        for (ForeignKeyDefinition fk : act.foreignKeys()) {
            if (!exp.foreignKeys().contains(fk)) {
                diffs.add("Unexpected foreign key on " + tbl + ": " + fk);
            }
        }

        for (UniqueConstraintDefinition uk : exp.uniqueConstraints()) {
            if (!act.uniqueConstraints().contains(uk)) {
                diffs.add("Missing unique constraint on " + tbl + ": " + uk);
            }
        }
        for (UniqueConstraintDefinition uk : act.uniqueConstraints()) {
            if (!exp.uniqueConstraints().contains(uk)) {
                diffs.add("Unexpected unique constraint on " + tbl + ": " + uk);
            }
        }

        for (CheckConstraintDefinition chk : exp.checkConstraints()) {
            if (!act.checkConstraints().contains(chk)) {
                diffs.add("Missing or drifted check constraint on " + tbl + ": " + chk.normalizedExpression());
            }
        }
        for (CheckConstraintDefinition chk : act.checkConstraints()) {
            if (!exp.checkConstraints().contains(chk)) {
                diffs.add("Unexpected check constraint on " + tbl + ": " + chk.normalizedExpression());
            }
        }
    }

    private static void compareIndexes(
            Map<String, IndexDefinition> expected,
            Map<String, IndexDefinition> actual,
            List<String> diffs
    ) {
        for (String name : expected.keySet()) {
            if (!actual.containsKey(name)) {
                diffs.add("Missing index: " + name);
            }
        }
        for (String name : actual.keySet()) {
            if (!expected.containsKey(name)) {
                diffs.add("Unexpected extra index: " + name);
            }
        }
        for (Map.Entry<String, IndexDefinition> entry : expected.entrySet()) {
            IndexDefinition act = actual.get(entry.getKey());
            if (act == null) {
                continue;
            }
            IndexDefinition exp = entry.getValue();
            if (!Objects.equals(exp, act)) {
                diffs.add("Index definition drift on " + entry.getKey()
                        + ": expected=" + exp + ", actual=" + act);
            }
        }
    }
}

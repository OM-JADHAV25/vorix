package com.vorix.contextservice.schema;

import com.vorix.contextservice.schema.FoundationSchemaModel.CheckConstraintDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ColumnDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.ForeignKeyDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.IndexDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.SchemaDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.TableDefinition;
import com.vorix.contextservice.schema.FoundationSchemaModel.UniqueConstraintDefinition;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses PostgreSQL DDL (CREATE TABLE / CREATE INDEX) into a normalized structural schema model.
 * Ignores SQL comments, DO $$ ... $$ PL/pgSQL blocks, and CREATE EXTENSION statements so structural
 * table/constraint/index comparison is strictly semantic rather than raw string matching.
 */
public final class SqlFoundationSchemaParser {

    private static final Pattern CREATE_TABLE_HEADER = Pattern.compile(
            "^CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([a-zA-Z0-9_.\"']+)\\s*\\((.*)\\)\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL
    );

    private static final Pattern CREATE_INDEX_PATTERN = Pattern.compile(
            "^CREATE\\s+(UNIQUE\\s+)?INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([a-zA-Z0-9_.\"]+)\\s+ON\\s+([a-zA-Z0-9_.\"]+)\\s*(?:USING\\s+([a-zA-Z0-9_]+)\\s*)?\\(([^)]+)\\)(?:\\s+WHERE\\s+(.*))?$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL
    );

    private SqlFoundationSchemaParser() {
    }

    public static SchemaDefinition parse(String sql) {
        String cleaned = stripCommentsAndDollarBlocks(sql);
        List<String> statements = splitTopLevelStatements(cleaned);

        Map<String, TableDefinition> tables = new LinkedHashMap<>();
        Map<String, IndexDefinition> indexes = new LinkedHashMap<>();

        for (String rawStatement : statements) {
            String stmt = rawStatement.trim();
            if (stmt.isEmpty()) {
                continue;
            }
            String upper = stmt.toUpperCase(Locale.ROOT);
            if (upper.startsWith("CREATE TABLE")) {
                TableDefinition table = parseCreateTable(stmt);
                tables.put(table.name(), table);
            } else if (upper.startsWith("CREATE INDEX") || upper.startsWith("CREATE UNIQUE INDEX")) {
                IndexDefinition index = parseCreateIndex(stmt);
                indexes.put(index.name(), index);
            }
        }
        return new SchemaDefinition(tables, indexes);
    }

    private static TableDefinition parseCreateTable(String stmt) {
        Matcher matcher = CREATE_TABLE_HEADER.matcher(stmt);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Could not parse CREATE TABLE statement: " + stmt);
        }
        String tableName = normalizeIdentifier(matcher.group(1));
        String body = matcher.group(2);

        List<String> items = splitTopLevelCommaItems(body);
        List<ColumnDefinition> columns = new ArrayList<>();
        List<String> primaryKeyColumns = new ArrayList<>();
        Set<ForeignKeyDefinition> foreignKeys = new LinkedHashSet<>();
        Set<UniqueConstraintDefinition> uniqueConstraints = new LinkedHashSet<>();
        Set<CheckConstraintDefinition> checkConstraints = new LinkedHashSet<>();

        for (String rawItem : items) {
            String item = rawItem.trim();
            if (item.isEmpty()) {
                continue;
            }
            String working = item;
            if (working.toUpperCase(Locale.ROOT).startsWith("CONSTRAINT ")) {
                working = stripConstraintPrefix(working);
            }
            String upper = working.toUpperCase(Locale.ROOT);
            if (upper.startsWith("PRIMARY KEY")) {
                List<String> cols = parseParenthesizedColumnList(working.substring("PRIMARY KEY".length()).trim());
                primaryKeyColumns.clear();
                primaryKeyColumns.addAll(cols);
            } else if (upper.startsWith("UNIQUE")) {
                List<String> cols = parseParenthesizedColumnList(working.substring("UNIQUE".length()).trim());
                uniqueConstraints.add(new UniqueConstraintDefinition(cols));
            } else if (upper.startsWith("CHECK")) {
                String expr = extractFirstParenthesizedGroup(working.substring("CHECK".length()).trim());
                checkConstraints.add(new CheckConstraintDefinition(normalizeExpression(expr)));
            } else if (upper.startsWith("FOREIGN KEY")) {
                foreignKeys.add(parseTableLevelForeignKey(working));
            } else {
                parseColumnDefinition(
                        item,
                        columns,
                        primaryKeyColumns,
                        foreignKeys,
                        uniqueConstraints,
                        checkConstraints
                );
            }
        }

        // Primary key columns are implicitly NOT NULL in PostgreSQL
        List<ColumnDefinition> finalizedColumns = new ArrayList<>();
        for (ColumnDefinition col : columns) {
            boolean isPk = primaryKeyColumns.contains(col.name());
            finalizedColumns.add(new ColumnDefinition(
                    col.name(),
                    col.canonicalDataType(),
                    isPk ? false : col.nullable(),
                    col.normalizedDefault()
            ));
        }

        return new TableDefinition(
                tableName,
                List.copyOf(finalizedColumns),
                List.copyOf(primaryKeyColumns),
                Set.copyOf(foreignKeys),
                Set.copyOf(uniqueConstraints),
                Set.copyOf(checkConstraints)
        );
    }

    private static void parseColumnDefinition(
            String item,
            List<ColumnDefinition> columns,
            List<String> primaryKeyColumns,
            Set<ForeignKeyDefinition> foreignKeys,
            Set<UniqueConstraintDefinition> uniqueConstraints,
            Set<CheckConstraintDefinition> checkConstraints
    ) {
        List<String> tokens = tokenizePreservingParensAndQuotes(item);
        if (tokens.size() < 2) {
            throw new IllegalArgumentException("Invalid column definition: " + item);
        }
        String colName = normalizeIdentifier(tokens.get(0));
        int idx = 1;

        // Parse multi-word SQL types (e.g., CHARACTER VARYING(16), TIMESTAMP WITH TIME ZONE)
        StringBuilder typeBuilder = new StringBuilder();
        while (idx < tokens.size() && !isColumnConstraintKeyword(tokens, idx)) {
            if (!typeBuilder.isEmpty()) {
                typeBuilder.append(' ');
            }
            typeBuilder.append(tokens.get(idx));
            idx++;
        }
        String canonicalType = normalizeDataType(typeBuilder.toString());

        boolean nullable = true;
        String defaultExpr = null;

        while (idx < tokens.size()) {
            String tokUpper = tokens.get(idx).toUpperCase(Locale.ROOT);
            if ("CONSTRAINT".equals(tokUpper)) {
                idx += 2; // skip CONSTRAINT <name>
            } else if ("NOT".equals(tokUpper) && idx + 1 < tokens.size()
                    && "NULL".equalsIgnoreCase(tokens.get(idx + 1))) {
                nullable = false;
                idx += 2;
            } else if ("NULL".equals(tokUpper)) {
                nullable = true;
                idx++;
            } else if ("PRIMARY".equals(tokUpper) && idx + 1 < tokens.size()
                    && "KEY".equalsIgnoreCase(tokens.get(idx + 1))) {
                nullable = false;
                primaryKeyColumns.clear();
                primaryKeyColumns.add(colName);
                idx += 2;
            } else if ("UNIQUE".equals(tokUpper)) {
                uniqueConstraints.add(new UniqueConstraintDefinition(List.of(colName)));
                idx++;
            } else if ("DEFAULT".equals(tokUpper)) {
                idx++;
                StringBuilder def = new StringBuilder();
                while (idx < tokens.size() && !isColumnConstraintKeyword(tokens, idx)) {
                    if (!def.isEmpty()) {
                        def.append(' ');
                    }
                    def.append(tokens.get(idx));
                    idx++;
                }
                defaultExpr = normalizeDefault(def.toString());
            } else if ("CHECK".equals(tokUpper)) {
                idx++;
                if (idx < tokens.size()) {
                    String expr = unwrapOuterParens(tokens.get(idx));
                    checkConstraints.add(new CheckConstraintDefinition(normalizeExpression(expr)));
                    idx++;
                }
            } else if ("REFERENCES".equals(tokUpper)) {
                idx++;
                String refTarget = tokens.get(idx++);
                String refTable;
                List<String> refCols;
                int parenPos = refTarget.indexOf('(');
                if (parenPos >= 0) {
                    refTable = normalizeIdentifier(refTarget.substring(0, parenPos));
                    refCols = parseParenthesizedColumnList(refTarget.substring(parenPos));
                } else {
                    refTable = normalizeIdentifier(refTarget);
                    if (idx < tokens.size() && tokens.get(idx).startsWith("(")) {
                        refCols = parseParenthesizedColumnList(tokens.get(idx++));
                    } else {
                        refCols = List.of();
                    }
                }
                String onDelete = "NO ACTION";
                String onUpdate = "NO ACTION";
                while (idx + 2 < tokens.size() && "ON".equalsIgnoreCase(tokens.get(idx))) {
                    String event = tokens.get(idx + 1).toUpperCase(Locale.ROOT);
                    idx += 2;
                    String action = parseReferentialAction(tokens, idx);
                    idx += action.contains(" ") ? 2 : 1;
                    if ("DELETE".equals(event)) {
                        onDelete = action;
                    } else if ("UPDATE".equals(event)) {
                        onUpdate = action;
                    }
                }
                foreignKeys.add(new ForeignKeyDefinition(List.of(colName), refTable, refCols, onDelete, onUpdate));
            } else {
                idx++;
            }
        }

        columns.add(new ColumnDefinition(colName, canonicalType, nullable, defaultExpr));
    }

    private static ForeignKeyDefinition parseTableLevelForeignKey(String working) {
        Pattern fkPattern = Pattern.compile(
                "^FOREIGN\\s+KEY\\s*\\(([^)]+)\\)\\s+REFERENCES\\s+([a-zA-Z0-9_.\"]+)\\s*\\(([^)]+)\\)(.*)$",
                Pattern.CASE_INSENSITIVE | Pattern.DOTALL
        );
        Matcher m = fkPattern.matcher(working.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException("Could not parse FOREIGN KEY constraint: " + working);
        }
        List<String> localCols = parseCommaColumnNames(m.group(1));
        String targetTable = normalizeIdentifier(m.group(2));
        List<String> targetCols = parseCommaColumnNames(m.group(3));
        String tail = m.group(4).toUpperCase(Locale.ROOT);
        String onDelete = extractAction(tail, "ON DELETE");
        String onUpdate = extractAction(tail, "ON UPDATE");
        return new ForeignKeyDefinition(localCols, targetTable, targetCols, onDelete, onUpdate);
    }

    private static String extractAction(String tailUpper, String prefix) {
        int idx = tailUpper.indexOf(prefix);
        if (idx < 0) {
            return "NO ACTION";
        }
        String rest = tailUpper.substring(idx + prefix.length()).trim();
        if (rest.startsWith("CASCADE")) {
            return "CASCADE";
        }
        if (rest.startsWith("RESTRICT")) {
            return "RESTRICT";
        }
        if (rest.startsWith("SET NULL")) {
            return "SET NULL";
        }
        if (rest.startsWith("SET DEFAULT")) {
            return "SET DEFAULT";
        }
        return "NO ACTION";
    }

    private static IndexDefinition parseCreateIndex(String stmt) {
        Matcher matcher = CREATE_INDEX_PATTERN.matcher(stmt);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Could not parse CREATE INDEX statement: " + stmt);
        }
        boolean unique = matcher.group(1) != null;
        String name = normalizeIdentifier(matcher.group(2));
        String table = normalizeIdentifier(matcher.group(3));
        String method = matcher.group(4) != null ? matcher.group(4).trim().toLowerCase(Locale.ROOT) : "btree";
        List<String> cols = parseCommaColumnNames(matcher.group(5));
        String where = matcher.group(6) != null ? normalizeExpression(matcher.group(6)) : null;
        return new IndexDefinition(name, table, unique, method, cols, where);
    }

    public static String normalizeDataType(String rawType) {
        String compact = rawType.trim().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
        compact = compact.replaceAll("\\s*\\(\\s*", "(").replaceAll("\\s*\\)", ")");
        if (compact.equals("int8") || compact.equals("bigint")) {
            return "bigint";
        }
        if (compact.equals("int4") || compact.equals("int") || compact.equals("integer")) {
            return "integer";
        }
        if (compact.equals("int2") || compact.equals("smallint")) {
            return "smallint";
        }
        if (compact.equals("timestamptz") || compact.equals("timestamp with time zone")) {
            return "timestamp with time zone";
        }
        if (compact.startsWith("varchar(")) {
            return "character varying" + compact.substring("varchar".length());
        }
        if (compact.equals("varchar")) {
            return "character varying";
        }
        if (compact.startsWith("char(")) {
            return "character" + compact.substring("char".length());
        }
        return compact;
    }

    public static String normalizeDefault(String rawDefault) {
        if (rawDefault == null || rawDefault.isBlank()) {
            return null;
        }
        String norm = rawDefault.trim().toLowerCase(Locale.ROOT)
                .replaceAll("\\s+", " ")
                .replaceAll("::[a-z0-9_ ]+$", "")
                .trim();
        return unwrapOuterParens(norm);
    }

    public static String normalizeExpression(String rawExpr) {
        if (rawExpr == null || rawExpr.isBlank()) {
            return null;
        }
        String s = rawExpr.trim();
        // Strip PostgreSQL catalog type casts like ::text, ::character varying, ::bigint
        s = s.replaceAll("::(?:character varying|text|bigint|integer|smallint|varchar)", "");
        // Normalize PostgreSQL catalog = ANY ((ARRAY['A', 'B'])::text[]) into IN ('A', 'B')
        Pattern anyArray = Pattern.compile(
                "\\(?([a-zA-Z0-9_]+)\\)?\\s*=\\s*ANY\\s*\\(\\(?ARRAY\\[([^\\]]+)\\]\\)?(?:\\[\\])?\\)",
                Pattern.CASE_INSENSITIVE
        );
        Matcher m = anyArray.matcher(s);
        StringBuffer sb = new StringBuffer();
        while (m.find()) {
            String col = m.group(1).toLowerCase(Locale.ROOT);
            String items = m.group(2).replaceAll("\\s*,\\s*", ", ");
            m.appendReplacement(sb, Matcher.quoteReplacement(col + " in (" + items + ")"));
        }
        m.appendTail(sb);
        s = sb.toString();

        // Lowercase identifiers/keywords outside single-quoted string literals
        StringBuilder out = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
                out.append(c);
            } else if (inQuotes) {
                out.append(c);
            } else {
                out.append(Character.toLowerCase(c));
            }
        }
        String normalized = out.toString()
                .replaceAll("\\s+", " ")
                .replaceAll("\\(\\s+", "(")
                .replaceAll("\\s+\\)", ")")
                .replaceAll("\\s*,\\s*", ", ")
                .trim();
        // Remove redundant outer parens repeatedly
        normalized = unwrapOuterParens(normalized);
        // Normalize single-identifier parens like (status) = 'ACTIVE' -> status = 'ACTIVE'
        normalized = normalized.replaceAll("\\(([a-z_][a-z0-9_]*)\\)", "$1");
        // Normalize redundant parens around simple comparisons: (a > 0) -> a > 0
        normalized = normalized.replaceAll("\\(([a-z_][a-z0-9_]*\\s*(?:>=|<=|<>|!=|=|>|<)\\s*[^()]+)\\)", "$1");
        normalized = normalized.replaceAll("\\(([a-z_][a-z0-9_]*\\s+is\\s+(?:not\\s+)?null)\\)", "$1");
        return unwrapOuterParens(normalized.replaceAll("\\s+", " ").trim());
    }

    private static boolean isColumnConstraintKeyword(List<String> tokens, int idx) {
        String u = tokens.get(idx).toUpperCase(Locale.ROOT);
        if (u.equals("PRIMARY") || u.equals("NOT") || u.equals("NULL") || u.equals("DEFAULT")
                || u.equals("CHECK") || u.equals("REFERENCES") || u.equals("UNIQUE") || u.equals("CONSTRAINT")) {
            return true;
        }
        return false;
    }

    private static String parseReferentialAction(List<String> tokens, int idx) {
        String first = tokens.get(idx).toUpperCase(Locale.ROOT);
        if (("NO".equals(first) || "SET".equals(first)) && idx + 1 < tokens.size()) {
            return first + " " + tokens.get(idx + 1).toUpperCase(Locale.ROOT);
        }
        return first;
    }

    private static String stripConstraintPrefix(String s) {
        String rest = s.substring("CONSTRAINT".length()).trim();
        int space = rest.indexOf(' ');
        if (space < 0) {
            return rest;
        }
        return rest.substring(space + 1).trim();
    }

    private static List<String> parseParenthesizedColumnList(String s) {
        return parseCommaColumnNames(extractFirstParenthesizedGroup(s));
    }

    private static List<String> parseCommaColumnNames(String csv) {
        List<String> result = new ArrayList<>();
        for (String part : csv.split(",")) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                // Drop ASC/DESC if present
                String[] words = trimmed.split("\\s+");
                result.add(normalizeIdentifier(words[0]));
            }
        }
        return result;
    }

    private static String extractFirstParenthesizedGroup(String s) {
        int open = s.indexOf('(');
        if (open < 0) {
            return s.trim();
        }
        int depth = 0;
        boolean inQuotes = false;
        for (int i = open; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                    if (depth == 0) {
                        return s.substring(open + 1, i).trim();
                    }
                }
            }
        }
        return s.substring(open + 1).trim();
    }

    private static String unwrapOuterParens(String s) {
        String current = s.trim();
        while (current.startsWith("(") && current.endsWith(")")) {
            int depth = 0;
            boolean inQuotes = false;
            boolean wrapsEntire = true;
            for (int i = 0; i < current.length(); i++) {
                char c = current.charAt(i);
                if (c == '\'') {
                    inQuotes = !inQuotes;
                } else if (!inQuotes) {
                    if (c == '(') {
                        depth++;
                    } else if (c == ')') {
                        depth--;
                        if (depth == 0 && i < current.length() - 1) {
                            wrapsEntire = false;
                            break;
                        }
                    }
                }
            }
            if (!wrapsEntire) {
                break;
            }
            current = current.substring(1, current.length() - 1).trim();
        }
        return current;
    }

    private static String normalizeIdentifier(String raw) {
        String id = raw.trim().replace("\"", "");
        int dot = id.lastIndexOf('.');
        if (dot >= 0) {
            id = id.substring(dot + 1);
        }
        return id.toLowerCase(Locale.ROOT);
    }

    private static String stripCommentsAndDollarBlocks(String sql) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        int n = sql.length();
        boolean inSingleQuote = false;
        while (i < n) {
            char c = sql.charAt(i);
            if (!inSingleQuote && c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            if (!inSingleQuote && c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                i += 2;
                while (i + 1 < n && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
                    i++;
                }
                i += 2;
                continue;
            }
            if (!inSingleQuote && c == '$' && i + 1 < n && sql.charAt(i + 1) == '$') {
                // Skip PL/pgSQL dollar-quoted block $$ ... $$
                i += 2;
                while (i + 1 < n && !(sql.charAt(i) == '$' && sql.charAt(i + 1) == '$')) {
                    i++;
                }
                i += 2;
                continue;
            }
            if (c == '\'') {
                inSingleQuote = !inSingleQuote;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    private static List<String> splitTopLevelStatements(String sql) {
        List<String> result = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        int depth = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth = Math.max(0, depth - 1);
                } else if (c == ';' && depth == 0) {
                    result.add(current.toString());
                    current.setLength(0);
                    continue;
                }
            }
            current.append(c);
        }
        if (!current.toString().isBlank()) {
            result.add(current.toString());
        }
        return result;
    }

    private static List<String> splitTopLevelCommaItems(String body) {
        List<String> items = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        int depth = 0;
        boolean inQuotes = false;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (c == ',' && depth == 0) {
                    items.add(current.toString());
                    current.setLength(0);
                    continue;
                }
            }
            current.append(c);
        }
        if (!current.toString().isBlank()) {
            items.add(current.toString());
        }
        return items;
    }

    private static List<String> tokenizePreservingParensAndQuotes(String input) {
        List<String> tokens = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        int depth = 0;
        boolean inQuotes = false;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
                cur.append(c);
            } else if (!inQuotes && c == '(') {
                if (depth == 0 && !cur.isEmpty()) {
                    // Attach parens to function/type token like VARCHAR(16), NOW(), context_index_generations(generation_id)
                    cur.append(c);
                } else {
                    cur.append(c);
                }
                depth++;
            } else if (!inQuotes && c == ')') {
                depth--;
                cur.append(c);
                if (depth == 0) {
                    tokens.add(cur.toString());
                    cur.setLength(0);
                }
            } else if (!inQuotes && depth == 0 && Character.isWhitespace(c)) {
                if (!cur.isEmpty()) {
                    tokens.add(cur.toString());
                    cur.setLength(0);
                }
            } else {
                cur.append(c);
            }
        }
        if (!cur.isEmpty()) {
            tokens.add(cur.toString());
        }
        return tokens;
    }
}

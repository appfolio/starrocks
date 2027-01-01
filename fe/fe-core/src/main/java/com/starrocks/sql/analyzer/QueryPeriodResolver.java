// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.sql.analyzer;

import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.iceberg.IcebergMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.transformer.ExpressionMapping;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.type.VarcharType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class QueryPeriodResolver {
    private static final Logger LOG = LogManager.getLogger(QueryPeriodResolver.class);

    /**
     * {@code FOR VERSION FROM iceberg_table_property('catalog.db.table', 'key')} takes the version from a property
     * of another Iceberg table instead of a literal. A job that folds this table's appends into that table can
     * record, after each commit, the last snapshot it folded in. A view that reads that table plus this one
     * {@code FOR VERSION FROM} the property then reads the rest of the appends, and the property comes from the
     * same load of that table as the view's own read of it: within a query each table is loaded once (see
     * IcebergMetadata#getTable), and a cache refresh swaps in a new table rather than changing a loaded one.
     */
    public static final String TABLE_PROPERTY_VERSION_FUNCTION = "iceberg_table_property";

    private QueryPeriodResolver() {
    }

    public static Optional<ConnectorTableVersion> resolve(Optional<Expr> version,
                                                          QueryPeriod.PeriodType type,
                                                          ConnectContext session) {
        if (version.isEmpty()) {
            return Optional.empty();
        }
        if (isTablePropertyVersion(version.get())) {
            if (type != QueryPeriod.PeriodType.VERSION) {
                throw new SemanticException("%s() is supported only in FOR VERSION clauses",
                        TABLE_PROPERTY_VERSION_FUNCTION);
            }
            return Optional.of(resolveTablePropertyVersion((FunctionCallExpr) version.get(), session));
        }
        ScalarOperator result;
        try {
            Scope scope = new Scope(RelationId.anonymous(), new RelationFields());
            ExpressionAnalyzer.analyzeExpression(version.get(), new AnalyzeState(), scope, session);
            ExpressionMapping expressionMapping = new ExpressionMapping(scope);
            result = SqlToScalarOperatorTranslator.translate(version.get(), expressionMapping, new ColumnRefFactory());
        } catch (Exception e) {
            throw new SemanticException("Failed to resolve query period [type: %s, value: %s]. msg: %s",
                    type.toString(), version.get().toString(), e.getMessage());
        }

        if (!(result instanceof ConstantOperator)) {
            if (version.get() instanceof FunctionCallExpr) {
                throw new SemanticException("Invalid datetime function: [type: %s, value: %s]. " +
                        "The function requirement must be inferred in frontend.", type.toString(),
                        version.get().toString());
            } else {
                throw new SemanticException("Invalid version value. [type: %s, value: %s]",
                        type.toString(), version.get().toString());
            }
        }
        PointerType pointerType = type == QueryPeriod.PeriodType.TIMESTAMP ? PointerType.TEMPORAL : PointerType.VERSION;
        return Optional.of(new ConnectorTableVersion(pointerType, (ConstantOperator) result));
    }

    public static boolean isTablePropertyVersion(Expr expr) {
        return expr instanceof FunctionCallExpr call && call.getDbName() == null
                && TABLE_PROPERTY_VERSION_FUNCTION.equals(call.getFunctionName());
    }

    /**
     * Names the query's own FROM clause would use: a loaded table is reused within the query only under the same
     * catalog, database and table name. Null unless the name has exactly three non-empty parts.
     */
    private static String[] tableNameParts(String tableName) {
        String[] parts = tableName.split("\\.", -1);
        if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
            return null;
        }
        return parts;
    }

    /**
     * The tables whose properties a query period's {@code iceberg_table_property()} bounds read. The privilege
     * check treats each as read by the relation that carries the period: SELECT on it is required wherever the
     * relation's own table is checked, and, as for that table, not for a relation inside a view that does not
     * check its underlying tables. Malformed arguments name nothing; resolving them fails the query anyway.
     */
    public static List<TableName> tablePropertyVersionTables(QueryPeriod period) {
        if (period == null) {
            return List.of();
        }
        List<TableName> tables = new ArrayList<>();
        for (Optional<Expr> bound : List.of(period.getStart(), period.getEnd())) {
            if (bound.isEmpty() || !isTablePropertyVersion(bound.get())) {
                continue;
            }
            List<Expr> args = bound.get().getChildren();
            if (args.size() != 2 || !(args.get(0) instanceof StringLiteral literal)) {
                continue;
            }
            String[] parts = tableNameParts(literal.getStringValue());
            if (parts != null) {
                tables.add(new TableName(parts[0], parts[1], parts[2]));
            }
        }
        return tables;
    }

    private static ConnectorTableVersion resolveTablePropertyVersion(FunctionCallExpr call, ConnectContext session) {
        List<Expr> args = call.getChildren();
        if (args.size() != 2 || !(args.get(0) instanceof StringLiteral) || !(args.get(1) instanceof StringLiteral)) {
            throw new SemanticException("%s() takes two string literals: a table name 'catalog.db.table' and a " +
                    "property key", TABLE_PROPERTY_VERSION_FUNCTION);
        }
        String tableName = ((StringLiteral) args.get(0)).getStringValue();
        String key = ((StringLiteral) args.get(1)).getStringValue();
        String[] parts = tableNameParts(tableName);
        if (parts == null) {
            throw new SemanticException("%s() needs a table name of the form 'catalog.db.table', got '%s'",
                    TABLE_PROPERTY_VERSION_FUNCTION, tableName);
        }
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr().getTable(session, parts[0], parts[1], parts[2]);
        if (table == null) {
            throw new SemanticException("%s(): table %s does not exist", TABLE_PROPERTY_VERSION_FUNCTION, tableName);
        }
        if (!(table instanceof IcebergTable icebergTable)) {
            throw new SemanticException("%s(): table %s is not an Iceberg table", TABLE_PROPERTY_VERSION_FUNCTION,
                    tableName);
        }
        String value = icebergTable.getNativeTable().properties().get(key);
        if (value == null) {
            throw new SemanticException("%s(): Iceberg table %s has no property '%s'", TABLE_PROPERTY_VERSION_FUNCTION,
                    tableName, key);
        }
        long snapshotId;
        try {
            snapshotId = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            // The value is left out: whoever reads it is checked for SELECT on the table only when they name it
            // outside a view (tablePropertyVersionTables), and analysis reaches this before that check runs.
            throw new SemanticException("%s(): property '%s' of Iceberg table %s is not a snapshot id",
                    TABLE_PROPERTY_VERSION_FUNCTION, key, tableName);
        }
        return new ConnectorTableVersion(PointerType.VERSION, ConstantOperator.createBigint(snapshotId));
    }

    /**
     * Relation-level entry for the analyzer: resolve the relation's query period to a version range
     * once, pin it on the relation (so RelationTransformer reuses it), and rebind the table to the
     * targeted snapshot's read metadata, so column resolution and the BE descriptor honor that snapshot.
     * Returns the (possibly rebound) table; the caller owns writing it back to the relation. No-op when
     * the relation has no query period or its version range is already pinned (e.g. pre-resolved in the
     * unlocked phase).
     */
    public static Table resolveAndBindTable(TableRelation tableRelation, Table table,
                                            ConnectContext session, MetadataMgr metadataMgr) {
        if (tableRelation.getQueryPeriod() == null || tableRelation.getTvrVersionRange() != null) {
            return table;
        }
        // Only Iceberg resolves its version range and binds a per-query read view during analysis today;
        // other temporal tables (Paimon, MySQL) keep resolving at transform time, so gate here to avoid
        // adding any analysis-time overhead for them.
        if (!(table instanceof IcebergTable)) {
            return table;
        }

        QueryPeriod queryPeriod = tableRelation.getQueryPeriod();
        QueryPeriod.PeriodType periodType = queryPeriod.getPeriodType();
        TvrVersionRange versionRange;
        Optional<ConnectorTableVersion> endVersion;
        try {
            Optional<ConnectorTableVersion> startVersion = resolve(queryPeriod.getStart(), periodType, session);
            endVersion = resolve(queryPeriod.getEnd(), periodType, session);
            versionRange = metadataMgr.getTableVersionRange(
                    tableRelation.getName().getDb(), table, startVersion, endVersion);
        } catch (Exception e) {
            // Best-effort version resolution: on failure keep the current table and leave the range unpinned.
            // Time-travel-prohibited DDL (CREATE VIEW/MV, ALTER VIEW) then rejects the clause right after
            // analysis; a genuine query re-resolves at transform time and surfaces the real error there.
            // Binding stays outside this catch so its own failures are not swallowed.
            LOG.debug("Deferring Iceberg time-travel version resolution for table {}: {}",
                    tableRelation.getName(), e.getMessage());
            return table;
        }
        // Pin only after a successful bind, so a failed (or retried) bind never leaves the relation
        // pinned-but-unbound, which the guard above would later mistake for "already resolved".
        Table boundTable = bindIcebergSnapshotReadView((IcebergTable) table, versionRange,
                isBranchRef(((IcebergTable) table).getNativeTable(), endVersion));
        tableRelation.setTvrVersionRange(versionRange);
        return boundTable;
    }

    // A branch is read and written with the table's current schema and partition spec (Iceberg
    // SnapshotUtil.schemaFor); only a tag, a snapshot id or a timestamp reads with the metadata of its snapshot.
    private static boolean isBranchRef(org.apache.iceberg.Table nativeTable, Optional<ConnectorTableVersion> version) {
        if (version.isEmpty() || version.get().getPointerType() != PointerType.VERSION) {
            return false;
        }
        ConstantOperator value = version.get().getConstantOperator();
        if (value.getType() != VarcharType.VARCHAR) {
            return false;
        }
        SnapshotRef ref = nativeTable.refs().get(value.getVarchar());
        return ref != null && ref.isBranch();
    }

    // Rebind the Iceberg table to the resolved snapshot's read metadata (schema + partition specs),
    // returning an immutable per-query copy.
    private static Table bindIcebergSnapshotReadView(IcebergTable icebergTable, TvrVersionRange versionRange,
                                                     boolean branch) {
        Optional<Long> snapshotId = versionRange.end();
        if (snapshotId.isEmpty()) {
            return icebergTable;
        }
        org.apache.iceberg.Table nativeTable = icebergTable.getNativeTable();
        if (branch) {
            // No snapshot specs: the read spec stays the current one, so DML on the branch scans and writes
            // with the same table descriptor, as on main after partition evolution.
            return icebergTable.withReadMetadata(nativeTable.schema(), null);
        }
        Schema snapshotSchema = IcebergMetadata.getSnapshotSchema(nativeTable, snapshotId.get());
        if (snapshotSchema == null) {
            // Legacy metadata without a per-snapshot schema id: keep the current table state.
            return icebergTable;
        }
        // Pin the snapshot's read metadata (schema + partition specs). Bind it whenever time travel
        // resolves a snapshot, not only when the schema id differs: partition evolution can change the
        // spec while leaving the schema id unchanged, and the descriptor/partition metadata must then
        // still reflect the snapshot rather than the current spec.
        Map<Integer, PartitionSpec> snapshotSpecs = IcebergMetadata.getSnapshotSpecs(icebergTable, snapshotId.get());
        return icebergTable.withReadMetadata(snapshotSchema, snapshotSpecs);
    }
}

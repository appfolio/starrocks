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

package com.starrocks.authorization;

import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.TableName;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * A FOR VERSION bound taken from {@code iceberg_table_property()} reads the named table's properties, so the
 * privilege check requires SELECT on that table wherever it checks the table the bound applies to -- and, like
 * that table, not inside a view that does not check its underlying tables.
 */
public class TablePropertyVersionPrivilegeTest extends ConnectorPlanTestBase {
    private static final String CATALOG = "iceberg0";
    private static final String KEY = "merge.source-snapshot-id";
    private static final String PROPERTY_TABLE = "iceberg0.partitioned_db.t1";
    private static final String QUERY = "SELECT id FROM iceberg0.unpartitioned_db.t0 FOR VERSION FROM " +
            "iceberg_table_property('" + PROPERTY_TABLE + "', '" + KEY + "')";

    private final List<String> checkedTables = new ArrayList<>();
    private boolean denyPropertyTable;

    private ExternalAccessController controller() {
        return new ExternalAccessController() {
            @Override
            public void checkTableAction(ConnectContext context, TableName tableName, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                checkedTables.add(tableName.getDb() + "." + tableName.getTbl());
                if (denyPropertyTable && "t1".equals(tableName.getTbl())) {
                    throw new AccessDeniedException();
                }
            }

            @Override
            public void checkColumnAction(ConnectContext context, TableName tableName, String column,
                                          PrivilegeType privilegeType) {
            }
        };
    }

    @BeforeEach
    public void installPropertyAndController() {
        IcebergTable scanned = (IcebergTable) GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(connectContext, CATALOG, "unpartitioned_db", "t0");
        IcebergTable property = (IcebergTable) GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(connectContext, CATALOG, "partitioned_db", "t1");
        if (scanned.getNativeTable().currentSnapshot() == null) {
            scanned.getNativeTable().newFastAppend().commit();
        }
        long snapshotId = scanned.getNativeTable().currentSnapshot().snapshotId();
        property.getNativeTable().updateProperties().set(KEY, String.valueOf(snapshotId)).commit();
        Authorizer.getInstance().setAccessControl(CATALOG, controller());
    }

    @AfterEach
    public void removeController() {
        Authorizer.getInstance().removeAccessControl(CATALOG);
        checkedTables.clear();
        denyPropertyTable = false;
    }

    private void plan(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(sql, connectContext);
        StatementPlanner.plan(stmt, connectContext);
    }

    @Test
    public void testDirectQueryChecksThePropertyTable() throws Exception {
        plan(QUERY);
        Assertions.assertTrue(checkedTables.contains("partitioned_db.t1"), checkedTables.toString());

        denyPropertyTable = true;
        Exception e = Assertions.assertThrows(Exception.class, () -> plan(QUERY));
        Assertions.assertTrue(e.getMessage().contains("Access denied"), e.getMessage());
    }

    @Test
    public void testViewDoesNotCheckThePropertyTable() throws Exception {
        connectContext.setCurrentCatalog("default_catalog");
        starRocksAssert.withDatabase("property_version_view_db").useDatabase("property_version_view_db");
        starRocksAssert.withView("CREATE VIEW v_since AS " + QUERY);
        denyPropertyTable = true;
        // A plain view checks only itself: the caller needs no privilege on the tables under it.
        plan("SELECT * FROM default_catalog.property_version_view_db.v_since");
        Assertions.assertFalse(checkedTables.contains("partitioned_db.t1"), checkedTables.toString());
    }
}

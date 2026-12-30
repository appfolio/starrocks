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

package com.starrocks.connector.iceberg;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.ConnectorTableVersion;
import com.starrocks.connector.PointerType;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.QueryPeriodResolver;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Snapshot;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.Executors;

import static com.starrocks.connector.iceberg.IcebergMetadataTest.DEFAULT_CONFIG;
import static com.starrocks.connector.iceberg.IcebergMetadataTest.HDFS_ENVIRONMENT;

public class IcebergTablePropertyVersionTest extends TableTestBase {
    private static final String CATALOG = "iceberg_catalog";
    private static final String KEY = "merge.source-snapshot-id";
    private static ConnectContext connectContext;

    private IcebergTable merged;

    @BeforeAll
    public static void beforeClass() throws Exception {
        connectContext = UtFrameUtils.createDefaultCtx();
    }

    @BeforeEach
    public void mockMergedTable() {
        merged = new IcebergTable(1, "merged", CATALOG, CATALOG, "db", "merged", "", Lists.newArrayList(),
                mockedNativeTableA, Maps.newHashMap());
        new MockUp<MetadataMgr>() {
            @Mock
            public Table getTable(ConnectContext context, String catalogName, String dbName, String tblName) {
                return CATALOG.equals(catalogName) && "db".equals(dbName) && "merged".equals(tblName) ? merged : null;
            }
        };
    }

    private static Optional<ConnectorTableVersion> resolve(String sql, QueryPeriod.PeriodType type) {
        Expr expr = SqlParser.parseSqlToExpr(sql, 0);
        return QueryPeriodResolver.resolve(Optional.of(expr), type, connectContext);
    }

    private static void assertFails(String sql, QueryPeriod.PeriodType type, String message) {
        SemanticException e = Assertions.assertThrows(SemanticException.class, () -> resolve(sql, type));
        Assertions.assertTrue(e.getMessage().contains(message), e.getMessage());
    }

    @Test
    public void testResolvesSnapshotIdFromProperty() {
        mockedNativeTableA.updateProperties().set(KEY, " 4392135601283712525 ").commit();
        Optional<ConnectorTableVersion> version = resolve(
                "iceberg_table_property('iceberg_catalog.db.merged', '" + KEY + "')", QueryPeriod.PeriodType.VERSION);
        Assertions.assertTrue(version.isPresent());
        Assertions.assertEquals(PointerType.VERSION, version.get().getPointerType());
        Assertions.assertEquals(4392135601283712525L, version.get().getConstantOperator().getBigint());
    }

    @Test
    public void testOpenRangeFromProperty() {
        // The merged table records the last snapshot of the source it folded in; the range reads what came after.
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_1).commit();
        Snapshot folded = mockedNativeTableB.currentSnapshot();
        mockedNativeTableB.newFastAppend().appendFile(FILE_B_2).commit();
        mockedNativeTableB.refresh();
        Snapshot current = mockedNativeTableB.currentSnapshot();
        mockedNativeTableA.updateProperties().set(KEY, String.valueOf(folded.snapshotId())).commit();

        IcebergMetadata metadata = new IcebergMetadata(CATALOG, HDFS_ENVIRONMENT,
                new IcebergHiveCatalog(CATALOG, new Configuration(), DEFAULT_CONFIG),
                Executors.newSingleThreadExecutor(), null);
        IcebergTable source = new IcebergTable(2, "source", CATALOG, CATALOG, "db", "source", "",
                Lists.newArrayList(), mockedNativeTableB, Maps.newHashMap());
        TvrVersionRange range = metadata.getTableVersionRange("db", source,
                resolve("iceberg_table_property('iceberg_catalog.db.merged', '" + KEY + "')",
                        QueryPeriod.PeriodType.VERSION), Optional.empty());
        Assertions.assertInstanceOf(TvrTableDelta.class, range);
        Assertions.assertEquals(Optional.of(folded.snapshotId()), range.start());
        Assertions.assertEquals(Optional.of(current.snapshotId()), range.end());
    }

    @Test
    public void testErrors() {
        String call = "iceberg_table_property('iceberg_catalog.db.merged', '" + KEY + "')";
        assertFails(call, QueryPeriod.PeriodType.VERSION, "has no property '" + KEY + "'");

        mockedNativeTableA.updateProperties().set(KEY, "main").commit();
        assertFails(call, QueryPeriod.PeriodType.VERSION, "is 'main', not a snapshot id");

        assertFails(call, QueryPeriod.PeriodType.TIMESTAMP, "supported only in FOR VERSION clauses");
        assertFails("iceberg_table_property('db.merged', '" + KEY + "')", QueryPeriod.PeriodType.VERSION,
                "of the form 'catalog.db.table'");
        assertFails("iceberg_table_property('iceberg_catalog.db.missing', '" + KEY + "')",
                QueryPeriod.PeriodType.VERSION, "does not exist");
        assertFails("iceberg_table_property('iceberg_catalog.db.merged')", QueryPeriod.PeriodType.VERSION,
                "takes two string literals");
    }
}

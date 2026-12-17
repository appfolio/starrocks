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
import com.google.common.collect.Sets;
import com.starrocks.connector.RemoteFileInfo;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;

public class IcebergRewriteDataTest extends TableTestBase {

    private void append(DataFile... files) {
        AppendFiles append = mockedNativeTableA.newFastAppend();
        for (DataFile file : files) {
            append.appendFile(file);
        }
        append.commit();
    }

    // The source applies the selector, as IcebergConnectorScanRangeSource does.
    private IcebergRewriteData build(boolean skipSingleFilePartitions, IcebergRewriteFileSelector selector) {
        List<FileScanTask> tasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles()).stream()
                .filter(selector::shouldRewrite)
                .collect(Collectors.toList());
        IcebergConnectorScanRangeSource source = Mockito.mock(IcebergConnectorScanRangeSource.class);
        Mockito.when(source.getSourceFileScanOutputs(anyInt(), any(IcebergRewriteFileSelector.class)))
                .thenReturn(tasks)
                .thenReturn(Collections.emptyList());
        IcebergRewriteData rewriteData = new IcebergRewriteData();
        rewriteData.addSource(source);
        rewriteData.setSkipSingleFilePartitions(skipSingleFilePartitions, mockedNativeTableA.spec().specId());
        rewriteData.buildNewScanNodeRange(selector);
        return rewriteData;
    }

    private static List<Set<String>> groups(IcebergRewriteData rewriteData) {
        List<Set<String>> groups = Lists.newArrayList();
        while (rewriteData.hasMoreTaskGroup()) {
            List<RemoteFileInfo> group = rewriteData.nextTaskGroup();
            groups.add(group.stream()
                    .map(info -> ((IcebergRemoteFileInfo) info).getFileScanTask().file().location())
                    .collect(Collectors.toSet()));
        }
        return groups;
    }

    private static Set<String> files(List<Set<String>> groups) {
        return groups.stream().flatMap(Set::stream).collect(Collectors.toSet());
    }

    @Test
    public void testSkipsPartitionWithOneFileAndNoDeletes() {
        // FILE_A and FILE_A_1 share a partition; FILE_A_2 is alone in its own.
        append(FILE_A, FILE_A_1, FILE_A_2);

        List<Set<String>> groups = groups(build(true, IcebergRewriteFileSelector.withDefaults(false, 256)));

        Assertions.assertEquals(Sets.newHashSet(FILE_A.location(), FILE_A_1.location()), files(groups));
        Assertions.assertEquals(1, groups.size());
    }

    @Test
    public void testRewritesEveryCandidateWhenSkipIsOff() {
        append(FILE_A, FILE_A_1, FILE_A_2);

        List<Set<String>> groups = groups(build(false, IcebergRewriteFileSelector.withDefaults(false, 256)));

        Assertions.assertEquals(Sets.newHashSet(FILE_A.location(), FILE_A_1.location(), FILE_A_2.location()),
                files(groups));
        Assertions.assertEquals(2, groups.size());
    }

    @Test
    public void testRewriteAllIgnoresSkip() {
        append(FILE_A, FILE_A_1, FILE_A_2);

        List<Set<String>> groups = groups(build(true, IcebergRewriteFileSelector.withDefaults(true, 256)));

        Assertions.assertEquals(Sets.newHashSet(FILE_A.location(), FILE_A_1.location(), FILE_A_2.location()),
                files(groups));
    }

    @Test
    public void testKeepsSingleFileWithDeletes() {
        append(FILE_A);
        mockedNativeTableA.newRowDelta().addDeletes(FILE_A_DELETES).commit();

        List<Set<String>> groups = groups(build(true, IcebergRewriteFileSelector.withDefaults(false, 256)));

        Assertions.assertEquals(Sets.newHashSet(FILE_A.location()), files(groups));
    }

    @Test
    public void testKeepsSingleFileOfAnOlderSpec() {
        append(FILE_A_2);

        IcebergRewriteFileSelector selector = IcebergRewriteFileSelector.withDefaults(false, 256);
        List<FileScanTask> tasks = Lists.newArrayList(mockedNativeTableA.newScan().planFiles());
        IcebergConnectorScanRangeSource source = Mockito.mock(IcebergConnectorScanRangeSource.class);
        Mockito.when(source.getSourceFileScanOutputs(anyInt(), any(IcebergRewriteFileSelector.class)))
                .thenReturn(tasks)
                .thenReturn(Collections.emptyList());
        IcebergRewriteData rewriteData = new IcebergRewriteData();
        rewriteData.addSource(source);
        // The table's current spec is a newer one than the file was written with.
        rewriteData.setSkipSingleFilePartitions(true, mockedNativeTableA.spec().specId() + 1);
        rewriteData.buildNewScanNodeRange(selector);

        Assertions.assertEquals(Sets.newHashSet(FILE_A_2.location()), files(groups(rewriteData)));
    }
}

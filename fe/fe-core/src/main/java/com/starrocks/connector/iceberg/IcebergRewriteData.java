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

import com.starrocks.connector.RemoteFileInfo;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.util.StructLikeWrapper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.stream.Collectors;


public class IcebergRewriteData {

    // One source per data scan node. A merge-on-read plan has two mutually exclusive data branches
    // (with / without equality deletes), so candidates must be collected from all of them.
    private final List<IcebergConnectorScanRangeSource> sources = new ArrayList<>();
    private Map<StructLikeWrapper, List<TaskGroup>> partitionedTasks;
    private int maxScanRangeLength = 100;
    private long batchSize = 10L * 1024 * 1024 * 1024;
    private boolean skipSingleFilePartitions = false;
    private int currentSpecId = -1;
    private Iterator<List<TaskGroup>> outer;
    private Iterator<TaskGroup> inner = Collections.emptyIterator();

    public void addSource(IcebergConnectorScanRangeSource source) {
        if (source != null) {
            this.sources.add(source);
        }
    }

    public void setBatchSize(long batchSize) {
        this.batchSize = batchSize;
    }

    public void setMaxScanRangeLength(int maxScanRangeLength) {
        this.maxScanRangeLength = maxScanRangeLength;
    }

    // Leave a partition alone when its only candidate is one file with no deletes, as Trino's OPTIMIZE does:
    // rewriting it would only copy the file. Files written under an older spec are never skipped, so a rewrite
    // still moves them to the current spec. Ignored with rewrite_all.
    public void setSkipSingleFilePartitions(boolean skipSingleFilePartitions, int currentSpecId) {
        this.skipSingleFilePartitions = skipSingleFilePartitions;
        this.currentSpecId = currentSpecId;
    }

    public void buildNewScanNodeRange(IcebergRewriteFileSelector selector) {
        // Collect every candidate first: whether a partition is skipped depends on all of its candidates.
        Map<StructLikeWrapper, List<FileScanTask>> candidatesByPartition = new LinkedHashMap<>();
        for (IcebergConnectorScanRangeSource source : sources) {
            List<FileScanTask> tasks;
            do {
                tasks = source.getSourceFileScanOutputs(maxScanRangeLength, selector);
                for (FileScanTask task : tasks) {
                    candidatesByPartition.computeIfAbsent(partitionOf(task), k -> new ArrayList<>()).add(task);
                }
            } while (!tasks.isEmpty());
        }

        partitionedTasks = new HashMap<>();
        for (Map.Entry<StructLikeWrapper, List<FileScanTask>> entry : candidatesByPartition.entrySet()) {
            List<FileScanTask> tasks = entry.getValue();
            if (skipSingleFilePartitions && !selector.rewriteAll() && isSingleFileWithoutDeletes(tasks)) {
                continue;
            }
            List<TaskGroup> taskGroups = new ArrayList<>();
            for (FileScanTask task : tasks) {
                addToGroup(taskGroups, task);
            }
            partitionedTasks.put(entry.getKey(), taskGroups);
        }
        this.outer = partitionedTasks.values().iterator();
    }

    // A large file may be split into several tasks, so count files, not tasks.
    private boolean isSingleFileWithoutDeletes(List<FileScanTask> tasks) {
        Set<String> files = tasks.stream().map(t -> t.file().location()).collect(Collectors.toSet());
        FileScanTask only = tasks.get(0);
        return files.size() == 1 && only.deletes().isEmpty() && only.spec().specId() == currentSpecId;
    }

    private void addToGroup(List<TaskGroup> taskGroups, FileScanTask task) {
        for (TaskGroup tg : taskGroups) {
            if (tg.getTotalSize() + task.file().fileSizeInBytes() <= batchSize) {
                tg.addTask(task);
                return;
            }
        }
        TaskGroup tg = new TaskGroup();
        tg.addTask(task);
        taskGroups.add(tg);
    }

    private static StructLikeWrapper partitionOf(FileScanTask task) {
        PartitionSpec spec = task.spec();
        return StructLikeWrapper.forType(spec.partitionType()).copyFor(task.file().partition());
    }

    public boolean hasMoreTaskGroup() {
        while (!inner.hasNext() && outer.hasNext()) {
            inner = outer.next().iterator();
        }
        return inner.hasNext();
    }

    public List<RemoteFileInfo> nextTaskGroup() {
        if (!hasMoreTaskGroup()) {
            throw new NoSuchElementException();
        }
        TaskGroup tg = inner.next();
        return tg.getTasks().stream().map(IcebergRemoteFileInfo::new).collect(Collectors.toList());
    }

}

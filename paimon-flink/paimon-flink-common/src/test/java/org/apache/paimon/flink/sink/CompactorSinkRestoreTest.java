/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.flink.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Restore coverage for the dedicated compactor's real committer factory. */
class CompactorSinkRestoreTest extends CommitterOperatorTestBase {

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void testRestoreKeepsOriginalFloorAndDeduplicatesPartialPublication(
            boolean bucketUnaware, boolean temporarilyUnbounded) throws Exception {
        FileStoreTable table = createCompactionTable(bucketUnaware);
        writeAndCommit(table, "history", 0, GenericRow.of(0, 0L));
        long originalFloor = table.snapshotManager().latestSnapshotId();
        String commitUser = "original-compactor";

        List<CommitMessage> published;
        List<CommitMessage> pending;
        try (StreamTableWrite write =
                table.newStreamWriteBuilder().withCommitUser(commitUser).newWrite()) {
            write.write(GenericRow.of(1, 10L));
            published = write.prepareCommit(false, 1);
            write.write(GenericRow.of(2, 20L));
            pending = write.prepareCommit(false, 2);
        }

        OperatorSubtaskState state;
        try (OneInputStreamOperatorTestHarness<Committable, Committable> harness =
                createHarness(boundedTable(table, originalFloor), commitUser)) {
            harness.open();
            state = harness.snapshot(0, 0);
            process(harness, 1, published);
            harness.endInput();
        }
        long publishedSnapshot = table.snapshotManager().latestSnapshotId();
        assertThat(table.snapshotManager().latestSnapshot().commitUser()).isEqualTo(commitUser);

        writeAndCommit(table, "other-writer", 0, GenericRow.of(9, 90L));
        long newDagFloor = table.snapshotManager().latestSnapshotId();
        assertThat(newDagFloor).isGreaterThan(publishedSnapshot);

        if (temporarilyUnbounded) {
            try (OneInputStreamOperatorTestHarness<Committable, Committable> unbounded =
                    createHarness(table, "temporary-unbounded-user")) {
                unbounded.initializeState(state);
                unbounded.open();
                state = unbounded.snapshot(1, 1);
            }
        }

        try (OneInputStreamOperatorTestHarness<Committable, Committable> restored =
                createHarness(boundedTable(table, newDagFloor), "new-dag-user")) {
            restored.initializeState(state);
            restored.open();
            assertThat(((CommitterOperator<?, ?>) restored.getOneInputOperator()).getCommitUser())
                    .isEqualTo(commitUser);
            // The old state did not acknowledge I1. Upstream replays I1 and still-pending I2.
            process(restored, 1, published);
            process(restored, 2, pending);
            restored.endInput();
        }

        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(newDagFloor + 1);
        assertThat(table.snapshotManager().latestSnapshot().commitUser()).isEqualTo(commitUser);
        assertThat(table.snapshotManager().latestSnapshot().commitIdentifier()).isEqualTo(2);
        assertResults(table, "0, 0", "1, 10", "2, 20", "9, 90");
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void testBoundedRestoreWithoutOriginalFloorFails(boolean bucketUnaware, boolean legacy)
            throws Exception {
        FileStoreTable table = createCompactionTable(bucketUnaware);
        writeAndCommit(table, "history", 0, GenericRow.of(0, 0L));
        long floor = table.snapshotManager().latestSnapshotId();
        OperatorSubtaskState state;
        try (OneInputStreamOperatorTestHarness<Committable, Committable> original =
                legacy
                        ? createLegacyHarness(table, "original")
                        : createHarness(table, "original")) {
            original.open();
            state = original.snapshot(0, 0);
        }

        try (OneInputStreamOperatorTestHarness<Committable, Committable> restored =
                createHarness(boundedTable(table, floor), "new-dag-user")) {
            assertThatThrownBy(() -> restored.initializeState(state))
                    .hasRootCauseMessage(
                            "Cannot restore bounded compaction without its original snapshot boundary.");
        }
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(floor);
        assertResults(table, "0, 0");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLegacyUnboundedRestoreStillCommits(boolean bucketUnaware) throws Exception {
        FileStoreTable table = createCompactionTable(bucketUnaware);
        writeAndCommit(table, "history", 0, GenericRow.of(0, 0L));
        long floor = table.snapshotManager().latestSnapshotId();
        OperatorSubtaskState state;
        try (OneInputStreamOperatorTestHarness<Committable, Committable> original =
                createLegacyHarness(table, "original")) {
            original.open();
            state = original.snapshot(0, 0);
        }

        try (StreamTableWrite write =
                        table.newStreamWriteBuilder().withCommitUser("original").newWrite();
                OneInputStreamOperatorTestHarness<Committable, Committable> restored =
                        createHarness(table, "new-dag-user")) {
            write.write(GenericRow.of(1, 10L));
            List<CommitMessage> pending = write.prepareCommit(false, 1);
            restored.initializeState(state);
            restored.open();
            assertThat(((CommitterOperator<?, ?>) restored.getOneInputOperator()).getCommitUser())
                    .isEqualTo("original");
            process(restored, 1, pending);
            restored.endInput();
        }
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(floor + 1);
        assertResults(table, "0, 0", "1, 10");
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void testRestoredUnionFloorMustBeConsistent(boolean bucketUnaware, boolean conflicting)
            throws Exception {
        FileStoreTable table = createCompactionTable(bucketUnaware);
        writeAndCommit(table, "history", 0, GenericRow.of(0, 0L));
        long originalFloor = table.snapshotManager().latestSnapshotId();
        OperatorSubtaskState first;
        try (OneInputStreamOperatorTestHarness<Committable, Committable> original =
                createHarness(boundedTable(table, originalFloor), "original")) {
            original.open();
            first = original.snapshot(0, 0);
        }
        writeAndCommit(table, "other-writer", 0, GenericRow.of(9, 90L));
        long currentFloor = table.snapshotManager().latestSnapshotId();
        OperatorSubtaskState second;
        try (OneInputStreamOperatorTestHarness<Committable, Committable> duplicate =
                createHarness(
                        boundedTable(table, conflicting ? currentFloor : originalFloor),
                        "original")) {
            duplicate.open();
            second = duplicate.snapshot(0, 0);
        }
        OperatorSubtaskState combined =
                AbstractStreamOperatorTestHarness.repackageState(first, second);

        try (OneInputStreamOperatorTestHarness<Committable, Committable> restored =
                createHarness(boundedTable(table, currentFloor), "new-dag-user")) {
            if (conflicting) {
                assertThatThrownBy(() -> restored.initializeState(combined))
                        .hasRootCauseMessage(
                                "Compactor snapshot boundaries in restored state are not the same.");
            } else {
                restored.initializeState(combined);
                restored.open();
                try (StreamTableWrite write =
                        table.newStreamWriteBuilder().withCommitUser("original").newWrite()) {
                    write.write(GenericRow.of(1, 10L));
                    process(restored, 1, write.prepareCommit(false, 1));
                    restored.endInput();
                }
            }
        }
        assertThat(table.snapshotManager().latestSnapshotId())
                .isEqualTo(currentFloor + (conflicting ? 0 : 1));
        if (conflicting) {
            assertResults(table, "0, 0", "9, 90");
        } else {
            assertResults(table, "0, 0", "1, 10", "9, 90");
        }
    }

    private FileStoreTable createCompactionTable(boolean bucketUnaware) throws Exception {
        Options options = new Options();
        options.set(CoreOptions.PATH, tablePath.toString());
        options.set(CoreOptions.BUCKET, bucketUnaware ? -1 : 1);
        options.set(CoreOptions.WRITE_ONLY, true);
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.BIGINT()},
                        new String[] {"a", "b"});
        new SchemaManager(LocalFileIO.create(), tablePath)
                .createTable(
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                bucketUnaware
                                        ? Collections.emptyList()
                                        : Collections.singletonList("a"),
                                options.toMap(),
                                ""));
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), options);
        assertThat(table.bucketMode())
                .isEqualTo(bucketUnaware ? BucketMode.BUCKET_UNAWARE : BucketMode.HASH_FIXED);
        return table;
    }

    private FileStoreTable boundedTable(FileStoreTable table, long floor) {
        Map<String, String> options = new HashMap<>();
        options.put("commit.last-safe-snapshot", Long.toString(floor));
        options.put("commit.strict-mode.enabled", "false");
        return table.copy(options);
    }

    private void writeAndCommit(FileStoreTable table, String user, long identifier, GenericRow row)
            throws Exception {
        try (StreamTableWrite write =
                        table.newStreamWriteBuilder().withCommitUser(user).newWrite();
                StreamTableCommit commit =
                        table.newStreamWriteBuilder().withCommitUser(user).newCommit()) {
            write.write(row);
            commit.commit(identifier, write.prepareCommit(false, identifier));
        }
    }

    private void process(
            OneInputStreamOperatorTestHarness<Committable, Committable> harness,
            long identifier,
            List<CommitMessage> messages)
            throws Exception {
        for (CommitMessage message : messages) {
            harness.processElement(
                    new Committable(identifier, Committable.Kind.FILE, message), identifier);
        }
    }

    private OneInputStreamOperatorTestHarness<Committable, Committable> createHarness(
            FileStoreTable table, String initialUser) throws Exception {
        FlinkSink<?> sink =
                table.bucketMode() == BucketMode.BUCKET_UNAWARE
                        ? new AppendTableCompactSink(table, false)
                        : new CompactorSink(table, true);
        return createHarness(initialUser, sink.createCommitterFactory());
    }

    private OneInputStreamOperatorTestHarness<Committable, Committable> createLegacyHarness(
            FileStoreTable table, String initialUser) throws Exception {
        return createHarness(
                initialUser,
                context ->
                        new StoreCommitter(table, table.newCommit(context.commitUser()), context));
    }

    private OneInputStreamOperatorTestHarness<Committable, Committable> createHarness(
            String initialUser,
            Committer.Factory<Committable, ManifestCommittable> committerFactory)
            throws Exception {
        CommitterOperatorFactory<Committable, ?> factory =
                new CommitterOperatorFactory<>(
                        false,
                        true,
                        initialUser,
                        committerFactory,
                        new NoopCommittableStateManager());
        TypeSerializer<Committable> serializer =
                new CommittableTypeInfo().createSerializer(new ExecutionConfig());
        OneInputStreamOperatorTestHarness<Committable, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(factory, 1, 1, 0, new OperatorID());
        harness.getStreamConfig().setupNetworkInputs(serializer);
        harness.getStreamConfig().serializeAllConfigs();
        harness.setup(serializer);
        return harness;
    }
}

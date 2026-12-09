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

package org.apache.paimon.table.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.operation.FileStoreCommit;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Publication and recovery with an independent commit-history bound. */
public class CommitHistoryBoundTest {
    @TempDir java.nio.file.Path tempDir;
    private static final Map<String, Snapshot.CommitKind> LOST_ACKS = new ConcurrentHashMap<>();

    @ParameterizedTest
    @CsvSource({
        "legacy,OVERWRITE",
        "legacy,COMPACT",
        "legacy-relaxed,OVERWRITE",
        "legacy-relaxed,COMPACT",
        "independent,OVERWRITE",
        "independent,COMPACT",
        "unbounded,OVERWRITE",
        "unbounded,COMPACT"
    })
    void testPreparedCompactionAfterDisjointForeignCommit(String mode, String kind)
            throws Exception {
        FileStoreTable source = newTable(LocalFileIO.create());
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target = withHistoryBound(source, boundary, mode);
        String user = UUID.randomUUID().toString();
        List<CommitMessage> pending = compact(target, user, 0, 10);
        Set<String> targetInputs = compactFiles(pending, true);
        // These active inputs precede B; bounding retry history must not hide them from compaction.
        assertThat(targetInputs).hasSize(2).isEqualTo(activeFiles(source, 0));
        Set<String> foreignInputs = activeFiles(source, 1);
        assertThat(foreignInputs).doesNotContainAnyElementsOf(targetInputs);
        String otherUser = UUID.randomUUID().toString();
        if (kind.equals("OVERWRITE")) {
            overwrite(source, otherUser, 1);
        } else {
            FileStoreTable other = source.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
            List<CommitMessage> otherMessages = compact(other, otherUser, 1, 1);
            assertThat(compactFiles(otherMessages, true)).isEqualTo(foreignInputs);
            try (TableCommitImpl commit = other.newCommit(otherUser)) {
                commit.commit(1, otherMessages);
            }
        }
        Snapshot foreign = source.latestSnapshot().get();
        assertThat(foreign.id()).isGreaterThan(boundary);
        assertThat(foreign.commitUser()).isEqualTo(otherUser).isNotEqualTo(user);
        assertThat(foreign.commitKind()).isEqualTo(Snapshot.CommitKind.valueOf(kind));
        assertThat(activeFiles(source, 0)).isEqualTo(targetInputs);
        assertThat(activeFiles(source, 1)).doesNotContainAnyElementsOf(foreignInputs);
        List<String> expected = rows(source);
        try (TableCommitImpl commit = target.newCommit(user)) {
            if (mode.equals("legacy")) {
                assertThatThrownBy(() -> commit.commit(10, pending))
                        .hasMessageContaining("commit.strict-mode.last-safe-snapshot is set");
                assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(foreign.id());
                assertThat(activeFiles(source, 0)).isEqualTo(targetInputs);
            } else {
                commit.commit(10, pending);
                assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(foreign.id() + 1);
                assertThat(source.latestSnapshot().get().commitKind())
                        .isEqualTo(Snapshot.CommitKind.COMPACT);
                assertThat(activeFiles(source, 0)).isEqualTo(compactFiles(pending, false));
                assertThat(activeFiles(source, 0)).doesNotContainAnyElementsOf(targetInputs);
            }
        }
        assertThat(rows(source)).isEqualTo(expected);
        assertThat(rows(source))
                .containsExactlyElementsOf(
                        kind.equals("OVERWRITE")
                                ? Arrays.asList("0:1:1", "0:2:2", "1:99:99")
                                : Arrays.asList("0:1:1", "0:2:2", "1:1:1", "1:2:2"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"independent", "unbounded"})
    void testStalePreparedCompactionStillRejectsDeletedInputs(String mode) throws Exception {
        FileStoreTable source = newTable(LocalFileIO.create());
        seedPartitions(source);
        FileStoreTable target =
                withHistoryBound(source, source.snapshotManager().latestSnapshotId(), mode);
        String user = UUID.randomUUID().toString();
        List<CommitMessage> stale = compact(target, user, 0, 10);
        Set<String> oldFiles = compactFiles(stale, true);
        assertThat(oldFiles).hasSize(2);
        overwrite(source, UUID.randomUUID().toString(), 0);
        long overwritten = source.snapshotManager().latestSnapshotId();
        Set<String> replacementFiles = activeFiles(source, 0);
        assertThat(replacementFiles).doesNotContainAnyElementsOf(oldFiles);
        try (TableCommitImpl commit = target.newCommit(user)) {
            assertThatThrownBy(() -> commit.commit(10, stale))
                    .hasMessageContaining("Give up committing");
        }
        assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(overwritten);
        assertThat(activeFiles(source, 0)).isEqualTo(replacementFiles);
        assertThat(activeFiles(source, 0)).doesNotContainAnyElementsOf(compactFiles(stale, false));
        assertThat(rows(source)).containsExactly("0:99:99", "1:1:1", "1:2:2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"independent", "unbounded"})
    void testConcurrentAppendUpdatesAndDeletesPreserveDataAndInputChangelog(String mode)
            throws Exception {
        FileStoreTable source =
                newTable(LocalFileIO.create())
                        .copy(singletonMap(CoreOptions.CHANGELOG_PRODUCER.key(), "input"));
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target = withHistoryBound(source, boundary, mode);
        String user = UUID.randomUUID().toString();
        List<CommitMessage> pending = compact(target, user, 0, 10);
        Set<String> originalFiles = compactFiles(pending, true);
        assertThat(originalFiles).hasSize(2).isEqualTo(activeFiles(source, 0));

        String otherUser = UUID.randomUUID().toString();
        List<CommitMessage> changes =
                prepareRows(
                        source,
                        otherUser,
                        11,
                        GenericRow.ofKind(RowKind.UPDATE_BEFORE, 0, 1, 1L),
                        GenericRow.ofKind(RowKind.UPDATE_AFTER, 0, 1, 101L),
                        GenericRow.ofKind(RowKind.DELETE, 0, 2, 2L),
                        GenericRow.of(1, 3, 303L));
        Set<String> foreignFiles =
                changes.stream()
                        .map(message -> (CommitMessageImpl) message)
                        .filter(message -> message.partition().getInt(0) == 0)
                        .flatMap(message -> message.newFilesIncrement().newFiles().stream())
                        .map(DataFileMeta::fileName)
                        .collect(Collectors.toSet());
        Set<String> foreignOtherPartitionFiles =
                changes.stream()
                        .map(message -> (CommitMessageImpl) message)
                        .filter(message -> message.partition().getInt(0) == 1)
                        .flatMap(message -> message.newFilesIncrement().newFiles().stream())
                        .map(DataFileMeta::fileName)
                        .collect(Collectors.toSet());
        assertThat(foreignFiles).hasSize(1).doesNotContainAnyElementsOf(originalFiles);
        assertThat(foreignOtherPartitionFiles).hasSize(1);
        try (TableCommitImpl commit = source.newCommit(otherUser)) {
            commit.commit(11, changes);
        }
        Snapshot appended = source.latestSnapshot().get();
        assertThat(appended.id()).isEqualTo(boundary + 1);
        assertThat(appended.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(appended.commitUser()).isEqualTo(otherUser).isNotEqualTo(user);
        assertThat(activeFiles(source, 0)).containsAll(originalFiles).containsAll(foreignFiles);
        assertThat(
                        changelog(source, appended.id()).stream()
                                .filter(event -> !event.startsWith("INSERT:1:")))
                .containsExactly("UPDATE_BEFORE:0:1:1", "UPDATE_AFTER:0:1:101", "DELETE:0:2:2");
        assertThat(changelog(source, appended.id()))
                .containsExactlyInAnyOrder(
                        "UPDATE_BEFORE:0:1:1",
                        "UPDATE_AFTER:0:1:101",
                        "DELETE:0:2:2",
                        "INSERT:1:3:303");
        assertThat(rows(source)).containsExactly("0:1:101", "1:1:1", "1:2:2", "1:3:303");

        try (TableCommitImpl commit = target.newCommit(user)) {
            commit.commit(10, pending);
        }
        Snapshot compacted = source.latestSnapshot().get();
        assertThat(compacted.id()).isEqualTo(appended.id() + 1);
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(compacted.commitUser()).isEqualTo(user);
        Set<String> expectedFiles = new HashSet<>(foreignFiles);
        expectedFiles.addAll(compactFiles(pending, false));
        assertThat(activeFiles(source, 0))
                .isEqualTo(expectedFiles)
                .doesNotContainAnyElementsOf(originalFiles);
        assertThat(activeFiles(source, 1)).containsAll(foreignOtherPartitionFiles);
        assertThat(rows(source)).containsExactly("0:1:101", "1:1:1", "1:2:2", "1:3:303");
        assertThat(changelog(source, compacted.id())).isEmpty();

        List<String> events = new ArrayList<>();
        for (long id = Snapshot.FIRST_SNAPSHOT_ID; id <= compacted.id(); id++) {
            events.addAll(changelog(source, id));
        }
        assertThat(events)
                .containsExactlyInAnyOrder(
                        "INSERT:0:1:1",
                        "INSERT:1:1:1",
                        "INSERT:0:2:2",
                        "INSERT:1:2:2",
                        "UPDATE_BEFORE:0:1:1",
                        "UPDATE_AFTER:0:1:101",
                        "DELETE:0:2:2",
                        "INSERT:1:3:303");
        Map<String, Long> changelogState = new HashMap<>();
        for (String event : events) {
            String[] fields = event.split(":");
            String key = fields[1] + ":" + fields[2];
            if (fields[0].equals("INSERT") || fields[0].equals("UPDATE_AFTER")) {
                changelogState.put(key, Long.parseLong(fields[3]));
            } else {
                changelogState.remove(key);
            }
        }
        Map<String, Long> expectedState = new HashMap<>();
        expectedState.put("0:1", 101L);
        expectedState.put("1:1", 1L);
        expectedState.put("1:2", 2L);
        expectedState.put("1:3", 303L);
        assertThat(changelogState).isEqualTo(expectedState);
    }

    private List<String> changelog(FileStoreTable table, long snapshotId) throws Exception {
        List<String> events = new ArrayList<>();
        for (DataSplit split :
                table.newSnapshotReader()
                        .withSnapshot(snapshotId)
                        .withMode(ScanMode.CHANGELOG)
                        .read()
                        .dataSplits()) {
            try (RecordReader<InternalRow> reader = table.newRead().createReader(split)) {
                reader.forEachRemaining(
                        row ->
                                events.add(
                                        row.getRowKind().name()
                                                + ":"
                                                + row.getInt(0)
                                                + ":"
                                                + row.getInt(1)
                                                + ":"
                                                + row.getLong(2)));
            }
        }
        return events;
    }

    @ParameterizedTest
    @CsvSource({
        "false,false,APPEND",
        "false,true,APPEND",
        "true,false,APPEND",
        "true,true,APPEND",
        "false,false,COMPACT",
        "false,true,COMPACT",
        "true,false,COMPACT",
        "true,true,COMPACT"
    })
    void testLostAcknowledgementWithPublishedAndPendingIdentifiers(
            boolean bounded, boolean recreate, String failedKind) throws Exception {
        FileStoreTable source = newTable(LocalFileIO.create());
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target =
                withHistoryBound(source, boundary, bounded ? "independent" : "unbounded");
        String user = UUID.randomUUID().toString();
        String testId = UUID.randomUUID().toString();
        Map<String, String> callbackOptions = new HashMap<>();
        callbackOptions.put(
                CoreOptions.COMMIT_CALLBACKS.key(), LostAcknowledgementCallback.class.getName());
        callbackOptions.put(
                CoreOptions.COMMIT_CALLBACK_PARAM
                        .key()
                        .replace("#", LostAcknowledgementCallback.class.getName()),
                testId);
        target = target.copy(callbackOptions);
        List<CommitMessage> first;
        try (TableWriteImpl<?> write = target.newWrite(user)) {
            write.compact(partition(source, 0), 0, true);
            write.write(GenericRow.of(0, 30, 30L));
            first = write.prepareCommit(true, 10);
        }
        assertThat(compactFiles(first, true)).hasSize(2);
        assertThat(
                        first.stream()
                                .map(message -> (CommitMessageImpl) message)
                                .flatMap(
                                        message -> message.newFilesIncrement().newFiles().stream()))
                .isNotEmpty();
        List<CommitMessage> second = prepareRows(source, user, 11, GenericRow.of(0, 40, 40L));
        assertThat(compactFiles(second, true)).isEmpty();
        Map<Long, List<CommitMessage>> replay = new LinkedHashMap<>();
        replay.put(10L, first);
        replay.put(11L, second);

        LOST_ACKS.put(testId, Snapshot.CommitKind.valueOf(failedKind));
        try (TableCommitImpl original = target.newCommit(user)) {
            assertThatThrownBy(() -> original.commit(10, first))
                    .hasMessageContaining("Injected lost acknowledgement after publication");
            assertThat(LOST_ACKS).doesNotContainKey(testId);
            long published = source.snapshotManager().latestSnapshotId();
            int firstSnapshots = failedKind.equals("APPEND") ? 1 : 2;
            assertThat(published).isEqualTo(boundary + firstSnapshots);
            List<Snapshot.CommitKind> kinds = new ArrayList<>();
            for (long id = boundary + 1; id <= published; id++) {
                Snapshot snapshot = source.snapshotManager().snapshot(id);
                assertThat(snapshot.commitIdentifier()).isEqualTo(10L);
                assertThat(snapshot.commitUser()).isEqualTo(user);
                kinds.add(snapshot.commitKind());
            }
            assertThat(kinds)
                    .containsExactlyElementsOf(
                            failedKind.equals("APPEND")
                                    ? Collections.singletonList(Snapshot.CommitKind.APPEND)
                                    : Arrays.asList(
                                            Snapshot.CommitKind.APPEND,
                                            Snapshot.CommitKind.COMPACT));
            assertThat(rows(source)).containsExactly("0:1:1", "0:2:2", "0:30:30", "1:1:1", "1:2:2");

            // Restore the original identity and B. Advancing B could hide the published I1.
            if (recreate) {
                try (TableCommitImpl restored = target.newCommit(user)) {
                    restored.filterAndCommit(replay);
                    restored.filterAndCommit(replay);
                }
            } else {
                original.filterAndCommit(replay);
                original.filterAndCommit(replay);
            }
            assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(published + 1);
            assertThat(source.latestSnapshot().get().commitIdentifier()).isEqualTo(11L);
            assertThat(rows(source))
                    .containsExactly("0:1:1", "0:2:2", "0:30:30", "0:40:40", "1:1:1", "1:2:2");
            // Identifier-level dedup can skip optional COMPACT if publication stopped after APPEND.
            // Preserve that baseline behavior; do not confuse preserved rows with completed
            // rewriting.
            if (failedKind.equals("APPEND")) {
                assertThat(activeFiles(source, 0))
                        .containsAll(compactFiles(first, true))
                        .doesNotContainAnyElementsOf(compactFiles(first, false));
            } else {
                assertThat(activeFiles(source, 0))
                        .containsAll(compactFiles(first, false))
                        .doesNotContainAnyElementsOf(compactFiles(first, true));
            }
        } finally {
            LOST_ACKS.remove(testId);
        }
    }

    /** One failure after real publication through the normal configured callback. */
    public static class LostAcknowledgementCallback implements CommitCallback {
        private final String testId;

        public LostAcknowledgementCallback(String testId) {
            this.testId = testId;
        }

        @Override
        public void call(
                List<SimpleFileEntry> baseFiles,
                List<ManifestEntry> deltaFiles,
                List<IndexManifestEntry> indexFiles,
                Snapshot snapshot) {
            if (LOST_ACKS.remove(testId, snapshot.commitKind())) {
                throw new RuntimeException("Injected lost acknowledgement after publication");
            }
        }

        @Override
        public void retry(ManifestCommittable committable) {}

        @Override
        public void close() {}
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAtomicPublicationRaceRetriesAndRechecksConflicts(boolean overlap) throws Exception {
        PublicationFileIO fileIO = new PublicationFileIO();
        FileStoreTable source = newTable(fileIO);
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target =
                withHistoryBound(
                        source.copy(singletonMap(CoreOptions.COMMIT_MAX_RETRIES.key(), "2")),
                        boundary,
                        "independent");
        List<CommitMessage> loserMessages = compact(target, "loser", 0, 10);
        List<CommitMessage> winnerMessages = compact(target, "winner", overlap ? 0 : 1, 11);
        assertThat(compactFiles(loserMessages, true)).hasSize(2);
        if (overlap) {
            assertThat(compactFiles(winnerMessages, true))
                    .isEqualTo(compactFiles(loserMessages, true));
        } else {
            assertThat(compactFiles(winnerMessages, true))
                    .doesNotContainAnyElementsOf(compactFiles(loserMessages, true));
        }
        fileIO.publicationAttempts.clear();
        try (TableCommitImpl loser = target.newCommit("loser");
                TableCommitImpl winner = target.newCommit("winner")) {
            // The loser has already checked B and prepared snapshot B+1 when this hook runs.
            // Let the other writer publish B+1 before the loser's atomic write can succeed.
            fileIO.beforePublication = () -> winner.commit(11, winnerMessages);
            if (overlap) {
                assertThatThrownBy(() -> loser.commit(10, loserMessages))
                        .hasMessageContaining("Give up committing");
            } else {
                loser.commit(10, loserMessages);
            }
        }
        List<String> expectedAttempts =
                new ArrayList<>(
                        Arrays.asList(
                                "loser:" + (boundary + 1) + ":attempt",
                                "winner:" + (boundary + 1) + ":attempt",
                                "winner:" + (boundary + 1) + ":true",
                                "loser:" + (boundary + 1) + ":false"));
        if (!overlap) {
            expectedAttempts.add("loser:" + (boundary + 2) + ":attempt");
            expectedAttempts.add("loser:" + (boundary + 2) + ":true");
        }
        assertThat(fileIO.publicationAttempts).containsExactlyElementsOf(expectedAttempts);
        assertThat(source.snapshotManager().latestSnapshotId())
                .isEqualTo(boundary + (overlap ? 1 : 2));
        assertThat(activeFiles(source, 0))
                .isEqualTo(compactFiles(overlap ? winnerMessages : loserMessages, false));
        if (overlap) {
            assertThat(activeFiles(source, 0))
                    .doesNotContainAnyElementsOf(compactFiles(loserMessages, false));
        } else {
            assertThat(activeFiles(source, 1)).isEqualTo(compactFiles(winnerMessages, false));
        }
        assertThat(rows(source)).containsExactly("0:1:1", "0:2:2", "1:1:1", "1:2:2");
    }

    @Test
    void testFailureBeforePublicationKeepsPendingCompactionRecoverable() throws Exception {
        PublicationFileIO fileIO = new PublicationFileIO();
        FileStoreTable source = newTable(fileIO);
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target = withHistoryBound(source, boundary, "independent");
        String user = UUID.randomUUID().toString();
        List<CommitMessage> pending = compact(target, user, 0, 10);
        Set<String> originalFiles = activeFiles(source, 0);
        fileIO.failPublication = true;
        try (TableCommitImpl commit = target.newCommit(user)) {
            assertThatThrownBy(() -> commit.commit(10, pending))
                    .hasStackTraceContaining("Injected failure before snapshot publication");
        }
        assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(boundary);
        assertThat(activeFiles(source, 0)).isEqualTo(originalFiles);
        assertThat(rows(source)).containsExactly("0:1:1", "0:2:2", "1:1:1", "1:2:2");
        fileIO.failPublication = false;
        try (TableCommitImpl restored = target.newCommit(user)) {
            restored.filterAndCommit(singletonMap(10L, pending));
            restored.filterAndCommit(singletonMap(10L, pending));
        }
        assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(boundary + 1);
        assertThat(activeFiles(source, 0)).isEqualTo(compactFiles(pending, false));
        assertThat(rows(source)).containsExactly("0:1:1", "0:2:2", "1:1:1", "1:2:2");
    }

    @Test
    void testHistoryExpiryDeduplicatesRetainedPublicationAndRejectsStaleReplay() throws Exception {
        FileStoreTable source = newTable(LocalFileIO.create());
        seedPartitions(source);
        long boundary = source.snapshotManager().latestSnapshotId();
        FileStoreTable target = withHistoryBound(source, boundary, "independent");
        String user = UUID.randomUUID().toString();
        List<CommitMessage> pending = compact(target, user, 0, 10);
        try (TableCommitImpl commit = target.newCommit(user)) {
            commit.commit(10, pending);
        }
        long published = source.snapshotManager().latestSnapshotId();
        expireAllButLatest(source);
        assertThat(source.snapshotManager().earliestSnapshotId()).isEqualTo(published);
        assertThat(source.snapshotManager().snapshotExists(boundary)).isFalse();
        try (TableCommitImpl restored = target.newCommit(user)) {
            restored.filterAndCommit(singletonMap(10L, pending));
        }
        assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(published);
        assertThat(rows(source)).containsExactly("0:1:1", "0:2:2", "1:1:1", "1:2:2");
        assertThat(target.coreOptions().commitLastSafeSnapshot()).contains(boundary);

        overwrite(source, UUID.randomUUID().toString(), 0);
        long overwritten = source.snapshotManager().latestSnapshotId();
        Set<String> currentFiles = activeFiles(source, 0);
        expireAllButLatest(source);
        assertThat(source.snapshotManager().snapshotExists(published)).isFalse();
        // Own publication evidence has expired. This cannot prove deduplication; stale files must
        // still be rejected by the normal recovery/commit checks without resurrecting old rows.
        try (TableCommitImpl restored = target.newCommit(user)) {
            assertThatThrownBy(() -> restored.filterAndCommit(singletonMap(10L, pending)))
                    .hasMessageContaining("Cannot recover from this checkpoint");
        }
        assertThat(source.snapshotManager().latestSnapshotId()).isEqualTo(overwritten);
        assertThat(activeFiles(source, 0)).isEqualTo(currentFiles);
        assertThat(rows(source)).containsExactly("0:99:99", "1:1:1", "1:2:2");
    }

    @Test
    void testRetainedSnapshotReadFailureIsNotTreatedAsUncommitted() throws Exception {
        PublicationFileIO fileIO = new PublicationFileIO();
        FileStoreTable source = newTable(fileIO);
        seedPartitions(source);
        FileStoreTable target = withHistoryBound(source, 0, "independent");
        ManifestCommittable pending = new ManifestCommittable(10L);
        fileIO.failSnapshotRead = "snapshot-1";
        try (FileStoreCommit commit =
                target.store().newCommit(UUID.randomUUID().toString(), target)) {
            assertThatThrownBy(() -> commit.filterCommitted(Collections.singletonList(pending)))
                    .hasStackTraceContaining("Injected retained snapshot read failure");
            fileIO.failSnapshotRead = null;
            assertThat(commit.filterCommitted(Collections.singletonList(pending)))
                    .containsExactly(pending);
        }
    }

    private void expireAllButLatest(FileStoreTable table) throws Exception {
        assertThat(
                        table.newExpireSnapshots()
                                .config(
                                        new ExpireConfig(
                                                1, 1, Duration.ZERO, 50, 1, 1, Duration.ZERO, 50))
                                .expire())
                .isPositive();
    }

    /** Fail only snapshot publication or metadata reads; data writes use real local I/O. */
    private static class PublicationFileIO extends LocalFileIO {
        private boolean failPublication;
        private String failSnapshotRead;
        private Runnable beforePublication;
        private final List<String> publicationAttempts = new ArrayList<>();

        @Override
        public boolean tryToWriteAtomic(Path path, String content) throws IOException {
            if (failPublication && path.getName().startsWith("snapshot-")) {
                throw new IOException("Injected failure before snapshot publication");
            }
            if (!path.getName().startsWith("snapshot-")) {
                return super.tryToWriteAtomic(path, content);
            }
            Snapshot snapshot = Snapshot.fromJson(content);
            String attempt = snapshot.commitUser() + ":" + snapshot.id();
            publicationAttempts.add(attempt + ":attempt");
            if (beforePublication != null) {
                Runnable hook = beforePublication;
                beforePublication = null;
                hook.run();
            }
            boolean success = super.tryToWriteAtomic(path, content);
            publicationAttempts.add(attempt + ":" + success);
            return success;
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().equals(failSnapshotRead)) {
                throw new IOException("Injected retained snapshot read failure");
            }
            return super.newInputStream(path);
        }
    }

    private FileStoreTable newTable(LocalFileIO fileIO) throws Exception {
        Path path = new Path(tempDir.toString());
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()},
                        new String[] {"p", "k", "v"});
        Options options = new Options();
        options.set(CoreOptions.PATH, path.toString());
        options.set(CoreOptions.BUCKET, 1);
        options.set(CoreOptions.WRITE_ONLY, true);
        options.set(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER, 100);
        options.set(CoreOptions.COMMIT_MAX_RETRIES, 0);
        TableSchema schema =
                SchemaUtils.forceCommit(
                        new SchemaManager(fileIO, path),
                        new Schema(
                                rowType.getFields(),
                                Collections.singletonList("p"),
                                Arrays.asList("p", "k"),
                                options.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, path, schema, CatalogEnvironment.empty());
    }

    private FileStoreTable withHistoryBound(FileStoreTable table, long boundary, String mode) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.WRITE_ONLY.key(), "false");
        if (mode.startsWith("legacy")) {
            options.put(
                    CoreOptions.COMMIT_STRICT_MODE_LAST_SAFE_SNAPSHOT.key(),
                    Long.toString(boundary));
        } else if (mode.equals("independent")) {
            options.put(CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(), Long.toString(boundary));
        }
        if (mode.equals("independent") || mode.equals("legacy-relaxed")) {
            options.put(CoreOptions.COMMIT_STRICT_MODE_ENABLED.key(), "false");
        }
        return table.copy(options);
    }

    private void seedPartitions(FileStoreTable table) throws Exception {
        for (int key = 1; key <= 2; key++) {
            String user = UUID.randomUUID().toString();
            try (TableCommitImpl commit = table.newCommit(user)) {
                commit.commit(
                        1,
                        prepareRows(
                                table,
                                user,
                                1,
                                GenericRow.of(0, key, (long) key),
                                GenericRow.of(1, key, (long) key)));
            }
        }
    }

    private List<CommitMessage> prepareRows(
            FileStoreTable table, String user, long identifier, GenericRow... rows)
            throws Exception {
        try (TableWriteImpl<?> write = table.newWrite(user)) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            return write.prepareCommit(true, identifier);
        }
    }

    private BinaryRow partition(FileStoreTable table, int value) {
        return table.newSnapshotReader().read().dataSplits().stream()
                .map(DataSplit::partition)
                .filter(partition -> partition.getInt(0) == value)
                .findFirst()
                .get();
    }

    private List<CommitMessage> compact(
            FileStoreTable table, String user, int partition, long identifier) throws Exception {
        try (TableWriteImpl<?> write = table.newWrite(user)) {
            write.compact(partition(table, partition), 0, true);
            return write.prepareCommit(true, identifier);
        }
    }

    private void overwrite(FileStoreTable table, String user, int partition) throws Exception {
        try (TableWriteImpl<?> write = table.newWrite(user).withIgnorePreviousFiles(true);
                TableCommitImpl commit =
                        table.newCommit(user)
                                .withOverwrite(singletonMap("p", Integer.toString(partition)))) {
            write.write(GenericRow.of(partition, 99, 99L));
            commit.commit(1, write.prepareCommit(true, 1));
        }
    }

    private Set<String> compactFiles(List<CommitMessage> messages, boolean inputs) {
        return messages.stream()
                .map(message -> (CommitMessageImpl) message)
                .flatMap(
                        message ->
                                (inputs
                                                ? message.compactIncrement().compactBefore()
                                                : message.compactIncrement().compactAfter())
                                        .stream())
                .map(DataFileMeta::fileName)
                .collect(Collectors.toSet());
    }

    private Set<String> activeFiles(FileStoreTable table, int partition) {
        return table.newSnapshotReader().read().dataSplits().stream()
                .filter(split -> split.partition().getInt(0) == partition)
                .flatMap(split -> split.dataFiles().stream())
                .map(DataFileMeta::fileName)
                .collect(Collectors.toSet());
    }

    private List<String> rows(FileStoreTable table) throws Exception {
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead().createReader(table.newScan().plan())) {
            reader.forEachRemaining(
                    row -> rows.add(row.getInt(0) + ":" + row.getInt(1) + ":" + row.getLong(2)));
        }
        Collections.sort(rows);
        return rows;
    }
}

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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.compact.CompactDeletionFile;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.index.DynamicBucketIndexMaintainer;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.metrics.CompactionMetrics;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CommitIncrement;
import org.apache.paimon.utils.ExecutorThreadFactory;
import org.apache.paimon.utils.IoWaitObserver;
import org.apache.paimon.utils.MemoryDiagnostics;
import org.apache.paimon.utils.RecordWriter;
import org.apache.paimon.utils.SnapshotManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.paimon.CoreOptions.PARTITION_DEFAULT_NAME;
import static org.apache.paimon.io.DataFileMeta.getMaxSequenceNumber;
import static org.apache.paimon.shade.guava30.com.google.common.base.MoreObjects.firstNonNull;
import static org.apache.paimon.utils.FileStorePathFactory.getPartitionComputer;

/**
 * Base {@link FileStoreWrite} implementation.
 *
 * @param <T> type of record to write.
 */
public abstract class AbstractFileStoreWrite<T> implements FileStoreWrite<T> {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractFileStoreWrite.class);
    private static final Logger MEMORY_LOG = LoggerFactory.getLogger(MemoryDiagnostics.class);

    /** How long to wait for running file closes after a failure or cancel, at most. */
    private static final long CANCEL_WAIT_SECONDS = 10;

    private final int writerNumberMax;
    private final int prepareCommitParallelism;
    @Nullable private ExecutorService prepareCommitExecutor;
    private IoWaitObserver ioWaitObserver = IoWaitObserver.NOOP;
    @Nullable private final DynamicBucketIndexMaintainer.Factory dbMaintainerFactory;
    @Nullable private final BucketedDvMaintainer.Factory dvMaintainerFactory;
    private final int numBuckets;
    private final RowType partitionType;

    @Nullable protected IOManager ioManager;

    protected final Map<BinaryRow, Map<Integer, WriterContainer<T>>> writers;

    protected WriteRestore restore;
    private ExecutorService lazyCompactExecutor;
    private boolean closeCompactExecutorWhenLeaving = true;
    private boolean ignorePreviousFiles = false;
    private boolean ignoreNumBucketCheck = false;

    protected CompactionMetrics compactionMetrics = null;
    protected final String tableName;
    private final boolean legacyPartitionName;
    private long lastMemoryLogNanos;

    protected AbstractFileStoreWrite(
            SnapshotManager snapshotManager,
            FileStoreScan scan,
            @Nullable DynamicBucketIndexMaintainer.Factory dbMaintainerFactory,
            @Nullable BucketedDvMaintainer.Factory dvMaintainerFactory,
            String tableName,
            CoreOptions options,
            RowType partitionType) {
        IndexFileHandler indexFileHandler = null;
        if (dbMaintainerFactory != null) {
            indexFileHandler = dbMaintainerFactory.indexFileHandler();
        } else if (dvMaintainerFactory != null) {
            indexFileHandler = dvMaintainerFactory.indexFileHandler();
        }
        this.restore = new FileSystemWriteRestore(options, snapshotManager, scan, indexFileHandler);
        this.dbMaintainerFactory = dbMaintainerFactory;
        this.dvMaintainerFactory = dvMaintainerFactory;
        this.numBuckets = options.bucket();
        this.partitionType = partitionType;
        this.writers = new HashMap<>();
        this.tableName = tableName;
        this.writerNumberMax = options.writeMaxWritersToSpill();
        this.prepareCommitParallelism = Math.max(1, options.writePrepareCommitParallelism());
        this.legacyPartitionName = options.legacyPartitionName();
    }

    @Override
    public FileStoreWrite<T> withIoWaitObserver(IoWaitObserver ioWaitObserver) {
        this.ioWaitObserver = ioWaitObserver;
        return this;
    }

    @Override
    public FileStoreWrite<T> withWriteRestore(WriteRestore writeRestore) {
        this.restore = writeRestore;
        return this;
    }

    @Override
    public FileStoreWrite<T> withIOManager(IOManager ioManager) {
        this.ioManager = ioManager;
        return this;
    }

    @Override
    public FileStoreWrite<T> withMemoryPoolFactory(MemoryPoolFactory memoryPoolFactory) {
        return this;
    }

    @Override
    public void withIgnorePreviousFiles(boolean ignorePreviousFiles) {
        this.ignorePreviousFiles = ignorePreviousFiles;
    }

    @Override
    public void withIgnoreNumBucketCheck(boolean ignoreNumBucketCheck) {
        this.ignoreNumBucketCheck = ignoreNumBucketCheck;
    }

    @Override
    public void withCompactExecutor(ExecutorService compactExecutor) {
        this.lazyCompactExecutor = compactExecutor;
        this.closeCompactExecutorWhenLeaving = false;
    }

    @Override
    public void write(BinaryRow partition, int bucket, T data) throws Exception {
        WriterContainer<T> container = getWriterWrapper(partition, bucket);
        long writeStartNanos = System.nanoTime();
        container.writer.write(data);
        long writeNanos = elapsedNanos(writeStartNanos);
        container.recordWrite(writeNanos);
        if (container.dynamicBucketMaintainer != null) {
            long notifyStartNanos = System.nanoTime();
            container.dynamicBucketMaintainer.notifyNewRecord((KeyValue) data);
            container.recordDynamicBucketNotify(elapsedNanos(notifyStartNanos));
        }
    }

    @Override
    public void compact(BinaryRow partition, int bucket, boolean fullCompaction) throws Exception {
        WriterContainer<T> container = getWriterWrapper(partition, bucket);
        long compactStartNanos = System.nanoTime();
        container.writer.compact(fullCompaction);
        container.recordCompact(elapsedNanos(compactStartNanos));
    }

    @Override
    public void notifyNewFiles(
            long snapshotId, BinaryRow partition, int bucket, List<DataFileMeta> files) {
        WriterContainer<T> writerContainer = getWriterWrapper(partition, bucket);
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Get extra compact files for partition {}, bucket {}. Extra snapshot {}, base snapshot {}.\nFiles: {}",
                    partition,
                    bucket,
                    snapshotId,
                    writerContainer.baseSnapshotId,
                    files);
        }
        if (snapshotId > writerContainer.baseSnapshotId) {
            writerContainer.writer.addNewFiles(files);
        }
    }

    @Override
    public List<CommitMessage> prepareCommit(boolean waitCompaction, long commitIdentifier)
            throws Exception {
        logMemoryObservation("prepare-commit");
        Function<WriterContainer<T>, Boolean> writerCleanChecker;
        if (writers.values().stream()
                        .map(Map::values)
                        .flatMap(Collection::stream)
                        .mapToLong(w -> w.lastModifiedCommitIdentifier)
                        .max()
                        .orElse(Long.MIN_VALUE)
                == Long.MIN_VALUE) {
            // If this is the first commit, no writer should be cleaned.
            writerCleanChecker = writerContainer -> false;
        } else {
            writerCleanChecker = createWriterCleanChecker();
        }

        List<CommitMessage> result = new ArrayList<>();

        Map<WriterContainer<T>, PendingWriterCommit> pendingCommits =
                prepareCommitParallelism > 1 ? beginAllPrepareCommits(waitCompaction) : null;
        try {
            collectCommitMessages(
                    waitCompaction, commitIdentifier, writerCleanChecker, pendingCommits, result);
            // Safety net: every started writer must have been finished above. If one was missed
            // its files would be written but never committed, so fail instead of dropping them.
            if (pendingCommits != null && !pendingCommits.isEmpty()) {
                throw new IllegalStateException(
                        pendingCommits.size()
                                + " writers started preparing their commit but were never finished.");
            }
        } catch (Throwable t) {
            if (pendingCommits != null) {
                cancelPendingCloses(pendingCommits);
            }
            throw t;
        }
        return result;
    }

    private void collectCommitMessages(
            boolean waitCompaction,
            long commitIdentifier,
            Function<WriterContainer<T>, Boolean> writerCleanChecker,
            @Nullable Map<WriterContainer<T>, PendingWriterCommit> pendingCommits,
            List<CommitMessage> result)
            throws Exception {
        Iterator<Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>>> partIter =
                writers.entrySet().iterator();
        while (partIter.hasNext()) {
            Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partEntry = partIter.next();
            BinaryRow partition = partEntry.getKey();
            Iterator<Map.Entry<Integer, WriterContainer<T>>> bucketIter =
                    partEntry.getValue().entrySet().iterator();
            while (bucketIter.hasNext()) {
                Map.Entry<Integer, WriterContainer<T>> entry = bucketIter.next();
                int bucket = entry.getKey();
                WriterContainer<T> writerContainer = entry.getValue();

                long prepareCommitStartNanos = System.nanoTime();
                PendingWriterCommit pendingCommit =
                        pendingCommits == null ? null : pendingCommits.get(writerContainer);
                CommitIncrement increment;
                long prepareCommitNanos;
                if (pendingCommit == null) {
                    increment =
                            writerContainer
                                    .writer
                                    .beginPrepareCommit(waitCompaction, null, ioWaitObserver)
                                    .finish();
                    prepareCommitNanos = elapsedNanos(prepareCommitStartNanos);
                } else {
                    pendingCommits.remove(writerContainer);
                    increment = pendingCommit.commit.finish();
                    prepareCommitNanos =
                            pendingCommit.beginNanos + elapsedNanos(prepareCommitStartNanos);
                }
                writerContainer.recordPrepareCommit(prepareCommitNanos);
                DataIncrement newFilesIncrement = increment.newFilesIncrement();
                CompactIncrement compactIncrement = increment.compactIncrement();
                if (writerContainer.dynamicBucketMaintainer != null) {
                    newFilesIncrement
                            .newIndexFiles()
                            .addAll(writerContainer.dynamicBucketMaintainer.prepareCommit());
                }
                CompactDeletionFile compactDeletionFile = increment.compactDeletionFile();
                if (compactDeletionFile != null) {
                    compactDeletionFile
                            .getOrCompute()
                            .ifPresent(compactIncrement.newIndexFiles()::add);
                }
                CommitMessageImpl committable =
                        new CommitMessageImpl(
                                partition,
                                bucket,
                                writerContainer.totalBuckets,
                                newFilesIncrement,
                                compactIncrement);
                result.add(committable);
                logWriterBucketStats(
                        "prepare-commit",
                        partition,
                        bucket,
                        writerContainer,
                        prepareCommitNanos,
                        newFilesIncrement,
                        compactIncrement,
                        waitCompaction,
                        commitIdentifier,
                        committable.isEmpty());

                if (committable.isEmpty()) {
                    if (writerCleanChecker.apply(writerContainer)) {
                        // Clear writer if no update, and if its latest modification has committed.
                        //
                        // We need a mechanism to clear writers, otherwise there will be more and
                        // more such as yesterday's partition that no longer needs to be written.
                        if (LOG.isDebugEnabled()) {
                            LOG.debug(
                                    "Closing writer for partition {}, bucket {}. "
                                            + "Writer's last modified identifier is {}, "
                                            + "while current commit identifier is {}.",
                                    partition,
                                    bucket,
                                    writerContainer.lastModifiedCommitIdentifier,
                                    commitIdentifier);
                        }
                        writerContainer.writer.close();
                        bucketIter.remove();
                    }
                } else {
                    writerContainer.lastModifiedCommitIdentifier = commitIdentifier;
                }
            }

            if (partEntry.getValue().isEmpty()) {
                partIter.remove();
            }
        }
    }

    /**
     * Step 1 of the parallel commit preparation: go through all writers one by one and start
     * preparing each. For every writer this encodes its buffered records (on this thread) and then
     * hands the slow part, closing the data file and waiting for S3, to a small thread pool. While
     * that wait is running, this thread already moves on to the next writer.
     *
     * <p>The pool has {@code prepareCommitParallelism} threads and this thread blocks when all of
     * them are busy. So at most {@code prepareCommitParallelism + 1} files are open at the same
     * time, which keeps memory bounded however many buckets there are.
     *
     * <p>Nothing is committed here. Step 2 ({@link #collectCommitMessages}) waits for every writer
     * to finish and builds the commit messages.
     */
    private Map<WriterContainer<T>, PendingWriterCommit> beginAllPrepareCommits(
            boolean waitCompaction) throws Exception {
        Map<WriterContainer<T>, PendingWriterCommit> pendingCommits = new IdentityHashMap<>();
        Executor closeExecutor = boundedCloseExecutor();
        try {
            for (Map<Integer, WriterContainer<T>> bucketWriters : writers.values()) {
                for (WriterContainer<T> writerContainer : bucketWriters.values()) {
                    long beginStartNanos = System.nanoTime();
                    RecordWriter.PendingCommit commit =
                            writerContainer.writer.beginPrepareCommit(
                                    waitCompaction, closeExecutor, ioWaitObserver);
                    pendingCommits.put(
                            writerContainer,
                            new PendingWriterCommit(commit, elapsedNanos(beginStartNanos)));
                }
            }
        } catch (Throwable t) {
            cancelPendingCloses(pendingCommits);
            throw t;
        }
        return pendingCommits;
    }

    /**
     * Called after a failure or a cancel. Stops the file closes that are still running: the close
     * threads are interrupted, so a close that is in progress gives up and deletes its partial
     * file. Then it waits a short, fixed time for the threads to end. It never waits for a stuck
     * upload for longer than that, so a hanging S3 call cannot block the task from stopping.
     *
     * <p>Nothing from this attempt is committed. The checkpoint fails and the job restarts from the
     * last successful checkpoint and re-reads the input, so no records are lost. Files that were
     * already closed stay behind as unreferenced orphan files. They take up space but are never
     * read, and the {@code remove_orphan_files} procedure can delete them.
     *
     * <p>Known limitation: the 10 second limit only covers the close threads. If the task thread
     * itself has to abort a file (for example while a close is being handed off), that abort closes
     * the output stream on the task thread, and a call that ignores interrupts can still block
     * there. The sequential code path has the same limit, so this is not new.
     */
    private void cancelPendingCloses(Map<WriterContainer<T>, PendingWriterCommit> pendingCommits) {
        pendingCommits.clear();
        ExecutorService pool = prepareCommitExecutor;
        // The next prepareCommit gets a fresh pool.
        prepareCommitExecutor = null;
        if (pool == null) {
            return;
        }
        pool.shutdownNow();
        try {
            if (!pool.awaitTermination(CANCEL_WAIT_SECONDS, TimeUnit.SECONDS)) {
                LOG.warn(
                        "Some data files of table {} are still closing {} seconds after the "
                                + "commit preparation was cancelled. Not waiting any longer.",
                        tableName,
                        CANCEL_WAIT_SECONDS);
            }
        } catch (InterruptedException e) {
            // The task is being cancelled, keep the flag and stop waiting.
            Thread.currentThread().interrupt();
        }
    }

    private Executor boundedCloseExecutor() {
        if (prepareCommitExecutor == null) {
            prepareCommitExecutor =
                    Executors.newFixedThreadPool(
                            prepareCommitParallelism,
                            new ExecutorThreadFactory("paimon-prepare-commit-close-" + tableName));
        }
        ExecutorService pool = prepareCommitExecutor;
        // One permit per pool thread. A task is only submitted when a permit is free, otherwise
        // the caller waits here. This is what limits the number of open files.
        Semaphore permits = new Semaphore(prepareCommitParallelism);
        return task -> {
            if (!permits.tryAcquire()) {
                ioWaitObserver.waitStarted();
                try {
                    // Interruptible on purpose: if the task is cancelled while all close threads
                    // are stuck (for example on a hanging S3 upload), this thread must be able to
                    // leave instead of waiting for the uploads.
                    permits.acquire();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(
                            "Interrupted while waiting for a free thread to close data files.", e);
                } finally {
                    ioWaitObserver.waitEnded();
                }
            }
            try {
                pool.execute(
                        () -> {
                            try {
                                task.run();
                            } finally {
                                permits.release();
                            }
                        });
            } catch (RuntimeException e) {
                permits.release();
                throw e;
            }
        };
    }

    private static class PendingWriterCommit {
        private final RecordWriter.PendingCommit commit;
        private final long beginNanos;

        private PendingWriterCommit(RecordWriter.PendingCommit commit, long beginNanos) {
            this.commit = commit;
            this.beginNanos = beginNanos;
        }
    }

    // This abstract function returns a whole function (instead of just a boolean value),
    // because we do not want to introduce `commitUser` into this base class.
    //
    // For writers with no conflicts, `commitUser` might be some random value.
    protected abstract Function<WriterContainer<T>, Boolean> createWriterCleanChecker();

    protected static <T>
            Function<WriterContainer<T>, Boolean> createConflictAwareWriterCleanChecker(
                    String commitUser, WriteRestore restore) {
        long latestCommittedIdentifier = restore.latestCommittedIdentifier(commitUser);
        if (LOG.isDebugEnabled()) {
            LOG.debug("Latest committed identifier is {}", latestCommittedIdentifier);
        }

        // Condition 1: There is no more record waiting to be committed. Note that the
        // condition is < (instead of <=), because each commit identifier may have
        // multiple snapshots. We must make sure all snapshots of this identifier are
        // committed.
        //
        // Condition 2: No compaction is in progress. That is, no more changelog will be
        // produced.
        //
        // Condition 3: The writer has no postponed compaction like gentle lookup compaction.
        return writerContainer ->
                writerContainer.lastModifiedCommitIdentifier < latestCommittedIdentifier
                        && !writerContainer.writer.compactNotCompleted();
    }

    protected static <T>
            Function<WriterContainer<T>, Boolean> createNoConflictAwareWriterCleanChecker() {
        return writerContainer -> true;
    }

    @Override
    public void close() throws Exception {
        logMemoryObservation("close");
        for (Map<Integer, WriterContainer<T>> bucketWriters : writers.values()) {
            for (WriterContainer<T> writerContainer : bucketWriters.values()) {
                writerContainer.writer.close();
            }
        }
        writers.clear();
        if (lazyCompactExecutor != null && closeCompactExecutorWhenLeaving) {
            lazyCompactExecutor.shutdownNow();
        }
        if (prepareCommitExecutor != null) {
            prepareCommitExecutor.shutdownNow();
            prepareCommitExecutor = null;
        }
        if (compactionMetrics != null) {
            compactionMetrics.close();
        }
    }

    @Override
    public List<State<T>> checkpoint() {
        List<State<T>> result = new ArrayList<>();

        for (Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partitionEntry :
                writers.entrySet()) {
            BinaryRow partition = partitionEntry.getKey();
            for (Map.Entry<Integer, WriterContainer<T>> bucketEntry :
                    partitionEntry.getValue().entrySet()) {
                int bucket = bucketEntry.getKey();
                WriterContainer<T> writerContainer = bucketEntry.getValue();

                CommitIncrement increment;
                try {
                    increment = writerContainer.writer.prepareCommit(false);
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Failed to extract state from writer of partition "
                                    + partition
                                    + " bucket "
                                    + bucket,
                            e);
                }
                // writer.allFiles() must be fetched after writer.prepareCommit(), because
                // compaction result might be updated during prepareCommit
                Collection<DataFileMeta> dataFiles = writerContainer.writer.dataFiles();
                result.add(
                        new State<>(
                                partition,
                                bucket,
                                writerContainer.totalBuckets,
                                writerContainer.baseSnapshotId,
                                writerContainer.lastModifiedCommitIdentifier,
                                dataFiles,
                                writerContainer.writer.maxSequenceNumber(),
                                writerContainer.dynamicBucketMaintainer,
                                writerContainer.deletionVectorsMaintainer,
                                increment));
            }
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Extracted state " + result);
        }
        return result;
    }

    @Override
    public void restore(List<State<T>> states) {
        for (State<T> state : states) {
            long createWriterStartNanos = System.nanoTime();
            RecordWriter<T> writer =
                    createWriter(
                            state.partition,
                            state.bucket,
                            state.dataFiles,
                            state.maxSequenceNumber,
                            state.commitIncrement,
                            compactExecutor(),
                            state.deletionVectorsMaintainer);
            long createWriterNanos = elapsedNanos(createWriterStartNanos);
            notifyNewWriter(writer);
            WriterContainer<T> writerContainer =
                    new WriterContainer<>(
                            writer,
                            state.totalBuckets,
                            state.indexMaintainer,
                            state.deletionVectorsMaintainer,
                            state.baseSnapshotId,
                            createWriterNanos,
                            0L,
                            createWriterNanos,
                            0L,
                            0L,
                            state.dataFiles.size(),
                            fileSize(new ArrayList<>(state.dataFiles)),
                            rowCount(new ArrayList<>(state.dataFiles)));
            logWriterInitialized(state.partition, state.bucket, writerContainer, true);
            writerContainer.lastModifiedCommitIdentifier = state.lastModifiedCommitIdentifier;
            writers.computeIfAbsent(state.partition, k -> new HashMap<>())
                    .put(state.bucket, writerContainer);
        }
    }

    public Map<BinaryRow, List<Integer>> getActiveBuckets() {
        Map<BinaryRow, List<Integer>> result = new HashMap<>();
        for (Map.Entry<BinaryRow, Map<Integer, WriterContainer<T>>> partitions :
                writers.entrySet()) {
            result.put(partitions.getKey(), new ArrayList<>(partitions.getValue().keySet()));
        }
        return result;
    }

    protected WriterContainer<T> getWriterWrapper(BinaryRow partition, int bucket) {
        Map<Integer, WriterContainer<T>> buckets = writers.get(partition);
        if (buckets == null) {
            buckets = new HashMap<>();
            writers.put(partition.copy(), buckets);
        }
        return buckets.computeIfAbsent(
                bucket, k -> createWriterContainer(partition.copy(), bucket));
    }

    public RecordWriter<T> createWriter(BinaryRow partition, int bucket) {
        return createWriterContainer(partition, bucket).writer;
    }

    public WriterContainer<T> createWriterContainer(BinaryRow partition, int bucket) {
        long createContainerStartNanos = System.nanoTime();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Creating writer for partition {}, bucket {}", partition, bucket);
        }

        long forceSpillNanos = 0L;
        if (writerNumber() >= writerNumberMax) {
            try {
                long forceSpillStartNanos = System.nanoTime();
                forceBufferSpill();
                forceSpillNanos = elapsedNanos(forceSpillStartNanos);
            } catch (Exception e) {
                throw new RuntimeException("Error happens while force buffer spill", e);
            }
        }

        RestoreFiles restored = RestoreFiles.empty();
        long restoreNanos = 0L;
        if (!ignorePreviousFiles) {
            long restoreStartNanos = System.nanoTime();
            restored = scanExistingFileMetas(partition, bucket);
            restoreNanos = elapsedNanos(restoreStartNanos);
        }

        long maintainerStartNanos = System.nanoTime();
        DynamicBucketIndexMaintainer indexMaintainer =
                dbMaintainerFactory == null
                        ? null
                        : dbMaintainerFactory.create(
                                partition, bucket, restored.dynamicBucketIndex());
        BucketedDvMaintainer dvMaintainer =
                dvMaintainerFactory == null
                        ? null
                        : dvMaintainerFactory.create(
                                partition, bucket, restored.deleteVectorsIndex());
        long maintainerNanos = elapsedNanos(maintainerStartNanos);

        List<DataFileMeta> restoreFiles = restored.dataFiles();
        if (restoreFiles == null) {
            restoreFiles = new ArrayList<>();
        }
        long createWriterStartNanos = System.nanoTime();
        RecordWriter<T> writer =
                createWriter(
                        partition.copy(),
                        bucket,
                        restoreFiles,
                        getMaxSequenceNumber(restoreFiles),
                        null,
                        compactExecutor(),
                        dvMaintainer);
        long createWriterNanos = elapsedNanos(createWriterStartNanos);
        notifyNewWriter(writer);

        Snapshot previousSnapshot = restored.snapshot();
        WriterContainer<T> writerContainer =
                new WriterContainer<>(
                        writer,
                        firstNonNull(restored.totalBuckets(), numBuckets),
                        indexMaintainer,
                        dvMaintainer,
                        previousSnapshot == null ? null : previousSnapshot.id(),
                        elapsedNanos(createContainerStartNanos),
                        restoreNanos,
                        createWriterNanos,
                        maintainerNanos,
                        forceSpillNanos,
                        restoreFiles.size(),
                        fileSize(restoreFiles),
                        rowCount(restoreFiles));
        logWriterInitialized(partition, bucket, writerContainer, ignorePreviousFiles);
        return writerContainer;
    }

    private void logMemoryObservation(String phase) {
        long now = System.nanoTime();
        if (lastMemoryLogNanos != 0 && now - lastMemoryLogNanos < TimeUnit.MINUTES.toNanos(1)) {
            return;
        }
        lastMemoryLogNanos = now;
        if (MEMORY_LOG.isInfoEnabled()) {
            long restoredFilesAtCreation = 0;
            for (Map<Integer, WriterContainer<T>> bucketWriters : writers.values()) {
                for (WriterContainer<T> writer : bucketWriters.values()) {
                    restoredFilesAtCreation += writer.restoredFileCount;
                }
            }
            // Runs on the writer thread: do not inspect the mutable writer maps from a sampler.
            MEMORY_LOG.info(
                    "Writer memory observation: table={}, writeInstance={}, phase={}, "
                            + "activePartitions={}, activeBucketWriters={}, "
                            + "initialRestoredFilesForActiveWriters={}",
                    tableName,
                    System.identityHashCode(this),
                    phase,
                    writers.size(),
                    writerNumber(),
                    restoredFilesAtCreation);
        }
        FileSystemWriteRestore.logCacheStats();
        MemoryDiagnostics.logJvmMemory("writer," + tableName + "," + phase);
    }

    private long writerNumber() {
        return writers.values().stream().mapToLong(Map::size).sum();
    }

    @Override
    public FileStoreWrite<T> withMetricRegistry(MetricRegistry metricRegistry) {
        this.compactionMetrics = new CompactionMetrics(metricRegistry, tableName);
        return this;
    }

    private RestoreFiles scanExistingFileMetas(BinaryRow partition, int bucket) {
        RestoreFiles restored =
                restore.restoreFiles(
                        partition,
                        bucket,
                        dbMaintainerFactory != null,
                        dvMaintainerFactory != null);
        Integer restoredTotalBuckets = restored.totalBuckets();
        int totalBuckets = numBuckets;
        if (restoredTotalBuckets != null) {
            totalBuckets = restoredTotalBuckets;
        }
        if (!ignoreNumBucketCheck && totalBuckets != numBuckets) {
            if (partitionType.getFieldCount() > 0) {
                // For partitioned tables, allow per-partition bucket counts.
                // The partition's existing bucket count takes precedence over the
                // table-level default. This supports rescale operations where different
                // partitions may have different bucket counts.
                LOG.info(
                        "Partition {} uses {} buckets (table default: {}). "
                                + "Accepting per-partition bucket count.",
                        getPartitionComputer(
                                        partitionType,
                                        PARTITION_DEFAULT_NAME.defaultValue(),
                                        legacyPartitionName)
                                .generatePartValues(partition),
                        totalBuckets,
                        numBuckets);
            } else {
                throw new RuntimeException(
                        String.format(
                                "Try to write table with a new bucket num %d, but the previous bucket num is %d. "
                                        + "Please switch to batch mode, and perform INSERT OVERWRITE to rescale current data layout first.",
                                numBuckets, totalBuckets));
            }
        }
        return restored;
    }

    private ExecutorService compactExecutor() {
        if (lazyCompactExecutor == null) {
            lazyCompactExecutor =
                    Executors.newSingleThreadScheduledExecutor(
                            new ExecutorThreadFactory(
                                    Thread.currentThread().getName() + "-compaction"));
        }
        return lazyCompactExecutor;
    }

    @VisibleForTesting
    public ExecutorService getCompactExecutor() {
        return lazyCompactExecutor;
    }

    protected void notifyNewWriter(RecordWriter<T> writer) {}

    protected abstract RecordWriter<T> createWriter(
            BinaryRow partition,
            int bucket,
            List<DataFileMeta> restoreFiles,
            long restoredMaxSeqNumber,
            @Nullable CommitIncrement restoreIncrement,
            ExecutorService compactExecutor,
            @Nullable BucketedDvMaintainer deletionVectorsMaintainer);

    // force buffer spill to avoid out of memory in batch mode
    protected void forceBufferSpill() throws Exception {}

    private void logWriterInitialized(
            BinaryRow partition,
            int bucket,
            WriterContainer<T> writerContainer,
            boolean ignoredPreviousFiles) {
        LOG.info(
                "Paimon writer initialized: table={}, partition={}, bucket={}, totalBuckets={}, "
                        + "baseSnapshotId={}, ignoredPreviousFiles={}, restoredFiles={}, restoredBytes={}, "
                        + "restoredRows={}, initMs={}, restoreMs={}, createWriterMs={}, "
                        + "maintainerMs={}, forceSpillMs={}",
                tableName,
                readablePartition(partition),
                bucket,
                writerContainer.totalBuckets,
                writerContainer.baseSnapshotId,
                ignoredPreviousFiles,
                writerContainer.restoredFileCount,
                writerContainer.restoredFileBytes,
                writerContainer.restoredRowCount,
                toMillis(writerContainer.createContainerNanos),
                toMillis(writerContainer.restoreNanos),
                toMillis(writerContainer.createWriterNanos),
                toMillis(writerContainer.maintainerNanos),
                toMillis(writerContainer.forceSpillNanos));
    }

    private void logWriterBucketStats(
            String stage,
            BinaryRow partition,
            int bucket,
            WriterContainer<T> writerContainer,
            long stageNanos,
            DataIncrement newFilesIncrement,
            CompactIncrement compactIncrement,
            boolean waitCompaction,
            long commitIdentifier,
            boolean emptyCommit) {
        LOG.warn(
                "Paimon writer bucket stats: stage={}, table={}, partition={}, bucket={}, "
                        + "totalBuckets={}, baseSnapshotId={}, commitIdentifier={}, waitCompaction={}, "
                        + "emptyCommit={}, recordsWritten={}, writeMs={}, avgWriteMicros={}, "
                        + "maxWriteMs={}, compactCalls={}, compactMs={}, prepareCommitCalls={}, "
                        + "prepareCommitMs={}, lastPrepareCommitMs={}, dynamicBucketNotifyMs={}, "
                        + "initMs={}, restoreMs={}, createWriterMs={}, maintainerMs={}, forceSpillMs={}, "
                        + "restoredFiles={}, restoredBytes={}, restoredRows={}, newFiles={}, newBytes={}, "
                        + "newRows={}, deletedFiles={}, deletedBytes={}, compactBeforeFiles={}, "
                        + "compactBeforeBytes={}, compactAfterFiles={}, compactAfterBytes={}, "
                        + "changelogFiles={}, changelogBytes={}",
                stage,
                tableName,
                readablePartition(partition),
                bucket,
                writerContainer.totalBuckets,
                writerContainer.baseSnapshotId,
                commitIdentifier,
                waitCompaction,
                emptyCommit,
                writerContainer.recordsWritten,
                toMillis(writerContainer.writeNanos),
                writerContainer.recordsWritten == 0
                        ? 0
                        : writerContainer.writeNanos / writerContainer.recordsWritten / 1_000,
                toMillis(writerContainer.maxWriteNanos),
                writerContainer.compactCalls,
                toMillis(writerContainer.compactNanos),
                writerContainer.prepareCommitCalls,
                toMillis(writerContainer.prepareCommitNanos),
                toMillis(stageNanos),
                toMillis(writerContainer.dynamicBucketNotifyNanos),
                toMillis(writerContainer.createContainerNanos),
                toMillis(writerContainer.restoreNanos),
                toMillis(writerContainer.createWriterNanos),
                toMillis(writerContainer.maintainerNanos),
                toMillis(writerContainer.forceSpillNanos),
                writerContainer.restoredFileCount,
                writerContainer.restoredFileBytes,
                writerContainer.restoredRowCount,
                newFilesIncrement.newFiles().size(),
                fileSize(newFilesIncrement.newFiles()),
                rowCount(newFilesIncrement.newFiles()),
                newFilesIncrement.deletedFiles().size(),
                fileSize(newFilesIncrement.deletedFiles()),
                compactIncrement.compactBefore().size(),
                fileSize(compactIncrement.compactBefore()),
                compactIncrement.compactAfter().size(),
                fileSize(compactIncrement.compactAfter()),
                newFilesIncrement.changelogFiles().size()
                        + compactIncrement.changelogFiles().size(),
                fileSize(newFilesIncrement.changelogFiles())
                        + fileSize(compactIncrement.changelogFiles()));
    }

    protected String readablePartition(BinaryRow partition) {
        if (partitionType.getFieldCount() == 0) {
            return "<unpartitioned>";
        }
        return getPartitionComputer(
                        partitionType, PARTITION_DEFAULT_NAME.defaultValue(), legacyPartitionName)
                .generatePartValues(partition)
                .toString();
    }

    private static long elapsedNanos(long startNanos) {
        return System.nanoTime() - startNanos;
    }

    private static long toMillis(long nanos) {
        return nanos / 1_000_000;
    }

    private static long fileSize(List<DataFileMeta> files) {
        long fileSize = 0L;
        for (DataFileMeta file : files) {
            fileSize += file.fileSize();
        }
        return fileSize;
    }

    private static long rowCount(List<DataFileMeta> files) {
        long rowCount = 0L;
        for (DataFileMeta file : files) {
            rowCount += file.rowCount();
        }
        return rowCount;
    }

    /**
     * {@link RecordWriter} with the snapshot id it is created upon and the identifier of its last
     * modified commit.
     */
    @VisibleForTesting
    public static class WriterContainer<T> {
        public final RecordWriter<T> writer;
        public final int totalBuckets;
        @Nullable public final DynamicBucketIndexMaintainer dynamicBucketMaintainer;
        @Nullable public final BucketedDvMaintainer deletionVectorsMaintainer;
        protected final long baseSnapshotId;
        protected long lastModifiedCommitIdentifier;
        private final long createContainerNanos;
        private final long restoreNanos;
        private final long createWriterNanos;
        private final long maintainerNanos;
        private final long forceSpillNanos;
        private final int restoredFileCount;
        private final long restoredFileBytes;
        private final long restoredRowCount;
        private long recordsWritten;
        private long writeNanos;
        private long maxWriteNanos;
        private long compactCalls;
        private long compactNanos;
        private long prepareCommitCalls;
        private long prepareCommitNanos;
        private long dynamicBucketNotifyNanos;

        protected WriterContainer(
                RecordWriter<T> writer,
                int totalBuckets,
                @Nullable DynamicBucketIndexMaintainer dynamicBucketMaintainer,
                @Nullable BucketedDvMaintainer deletionVectorsMaintainer,
                Long baseSnapshotId,
                long createContainerNanos,
                long restoreNanos,
                long createWriterNanos,
                long maintainerNanos,
                long forceSpillNanos,
                int restoredFileCount,
                long restoredFileBytes,
                long restoredRowCount) {
            this.writer = writer;
            this.totalBuckets = totalBuckets;
            this.dynamicBucketMaintainer = dynamicBucketMaintainer;
            this.deletionVectorsMaintainer = deletionVectorsMaintainer;
            this.baseSnapshotId =
                    baseSnapshotId == null ? Snapshot.FIRST_SNAPSHOT_ID - 1 : baseSnapshotId;
            this.lastModifiedCommitIdentifier = Long.MIN_VALUE;
            this.createContainerNanos = createContainerNanos;
            this.restoreNanos = restoreNanos;
            this.createWriterNanos = createWriterNanos;
            this.maintainerNanos = maintainerNanos;
            this.forceSpillNanos = forceSpillNanos;
            this.restoredFileCount = restoredFileCount;
            this.restoredFileBytes = restoredFileBytes;
            this.restoredRowCount = restoredRowCount;
        }

        private void recordWrite(long writeNanos) {
            recordsWritten++;
            this.writeNanos += writeNanos;
            this.maxWriteNanos = Math.max(this.maxWriteNanos, writeNanos);
        }

        private void recordCompact(long compactNanos) {
            compactCalls++;
            this.compactNanos += compactNanos;
        }

        private void recordPrepareCommit(long prepareCommitNanos) {
            prepareCommitCalls++;
            this.prepareCommitNanos += prepareCommitNanos;
        }

        private void recordDynamicBucketNotify(long notifyNanos) {
            dynamicBucketNotifyNanos += notifyNanos;
        }
    }

    @VisibleForTesting
    public Map<BinaryRow, Map<Integer, WriterContainer<T>>> writers() {
        return writers;
    }

    @VisibleForTesting
    public CompactionMetrics compactionMetrics() {
        return compactionMetrics;
    }
}

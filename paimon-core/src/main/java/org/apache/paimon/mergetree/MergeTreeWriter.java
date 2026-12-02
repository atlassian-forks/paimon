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

package org.apache.paimon.mergetree;

import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.KeyValue;
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.compact.CompactDeletionFile;
import org.apache.paimon.compact.CompactManager;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.KeyValueFileWriterFactory;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.MemoryOwner;
import org.apache.paimon.memory.MemorySegmentPool;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CommitIncrement;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.IoWaitObserver;
import org.apache.paimon.utils.RecordWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.stream.Collectors;

/** A {@link RecordWriter} to write records and generate {@link CompactIncrement}. */
public class MergeTreeWriter implements RecordWriter<KeyValue>, MemoryOwner {

    private static final Logger LOG = LoggerFactory.getLogger(MergeTreeWriter.class);

    private final boolean writeBufferSpillable;
    private final MemorySize maxDiskSize;
    private final int sortMaxFan;
    private final CompressOptions sortCompression;
    private final IOManager ioManager;

    private final RowType keyType;
    private final RowType valueType;
    private final CompactManager compactManager;
    private final Comparator<InternalRow> keyComparator;
    private final MergeFunction<KeyValue> mergeFunction;
    private final KeyValueFileWriterFactory writerFactory;
    private final boolean commitForceCompact;
    private final ChangelogProducer changelogProducer;
    @Nullable private final FieldsComparator userDefinedSeqComparator;
    private final String writerLogContext;

    private long recordsWritten;
    private long putNanos;
    private long flushCalls;
    private long flushTriggeredByWriteCalls;
    private long flushTriggeredByMemoryCalls;
    private long flushTriggeredByCompactCalls;
    private long flushTriggeredByPrepareCommitCalls;
    private long flushNanos;
    private long maxFlushNanos;
    private long flushRecords;
    private long maxFlushRecords;
    private long forEachNanos;
    private long clearNanos;
    private long changelogCloseNanos;
    private long dataCloseNanos;
    private long collectResultsNanos;
    private long syncLatestCompactionNanos;
    private long triggerCompactionNanos;
    private long prepareCommitCalls;
    private long prepareCommitNanos;

    private final LinkedHashSet<DataFileMeta> newFiles;
    private final LinkedHashSet<DataFileMeta> deletedFiles;
    private final LinkedHashSet<DataFileMeta> newFilesChangelog;
    private final LinkedHashMap<String, DataFileMeta> compactBefore;
    private final LinkedHashSet<DataFileMeta> compactAfter;
    private final LinkedHashSet<DataFileMeta> compactChangelog;

    @Nullable private CompactDeletionFile compactDeletionFile;

    private long newSequenceNumber;
    private WriteBuffer writeBuffer;
    private String writeBufferType = "<not-initialized>";

    public MergeTreeWriter(
            boolean writeBufferSpillable,
            MemorySize maxDiskSize,
            int sortMaxFan,
            CompressOptions sortCompression,
            IOManager ioManager,
            CompactManager compactManager,
            long maxSequenceNumber,
            Comparator<InternalRow> keyComparator,
            MergeFunction<KeyValue> mergeFunction,
            KeyValueFileWriterFactory writerFactory,
            boolean commitForceCompact,
            ChangelogProducer changelogProducer,
            @Nullable CommitIncrement increment,
            @Nullable FieldsComparator userDefinedSeqComparator,
            String writerLogContext) {
        this.writeBufferSpillable = writeBufferSpillable;
        this.maxDiskSize = maxDiskSize;
        this.sortMaxFan = sortMaxFan;
        this.sortCompression = sortCompression;
        this.ioManager = ioManager;
        this.keyType = writerFactory.keyType();
        this.valueType = writerFactory.valueType();
        this.compactManager = compactManager;
        this.newSequenceNumber = maxSequenceNumber + 1;
        this.keyComparator = keyComparator;
        this.mergeFunction = mergeFunction;
        this.writerFactory = writerFactory;
        this.commitForceCompact = commitForceCompact;
        this.changelogProducer = changelogProducer;
        this.userDefinedSeqComparator = userDefinedSeqComparator;
        this.writerLogContext = writerLogContext;

        this.newFiles = new LinkedHashSet<>();
        this.deletedFiles = new LinkedHashSet<>();
        this.newFilesChangelog = new LinkedHashSet<>();
        this.compactBefore = new LinkedHashMap<>();
        this.compactAfter = new LinkedHashSet<>();
        this.compactChangelog = new LinkedHashSet<>();
        if (increment != null) {
            newFiles.addAll(increment.newFilesIncrement().newFiles());
            deletedFiles.addAll(increment.newFilesIncrement().deletedFiles());
            newFilesChangelog.addAll(increment.newFilesIncrement().changelogFiles());
            increment
                    .compactIncrement()
                    .compactBefore()
                    .forEach(f -> compactBefore.put(f.fileName(), f));
            compactAfter.addAll(increment.compactIncrement().compactAfter());
            compactChangelog.addAll(increment.compactIncrement().changelogFiles());
            updateCompactDeletionFile(increment.compactDeletionFile());
        }
    }

    private long newSequenceNumber() {
        return newSequenceNumber++;
    }

    @VisibleForTesting
    public CompactManager compactManager() {
        return compactManager;
    }

    @Override
    public void setMemoryPool(MemorySegmentPool memoryPool) {
        SortBufferWriteBuffer sortBufferWriteBuffer =
                new SortBufferWriteBuffer(
                        keyType,
                        valueType,
                        userDefinedSeqComparator,
                        memoryPool,
                        writeBufferSpillable,
                        maxDiskSize,
                        sortMaxFan,
                        sortCompression,
                        ioManager);
        this.writeBuffer = sortBufferWriteBuffer;
        this.writeBufferType = sortBufferWriteBuffer.bufferType();
        LOG.info(
                "Paimon merge tree writer buffer initialized: {}, writeBufferType={}, "
                        + "writeBufferSpillable={}, ioManagerConfigured={}, maxDiskSize={}, "
                        + "sortMaxFan={}, sortCompression={}",
                writerLogContext,
                writeBufferType,
                writeBufferSpillable,
                ioManager != null,
                maxDiskSize,
                sortMaxFan,
                sortCompression);
    }

    @Override
    public void write(KeyValue kv) throws Exception {
        long sequenceNumber = newSequenceNumber();
        long putStartNanos = System.nanoTime();
        boolean success = writeBuffer.put(sequenceNumber, kv.valueKind(), kv.key(), kv.value());
        putNanos += elapsedNanos(putStartNanos);
        if (!success) {
            flushTriggeredByWriteCalls++;
            flushWriteBuffer(false, false);
            putStartNanos = System.nanoTime();
            success = writeBuffer.put(sequenceNumber, kv.valueKind(), kv.key(), kv.value());
            putNanos += elapsedNanos(putStartNanos);
            if (!success) {
                throw new RuntimeException("Mem table is too small to hold a single element.");
            }
        }
        recordsWritten++;
    }

    @Override
    public void compact(boolean fullCompaction) throws Exception {
        flushTriggeredByCompactCalls++;
        flushWriteBuffer(true, fullCompaction);
    }

    @Override
    public void addNewFiles(List<DataFileMeta> files) {
        files.forEach(compactManager::addNewFile);
    }

    @Override
    public Collection<DataFileMeta> dataFiles() {
        return compactManager.allFiles();
    }

    @Override
    public long maxSequenceNumber() {
        return newSequenceNumber - 1;
    }

    @Override
    public long memoryOccupancy() {
        return writeBuffer.memoryOccupancy();
    }

    @Override
    public void flushMemory() throws Exception {
        boolean success = writeBuffer.flushMemory();
        if (!success) {
            flushTriggeredByMemoryCalls++;
            flushWriteBuffer(false, false);
        }
    }

    private void flushWriteBuffer(boolean waitForLatestCompaction, boolean forcedFullCompaction)
            throws Exception {
        startFlush(waitForLatestCompaction, forcedFullCompaction, null, IoWaitObserver.NOOP)
                .finish();
    }

    /**
     * First half of a flush: turns the records in the write buffer into data files.
     *
     * <p>Writing a flush has two steps:
     *
     * <ol>
     *   <li><b>Encode</b>: convert the buffered records into file bytes. This is CPU work and
     *       always runs on the calling thread, because the buffer's memory cannot be shared between
     *       threads.
     *   <li><b>Close</b>: finish the file, for example wait until the upload to S3 is complete.
     *       This is mostly waiting. It runs on the calling thread, or on {@code closeExecutor} if
     *       one is given, so that the waits of many buckets can overlap.
     * </ol>
     *
     * <p>The returned {@link PendingFlush} must be finished by the calling thread. Until then the
     * new files are not registered, so nothing is lost or committed twice.
     */
    private PendingFlush startFlush(
            boolean waitForLatestCompaction,
            boolean forcedFullCompaction,
            @Nullable Executor closeExecutor,
            IoWaitObserver ioWaitObserver)
            throws Exception {
        long flushStartNanos = System.nanoTime();
        int bufferSize = writeBuffer.size();
        RollingFileWriter<KeyValue, DataFileMeta> changelogWriter = null;
        RollingFileWriter<KeyValue, DataFileMeta> dataWriter = null;
        CompletableFuture<long[]> closeFuture = null;
        if (bufferSize > 0) {
            flushCalls++;
            flushRecords += bufferSize;
            maxFlushRecords = Math.max(maxFlushRecords, bufferSize);
            if (compactManager.shouldWaitForLatestCompaction()) {
                waitForLatestCompaction = true;
            }

            changelogWriter =
                    changelogProducer == ChangelogProducer.INPUT
                            ? writerFactory.createRollingChangelogFileWriter(0)
                            : null;
            dataWriter = writerFactory.createRollingMergeTreeFileWriter(0, FileSource.APPEND);

            boolean written = false;
            try {
                long forEachStartNanos = System.nanoTime();
                writeBuffer.forEach(
                        keyComparator,
                        mergeFunction,
                        changelogWriter == null ? null : changelogWriter::write,
                        dataWriter::write);
                forEachNanos += elapsedNanos(forEachStartNanos);
                written = true;
            } finally {
                long clearStartNanos = System.nanoTime();
                writeBuffer.clear();
                clearNanos += elapsedNanos(clearStartNanos);
                if (!written || closeExecutor == null) {
                    // Close on this thread. This also covers a failed encode, so the half-written
                    // file is cleaned up instead of staying open.
                    ioWaitObserver.waitStarted();
                    long[] closeNanos;
                    try {
                        closeNanos = closeWriters(changelogWriter, dataWriter);
                    } finally {
                        ioWaitObserver.waitEnded();
                    }
                    changelogCloseNanos += closeNanos[0];
                    dataCloseNanos += closeNanos[1];
                }
            }

            if (closeExecutor != null) {
                closeFuture = new CompletableFuture<>();
                final RollingFileWriter<KeyValue, DataFileMeta> toCloseChangelog = changelogWriter;
                final RollingFileWriter<KeyValue, DataFileMeta> toCloseData = dataWriter;
                final CompletableFuture<long[]> future = closeFuture;
                Runnable closeTask =
                        () -> {
                            try {
                                future.complete(closeWriters(toCloseChangelog, toCloseData));
                            } catch (Throwable t) {
                                future.completeExceptionally(t);
                            }
                        };
                try {
                    closeExecutor.execute(closeTask);
                } catch (RejectedExecutionException e) {
                    // The pool is shut down, so no thread can take the task. Close the files on
                    // this thread instead, so they are never left open and the data is written.
                    closeTask.run();
                } catch (Throwable t) {
                    // Any other failure, most importantly an interrupt (the task is being
                    // cancelled) while waiting for a free thread. Do not wait for I/O again here.
                    // Abort the writers instead, which closes them and deletes the partial files.
                    if (changelogWriter != null) {
                        changelogWriter.abort();
                    }
                    dataWriter.abort();
                    throw t;
                }
            }
        }
        return new PendingFlush(
                elapsedNanos(flushStartNanos),
                bufferSize > 0,
                waitForLatestCompaction,
                forcedFullCompaction,
                changelogWriter,
                dataWriter,
                closeFuture,
                ioWaitObserver);
    }

    /**
     * Closes the changelog and the data writer. The data writer is closed even if closing the
     * changelog writer fails. Returns the time spent as {changelog, data}, in nanoseconds.
     */
    private static long[] closeWriters(
            @Nullable RollingFileWriter<KeyValue, DataFileMeta> changelogWriter,
            RollingFileWriter<KeyValue, DataFileMeta> dataWriter)
            throws Exception {
        long[] nanos = new long[2];
        try {
            if (changelogWriter != null) {
                long changelogCloseStartNanos = System.nanoTime();
                changelogWriter.close();
                nanos[0] = elapsedNanos(changelogCloseStartNanos);
            }
        } finally {
            long dataCloseStartNanos = System.nanoTime();
            dataWriter.close();
            nanos[1] = elapsedNanos(dataCloseStartNanos);
        }
        return nanos;
    }

    /**
     * A flush that has been started but not finished. Its files may still be closing on another
     * thread. {@link #finish()} waits for them and only then registers them with this writer.
     */
    private class PendingFlush {

        private final long startPhaseNanos;
        private final boolean hasData;
        private final boolean waitForLatestCompaction;
        private final boolean forcedFullCompaction;
        @Nullable private final RollingFileWriter<KeyValue, DataFileMeta> changelogWriter;
        @Nullable private final RollingFileWriter<KeyValue, DataFileMeta> dataWriter;
        @Nullable private final CompletableFuture<long[]> closeFuture;
        private final IoWaitObserver ioWaitObserver;

        private PendingFlush(
                long startPhaseNanos,
                boolean hasData,
                boolean waitForLatestCompaction,
                boolean forcedFullCompaction,
                @Nullable RollingFileWriter<KeyValue, DataFileMeta> changelogWriter,
                @Nullable RollingFileWriter<KeyValue, DataFileMeta> dataWriter,
                @Nullable CompletableFuture<long[]> closeFuture,
                IoWaitObserver ioWaitObserver) {
            this.ioWaitObserver = ioWaitObserver;
            this.startPhaseNanos = startPhaseNanos;
            this.hasData = hasData;
            this.waitForLatestCompaction = waitForLatestCompaction;
            this.forcedFullCompaction = forcedFullCompaction;
            this.changelogWriter = changelogWriter;
            this.dataWriter = dataWriter;
            this.closeFuture = closeFuture;
        }

        private void finish() throws Exception {
            long finishStartNanos = System.nanoTime();
            if (hasData) {
                if (closeFuture != null) {
                    long[] closeNanos;
                    ioWaitObserver.waitStarted();
                    try {
                        closeNanos = awaitClose(closeFuture);
                    } finally {
                        ioWaitObserver.waitEnded();
                    }
                    changelogCloseNanos += closeNanos[0];
                    dataCloseNanos += closeNanos[1];
                }

                long collectResultsStartNanos = System.nanoTime();
                if (changelogWriter != null) {
                    newFilesChangelog.addAll(changelogWriter.result());
                }

                for (DataFileMeta fileMeta : dataWriter.result()) {
                    newFiles.add(fileMeta);
                    compactManager.addNewFile(fileMeta);
                }
                collectResultsNanos += elapsedNanos(collectResultsStartNanos);
            }

            long syncStartNanos = System.nanoTime();
            trySyncLatestCompaction(waitForLatestCompaction);
            syncLatestCompactionNanos += elapsedNanos(syncStartNanos);
            long triggerCompactionStartNanos = System.nanoTime();
            compactManager.triggerCompaction(forcedFullCompaction);
            triggerCompactionNanos += elapsedNanos(triggerCompactionStartNanos);
            // Only the time spent in start and in finish is counted. The time in between, while
            // other buckets were being flushed, belongs to them. Without an executor, start and
            // finish run back to back, so the result is the same as before.
            long flushNanos = startPhaseNanos + elapsedNanos(finishStartNanos);
            MergeTreeWriter.this.flushNanos += flushNanos;
            MergeTreeWriter.this.maxFlushNanos =
                    Math.max(MergeTreeWriter.this.maxFlushNanos, flushNanos);
        }
    }

    private static long[] awaitClose(CompletableFuture<long[]> closeFuture) throws Exception {
        try {
            return closeFuture.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw e;
        }
    }

    @Override
    public CommitIncrement prepareCommit(boolean waitCompaction) throws Exception {
        return beginPrepareCommit(waitCompaction, null, IoWaitObserver.NOOP).finish();
    }

    @Override
    public PendingCommit beginPrepareCommit(
            boolean waitCompaction, @Nullable Executor closeExecutor, IoWaitObserver ioWaitObserver)
            throws Exception {
        long beginStartNanos = System.nanoTime();
        flushTriggeredByPrepareCommitCalls++;
        PendingFlush flush = startFlush(waitCompaction, false, closeExecutor, ioWaitObserver);
        long beginNanos = elapsedNanos(beginStartNanos);
        return () -> finishPrepareCommit(flush, waitCompaction, beginNanos);
    }

    private CommitIncrement finishPrepareCommit(
            PendingFlush flush, boolean waitCompaction, long beginNanos) throws Exception {
        long finishStartNanos = System.nanoTime();
        flush.finish();
        if (commitForceCompact) {
            waitCompaction = true;
        }
        // Decide again whether to wait here.
        // For example, in the case of repeated failures in writing, it is possible that Level 0
        // files were successfully committed, but failed to restart during the compaction phase,
        // which may result in an increasing number of Level 0 files. This wait can avoid this
        // situation.
        if (compactManager.shouldWaitForPreparingCheckpoint()) {
            waitCompaction = true;
        }
        long syncStartNanos = System.nanoTime();
        trySyncLatestCompaction(waitCompaction);
        syncLatestCompactionNanos += elapsedNanos(syncStartNanos);
        CommitIncrement increment = drainIncrement();
        prepareCommitCalls++;
        prepareCommitNanos += beginNanos + elapsedNanos(finishStartNanos);
        logInternalStats(waitCompaction, increment);
        return increment;
    }

    @Override
    public boolean compactNotCompleted() {
        compactManager.triggerCompaction(false);
        return compactManager.compactNotCompleted();
    }

    @Override
    public void sync() throws Exception {
        trySyncLatestCompaction(true);
    }

    private void logInternalStats(boolean waitCompaction, CommitIncrement increment) {
        DataIncrement newFilesIncrement = increment.newFilesIncrement();
        CompactIncrement compactIncrement = increment.compactIncrement();
        LOG.warn(
                "Paimon merge tree writer stats: {}, writeBufferType={}, recordsWritten={}, putMs={}, "
                        + "flushCalls={}, flushByWrite={}, flushByMemory={}, flushByCompact={}, "
                        + "flushByPrepareCommit={}, flushRecords={}, maxFlushRecords={}, flushMs={}, "
                        + "maxFlushMs={}, forEachMs={}, clearMs={}, changelogCloseMs={}, "
                        + "dataCloseMs={}, collectResultsMs={}, syncLatestCompactionMs={}, "
                        + "triggerCompactionMs={}, prepareCommitCalls={}, prepareCommitMs={}, "
                        + "waitCompaction={}, newFiles={}, newBytes={}, compactBeforeFiles={}, "
                        + "compactBeforeBytes={}, compactAfterFiles={}, compactAfterBytes={}, "
                        + "changelogFiles={}, changelogBytes={}",
                writerLogContext,
                writeBufferType,
                recordsWritten,
                toMillis(putNanos),
                flushCalls,
                flushTriggeredByWriteCalls,
                flushTriggeredByMemoryCalls,
                flushTriggeredByCompactCalls,
                flushTriggeredByPrepareCommitCalls,
                flushRecords,
                maxFlushRecords,
                toMillis(flushNanos),
                toMillis(maxFlushNanos),
                toMillis(forEachNanos),
                toMillis(clearNanos),
                toMillis(changelogCloseNanos),
                toMillis(dataCloseNanos),
                toMillis(collectResultsNanos),
                toMillis(syncLatestCompactionNanos),
                toMillis(triggerCompactionNanos),
                prepareCommitCalls,
                toMillis(prepareCommitNanos),
                waitCompaction,
                newFilesIncrement.newFiles().size(),
                fileSize(newFilesIncrement.newFiles()),
                compactIncrement.compactBefore().size(),
                fileSize(compactIncrement.compactBefore()),
                compactIncrement.compactAfter().size(),
                fileSize(compactIncrement.compactAfter()),
                newFilesIncrement.changelogFiles().size()
                        + compactIncrement.changelogFiles().size(),
                fileSize(newFilesIncrement.changelogFiles())
                        + fileSize(compactIncrement.changelogFiles()));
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

    private CommitIncrement drainIncrement() {
        DataIncrement dataIncrement =
                new DataIncrement(
                        new ArrayList<>(newFiles),
                        new ArrayList<>(deletedFiles),
                        new ArrayList<>(newFilesChangelog));
        CompactIncrement compactIncrement =
                new CompactIncrement(
                        new ArrayList<>(compactBefore.values()),
                        new ArrayList<>(compactAfter),
                        new ArrayList<>(compactChangelog));
        CompactDeletionFile drainDeletionFile = compactDeletionFile;

        newFiles.clear();
        deletedFiles.clear();
        newFilesChangelog.clear();
        compactBefore.clear();
        compactAfter.clear();
        compactChangelog.clear();
        compactDeletionFile = null;

        return new CommitIncrement(dataIncrement, compactIncrement, drainDeletionFile);
    }

    private void trySyncLatestCompaction(boolean blocking) throws Exception {
        Optional<CompactResult> result = compactManager.getCompactionResult(blocking);
        result.ifPresent(this::updateCompactResult);
    }

    private void updateCompactResult(CompactResult result) {
        Set<String> afterFiles =
                result.after().stream().map(DataFileMeta::fileName).collect(Collectors.toSet());
        for (DataFileMeta file : result.before()) {
            if (compactAfter.remove(file)) {
                // This is an intermediate file (not a new data file), which is no longer needed
                // after compaction and can be deleted directly, but upgrade file is required by
                // previous snapshot and following snapshot, so we should ensure:
                // 1. This file is not the output of upgraded.
                // 2. This file is not the input of upgraded.
                if (!compactBefore.containsKey(file.fileName())
                        && !afterFiles.contains(file.fileName())) {
                    writerFactory.deleteFile(file);
                }
            } else {
                compactBefore.put(file.fileName(), file);
            }
        }
        compactAfter.addAll(result.after());
        compactChangelog.addAll(result.changelog());

        updateCompactDeletionFile(result.deletionFile());
    }

    private void updateCompactDeletionFile(@Nullable CompactDeletionFile newDeletionFile) {
        if (newDeletionFile != null) {
            compactDeletionFile =
                    compactDeletionFile == null
                            ? newDeletionFile
                            : newDeletionFile.mergeOldFile(compactDeletionFile);
        }
    }

    @Override
    public void close() throws Exception {
        // cancel compaction so that it does not block job cancelling
        compactManager.cancelCompaction();
        sync();
        compactManager.close();

        // delete temporary files
        List<DataFileMeta> delete = new ArrayList<>(newFiles);
        newFiles.clear();
        deletedFiles.clear();

        for (DataFileMeta file : newFilesChangelog) {
            writerFactory.deleteFile(file);
        }
        newFilesChangelog.clear();

        for (DataFileMeta file : compactAfter) {
            // upgrade file is required by previous snapshot, so we should ensure that this file is
            // not the output of upgraded.
            if (!compactBefore.containsKey(file.fileName())) {
                delete.add(file);
            }
        }

        compactAfter.clear();

        for (DataFileMeta file : compactChangelog) {
            writerFactory.deleteFile(file);
        }
        compactChangelog.clear();

        for (DataFileMeta file : delete) {
            writerFactory.deleteFile(file);
        }

        if (compactDeletionFile != null) {
            compactDeletionFile.clean();
        }
    }
}

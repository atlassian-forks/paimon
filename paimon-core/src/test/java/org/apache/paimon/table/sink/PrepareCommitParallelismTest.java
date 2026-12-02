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
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IoWaitObserver;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CoreOptions#WRITE_PREPARE_COMMIT_PARALLELISM}. */
public class PrepareCommitParallelismTest {

    private static final RowType ROW_TYPE =
            RowType.of(
                    new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()},
                    new String[] {"pt", "k", "v"});

    private static final int NUM_PARTITIONS = 3;
    private static final int NUM_BUCKETS = 8;
    private static final int NUM_KEYS = 200;

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testSameCommitMessagesAsSequential() throws Exception {
        List<String> sequential = writeAndDescribe("sequential", 1, new SlowCloseFileIO(0, -1));
        List<String> parallel = writeAndDescribe("parallel", 4, new SlowCloseFileIO(0, -1));

        assertThat(sequential).isNotEmpty();
        assertThat(parallel).isEqualTo(sequential);
    }

    @Test
    public void testClosesOverlapButStayBounded() throws Exception {
        int parallelism = 3;
        SlowCloseFileIO fileIO = new SlowCloseFileIO(30, -1);

        List<String> messages = writeAndDescribe("bounded", parallelism, fileIO);

        assertThat(messages).hasSize(NUM_PARTITIONS * NUM_BUCKETS);
        assertThat(fileIO.maxConcurrentCloses.get())
                .isGreaterThan(1)
                .isLessThanOrEqualTo(parallelism);
    }

    @Test
    public void testSequentialByDefault() throws Exception {
        SlowCloseFileIO fileIO = new SlowCloseFileIO(5, -1);

        writeAndDescribe("default", 1, fileIO);

        assertThat(fileIO.maxConcurrentCloses.get()).isEqualTo(1);
    }

    @Test
    public void testSequentialCloseWaitIsObserved() throws Exception {
        RecordingObserver observer = new RecordingObserver();

        List<String> messages =
                writeAndDescribe("observed-sequential", 1, new SlowCloseFileIO(5, -1), observer);

        // one wait per written file, all on the thread that drives the writer
        assertThat(observer.started).hasSize(messages.size());
        assertThat(observer.ended).hasSize(messages.size());
        assertThat(observer.wrongThreadCalls).isEmpty();
        assertThat(observer.depthViolations.get()).isEqualTo(0);
    }

    @Test
    public void testParallelCloseWaitIsObservedOnCallerThread() throws Exception {
        RecordingObserver observer = new RecordingObserver();

        writeAndDescribe("observed-parallel", 3, new SlowCloseFileIO(20, -1), observer);

        assertThat(observer.started).isNotEmpty();
        assertThat(observer.ended).hasSameSizeAs(observer.started);
        // the pool threads never report, only the thread that drives the writer does
        assertThat(observer.wrongThreadCalls).isEmpty();
        assertThat(observer.depthViolations.get()).isEqualTo(0);
    }

    @Test
    public void testObservedWaitEndsWhenCloseFails() throws Exception {
        RecordingObserver observer = new RecordingObserver();
        SlowCloseFileIO fileIO = new SlowCloseFileIO(5, 5);
        FileStoreTable table = createTable("observed-failing", 3, fileIO);
        TableWriteImpl<?> write =
                table.newWrite(UUID.randomUUID().toString()).withIoWaitObserver(observer);
        writeRecords(write);

        assertThatThrownBy(() -> write.prepareCommit(false, 0))
                .hasRootCauseMessage("injected close failure");
        write.close();

        assertThat(observer.ended).hasSameSizeAs(observer.started);
        assertThat(observer.depthViolations.get()).isEqualTo(0);
    }

    @Test
    public void testFailedCloseFailsPrepareCommit() throws Exception {
        // the 5th file that is closed fails
        SlowCloseFileIO fileIO = new SlowCloseFileIO(5, 5);
        FileStoreTable table = createTable("failing", 4, fileIO);
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);

        assertThatThrownBy(() -> write.prepareCommit(false, 0))
                .hasRootCauseMessage("injected close failure");

        // closing the writer after a failure must not hang or throw
        write.close();
    }

    @Test
    public void testCancelWhileWaitingForFreeCloseThread() throws Exception {
        // Every close hangs, like an S3 upload that never returns, and ignores interrupts.
        CountDownLatch release = new CountDownLatch(1);
        SlowCloseFileIO fileIO = new SlowCloseFileIO(0, -1, release);
        int parallelism = 2;
        FileStoreTable table = createTable("cancel", parallelism, fileIO);
        TableWriteImpl<?> write = table.newWrite(UUID.randomUUID().toString());
        writeRecords(write);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                write.prepareCommit(false, 0);
                            } catch (Throwable t) {
                                failure.set(t);
                            }
                        },
                        "prepare-commit-caller");
        caller.start();
        try {
            // All close threads are stuck and the caller waits for a free one.
            waitUntil(
                    () ->
                            fileIO.blockedCloses.get() == parallelism
                                    && caller.getState() == Thread.State.WAITING);

            // Cancel the task. The caller must leave although the closes are still stuck.
            caller.interrupt();
            caller.join(30_000);

            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).hasStackTraceContaining("Interrupted while waiting");
        } finally {
            release.countDown();
        }
        write.close();
    }

    @Test
    public void testWritersWithoutDetailedReportingReportWholeCommitAsWait() throws Exception {
        // An append-only writer cannot tell its I/O wait apart, so each of its commit
        // preparations is reported as one wait. Otherwise the file-close-only mode would count
        // all of its waiting as busy time.
        RecordingObserver observer = new RecordingObserver();
        FileStoreTable table = createAppendOnlyTable("append-only", new SlowCloseFileIO(5, -1));
        TableWriteImpl<?> write =
                table.newWrite(UUID.randomUUID().toString()).withIoWaitObserver(observer);
        writeRecords(write);

        List<CommitMessage> messages = write.prepareCommit(false, 0);
        write.close();

        assertThat(messages).hasSize(NUM_PARTITIONS * NUM_BUCKETS);
        assertThat(observer.started).hasSameSizeAs(messages);
        assertThat(observer.ended).hasSameSizeAs(messages);
        assertThat(observer.wrongThreadCalls).isEmpty();
        assertThat(observer.depthViolations.get()).isEqualTo(0);
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    private List<String> writeAndDescribe(String name, int parallelism, SlowCloseFileIO fileIO)
            throws Exception {
        return writeAndDescribe(name, parallelism, fileIO, IoWaitObserver.NOOP);
    }

    private List<String> writeAndDescribe(
            String name, int parallelism, SlowCloseFileIO fileIO, IoWaitObserver observer)
            throws Exception {
        FileStoreTable table = createTable(name, parallelism, fileIO);
        TableWriteImpl<?> write =
                table.newWrite(UUID.randomUUID().toString()).withIoWaitObserver(observer);
        writeRecords(write);
        List<CommitMessage> messages = write.prepareCommit(false, 0);

        // messages are compared in the order they are returned
        List<String> described = new ArrayList<>();
        for (CommitMessage message : messages) {
            CommitMessageImpl impl = (CommitMessageImpl) message;
            long rows =
                    impl.newFilesIncrement().newFiles().stream().mapToLong(f -> f.rowCount()).sum();
            described.add(
                    impl.partition().getInt(0)
                            + "/"
                            + impl.bucket()
                            + "/files="
                            + impl.newFilesIncrement().newFiles().size()
                            + "/rows="
                            + rows);
        }

        // the data is committed and complete
        table.newCommit("user").commit(0, messages);
        long total = 0;
        for (CommitMessage message : messages) {
            total +=
                    ((CommitMessageImpl) message)
                            .newFilesIncrement().newFiles().stream()
                                    .mapToLong(f -> f.rowCount())
                                    .sum();
        }
        assertThat(total).isEqualTo((long) NUM_PARTITIONS * NUM_KEYS);

        // No data loss: read every row back from the committed table. It must be exactly the
        // rows that were written, none missing and none twice.
        assertThat(readAllRows(table)).containsExactlyInAnyOrderElementsOf(expectedRows());

        write.close();
        return described;
    }

    private static List<String> expectedRows() {
        List<String> rows = new ArrayList<>();
        for (int pt = 0; pt < NUM_PARTITIONS; pt++) {
            for (int k = 0; k < NUM_KEYS; k++) {
                rows.add(pt + "," + k + "," + k);
            }
        }
        return rows;
    }

    private static List<String> readAllRows(FileStoreTable table) throws Exception {
        List<String> rows = new ArrayList<>();
        ReadBuilder readBuilder = table.newReadBuilder();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> rows.add(row.getInt(0) + "," + row.getInt(1) + "," + row.getLong(2)));
        }
        return rows;
    }

    private void writeRecords(TableWriteImpl<?> write) throws Exception {
        for (int pt = 0; pt < NUM_PARTITIONS; pt++) {
            for (int k = 0; k < NUM_KEYS; k++) {
                write.write(GenericRow.of(pt, k, (long) k));
            }
        }
    }

    private FileStoreTable createAppendOnlyTable(String name, LocalFileIO fileIO) throws Exception {
        Path tablePath = new Path(tempDir.toString(), name);
        Options conf = new Options();
        conf.set(CoreOptions.BUCKET, NUM_BUCKETS);
        conf.set(CoreOptions.BUCKET_KEY, "k");
        conf.set(CoreOptions.WRITE_ONLY, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new SchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                ROW_TYPE.getFields(),
                                Collections.singletonList("pt"),
                                Collections.emptyList(),
                                conf.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
    }

    private FileStoreTable createTable(String name, int parallelism, LocalFileIO fileIO)
            throws Exception {
        Path tablePath = new Path(tempDir.toString(), name);
        Options conf = new Options();
        conf.set(CoreOptions.BUCKET, NUM_BUCKETS);
        conf.set(CoreOptions.WRITE_PREPARE_COMMIT_PARALLELISM, parallelism);
        conf.set(CoreOptions.WRITE_ONLY, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new SchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                ROW_TYPE.getFields(),
                                Collections.singletonList("pt"),
                                Arrays.asList("pt", "k"),
                                conf.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, tablePath, tableSchema);
    }

    /** Records the waits and checks they come from one thread and never nest. */
    private static class RecordingObserver implements IoWaitObserver {

        private final Thread owner = Thread.currentThread();
        private final List<Long> started = new CopyOnWriteArrayList<>();
        private final List<Long> ended = new CopyOnWriteArrayList<>();
        private final List<String> wrongThreadCalls = new CopyOnWriteArrayList<>();
        private final AtomicInteger depthViolations = new AtomicInteger();
        private int depth;

        @Override
        public void waitStarted() {
            checkThread();
            if (++depth != 1) {
                depthViolations.incrementAndGet();
            }
            started.add(System.nanoTime());
        }

        @Override
        public void waitEnded() {
            checkThread();
            if (--depth != 0) {
                depthViolations.incrementAndGet();
            }
            ended.add(System.nanoTime());
        }

        private void checkThread() {
            if (Thread.currentThread() != owner) {
                wrongThreadCalls.add(Thread.currentThread().getName());
            }
        }
    }

    /** A {@link LocalFileIO} whose data file output streams are slow to close. */
    private static class SlowCloseFileIO extends LocalFileIO {

        private final long closeMillis;
        private final int failOnClose;

        private final AtomicInteger closeCount = new AtomicInteger();
        private final AtomicInteger concurrentCloses = new AtomicInteger();
        private final AtomicInteger maxConcurrentCloses = new AtomicInteger();

        // While set, every close hangs until it is released and ignores interrupts.
        @Nullable private final CountDownLatch blockClose;
        private final AtomicInteger blockedCloses = new AtomicInteger();

        private SlowCloseFileIO(long closeMillis, int failOnClose) {
            this(closeMillis, failOnClose, null);
        }

        private SlowCloseFileIO(
                long closeMillis, int failOnClose, @Nullable CountDownLatch blockClose) {
            this.closeMillis = closeMillis;
            this.failOnClose = failOnClose;
            this.blockClose = blockClose;
        }

        private void blockUntilReleased() {
            if (blockClose == null) {
                return;
            }
            blockedCloses.incrementAndGet();
            boolean interrupted = false;
            while (true) {
                try {
                    blockClose.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                throws IOException {
            PositionOutputStream delegate = super.newOutputStream(path, overwrite);
            if (!path.getName().startsWith("data-")) {
                return delegate;
            }
            return new PositionOutputStream() {
                @Override
                public long getPos() throws IOException {
                    return delegate.getPos();
                }

                @Override
                public void write(int b) throws IOException {
                    delegate.write(b);
                }

                @Override
                public void write(byte[] b) throws IOException {
                    delegate.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    delegate.write(b, off, len);
                }

                @Override
                public void flush() throws IOException {
                    delegate.flush();
                }

                @Override
                public void close() throws IOException {
                    int now = concurrentCloses.incrementAndGet();
                    maxConcurrentCloses.accumulateAndGet(now, Math::max);
                    try {
                        blockUntilReleased();
                        if (closeMillis > 0) {
                            Thread.sleep(closeMillis);
                        }
                        if (closeCount.incrementAndGet() == failOnClose) {
                            delegate.close();
                            throw new IOException("injected close failure");
                        }
                        delegate.close();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    } finally {
                        concurrentCloses.decrementAndGet();
                    }
                }
            };
        }
    }
}

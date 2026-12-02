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

import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.IoWaitObserver;

import org.apache.flink.runtime.metrics.TimerGauge;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests that {@link PrepareCommitOperator} reports the checkpoint flush as idle time. */
public class PrepareCommitOperatorIdleTimeTest {

    private static final long FLUSH_MILLIS = 100;

    @Test
    public void testFlushCountedAsIdleWhenEnabled() throws Exception {
        try (Harness h = new Harness(true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);

            h.harness.prepareSnapshotPreBarrier(1L);

            assertThat(h.operator().timerRunningDuringFlush).isTrue();
            assertThat(idle.isMeasuring()).isFalse();
            // allow a little clock granularity slack
            assertThat(idle.getAccumulatedCount()).isGreaterThanOrEqualTo(FLUSH_MILLIS - 20);
        }
    }

    @Test
    public void testIdleTimerUntouchedWhenDisabled() throws Exception {
        try (Harness h = new Harness(false, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();

            h.harness.prepareSnapshotPreBarrier(1L);

            assertThat(h.operator().timerRunningDuringFlush).isFalse();
            assertThat(idle.isMeasuring()).isFalse();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);
        }
    }

    @Test
    public void testIdleTimerStoppedWhenFlushThrows() throws Exception {
        try (Harness h = new Harness(true, FlushAction.THROW)) {
            TimerGauge idle = h.idleTimer();

            assertThatThrownBy(() -> h.harness.prepareSnapshotPreBarrier(1L))
                    .isInstanceOf(IOException.class)
                    .hasMessage("flush failed");

            assertThat(h.operator().timerRunningDuringFlush).isTrue();
            assertThat(idle.isMeasuring()).isFalse();
        }
    }

    @Test
    public void testAlreadyRunningIdleTimerIsNotStopped() throws Exception {
        try (Harness h = new Harness(true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            // Simulate the (not expected) case that the mailbox's own idle measurement is active
            // when the flush starts: the operator must not end a measurement it did not start.
            idle.markStart();

            h.harness.prepareSnapshotPreBarrier(1L);

            assertThat(idle.isMeasuring()).isTrue();
            idle.markEnd();
        }
    }

    @Test
    public void testEndInputFlushCountedAsIdleWhenEnabled() throws Exception {
        try (Harness h = new Harness(true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();

            h.harness.endInput();

            assertThat(h.operator().timerRunningDuringFlush).isTrue();
            assertThat(idle.isMeasuring()).isFalse();
            assertThat(idle.getAccumulatedCount()).isGreaterThanOrEqualTo(FLUSH_MILLIS - 20);
        }
    }

    @Test
    public void testFileCloseOnlyDoesNotWrapWholeFlush() throws Exception {
        try (Harness h = new Harness(true, true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();

            h.harness.prepareSnapshotPreBarrier(1L);

            assertThat(h.operator().timerRunningDuringFlush).isFalse();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);
        }
    }

    @Test
    public void testFileCloseOnlyObserverReportsOnlyTheWait() throws Exception {
        try (Harness h = new Harness(true, true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            IoWaitObserver observer = h.operator().ioWaitObserver();

            observer.waitStarted();
            assertThat(idle.isMeasuring()).isTrue();
            Thread.sleep(FLUSH_MILLIS);
            observer.waitEnded();

            assertThat(idle.isMeasuring()).isFalse();
            assertThat(idle.getAccumulatedCount()).isGreaterThanOrEqualTo(FLUSH_MILLIS - 20);
        }
    }

    @Test
    public void testFileCloseOnlyObserverDoesNotStopAForeignMeasurement() throws Exception {
        try (Harness h = new Harness(true, true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            IoWaitObserver observer = h.operator().ioWaitObserver();
            idle.markStart();

            observer.waitStarted();
            observer.waitEnded();

            assertThat(idle.isMeasuring()).isTrue();
            idle.markEnd();
        }
    }

    @Test
    public void testObserverDoesNothingWithoutFileCloseOnly() throws Exception {
        try (Harness h = new Harness(true, false, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            IoWaitObserver observer = h.operator().ioWaitObserver();

            observer.waitStarted();

            assertThat(idle.isMeasuring()).isFalse();
            observer.waitEnded();
        }
    }

    @Test
    public void testFileCloseOnlyWorksWithoutTheWholeFlushOption() throws Exception {
        try (Harness h = new Harness(false, true, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            IoWaitObserver observer = h.operator().ioWaitObserver();

            // the whole flush is not idle ...
            h.harness.prepareSnapshotPreBarrier(1L);
            assertThat(h.operator().timerRunningDuringFlush).isFalse();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);

            // ... only the reported wait is
            observer.waitStarted();
            assertThat(idle.isMeasuring()).isTrue();
            Thread.sleep(FLUSH_MILLIS);
            observer.waitEnded();
            assertThat(idle.isMeasuring()).isFalse();
            assertThat(idle.getAccumulatedCount()).isGreaterThanOrEqualTo(FLUSH_MILLIS - 20);
        }
    }

    @Test
    public void testNothingIsIdleWhenBothOptionsAreOff() throws Exception {
        try (Harness h = new Harness(false, false, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();
            IoWaitObserver observer = h.operator().ioWaitObserver();

            h.harness.prepareSnapshotPreBarrier(1L);
            observer.waitStarted();
            observer.waitEnded();

            assertThat(h.operator().timerRunningDuringFlush).isFalse();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);
        }
    }

    @Test
    public void testOperatorWithoutObserverSupportKeepsWholeFlushIdle() throws Exception {
        // like StoreCompactOperator: with file-close-only the flush must still be reported idle,
        // otherwise all of its I/O wait would count as busy
        for (boolean wholeFlushOption : new boolean[] {true, false}) {
            try (Harness h = new Harness(wholeFlushOption, true, false, FlushAction.SLEEP)) {
                TimerGauge idle = h.idleTimer();

                h.harness.prepareSnapshotPreBarrier(1L);

                assertThat(h.operator().timerRunningDuringFlush).isTrue();
                assertThat(idle.getAccumulatedCount()).isGreaterThanOrEqualTo(FLUSH_MILLIS - 20);

                // and nothing is reported twice by an observer
                IoWaitObserver observer = h.operator().ioWaitObserver();
                observer.waitStarted();
                assertThat(idle.isMeasuring()).isFalse();
                observer.waitEnded();
            }
        }
    }

    @Test
    public void testOperatorWithoutObserverSupportIsBusyByDefault() throws Exception {
        try (Harness h = new Harness(false, false, false, FlushAction.SLEEP)) {
            TimerGauge idle = h.idleTimer();

            h.harness.prepareSnapshotPreBarrier(1L);

            assertThat(h.operator().timerRunningDuringFlush).isFalse();
            assertThat(idle.getAccumulatedCount()).isEqualTo(0);
        }
    }

    private enum FlushAction {
        SLEEP,
        THROW
    }

    /** Operator whose {@code prepareCommit} blocks (like an S3 flush) or fails. */
    private static class BlockingFlushOperator extends PrepareCommitOperator<String, String> {

        private final FlushAction action;
        private final boolean supportsObserver;
        volatile boolean timerRunningDuringFlush;

        BlockingFlushOperator(
                StreamOperatorParameters<String> parameters,
                Options options,
                FlushAction action,
                boolean supportsObserver) {
            super(parameters, options);
            this.action = action;
            this.supportsObserver = supportsObserver;
        }

        @Override
        protected boolean supportsIoWaitObserver() {
            return supportsObserver;
        }

        @Override
        protected List<String> prepareCommit(boolean waitCompaction, long checkpointId)
                throws IOException {
            timerRunningDuringFlush =
                    getContainingTask()
                            .getEnvironment()
                            .getMetricGroup()
                            .getIOMetricGroup()
                            .getIdleTimeMsPerSecond()
                            .isMeasuring();
            if (action == FlushAction.THROW) {
                throw new IOException("flush failed");
            }
            try {
                Thread.sleep(FLUSH_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            return Collections.singletonList("committable");
        }

        @Override
        public void processElement(StreamRecord<String> element) {}
    }

    private static class BlockingFlushFactory
            extends PrepareCommitOperator.Factory<String, String> {

        private final FlushAction action;
        private final boolean supportsObserver;

        BlockingFlushFactory(Options options, FlushAction action, boolean supportsObserver) {
            super(options);
            this.action = action;
            this.supportsObserver = supportsObserver;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T extends StreamOperator<String>> T createStreamOperator(
                StreamOperatorParameters<String> parameters) {
            return (T) new BlockingFlushOperator(parameters, options, action, supportsObserver);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
            return BlockingFlushOperator.class;
        }
    }

    private static class Harness implements AutoCloseable {

        final OneInputStreamOperatorTestHarness<String, String> harness;

        Harness(boolean reportIoWaitAsIdle, FlushAction action) throws Exception {
            this(reportIoWaitAsIdle, false, action);
        }

        Harness(boolean reportIoWaitAsIdle, boolean fileCloseOnly, FlushAction action)
                throws Exception {
            this(reportIoWaitAsIdle, fileCloseOnly, true, action);
        }

        /** {@code supportsObserver} is true for operators that wire the observer to the writer. */
        Harness(
                boolean reportIoWaitAsIdle,
                boolean fileCloseOnly,
                boolean supportsObserver,
                FlushAction action)
                throws Exception {
            Options options = new Options();
            options.set(FlinkConnectorOptions.SINK_REPORT_IO_WAIT_AS_IDLE, reportIoWaitAsIdle);
            options.set(
                    FlinkConnectorOptions.SINK_REPORT_IO_WAIT_AS_IDLE_FILE_CLOSE_ONLY,
                    fileCloseOnly);
            harness =
                    new OneInputStreamOperatorTestHarness<>(
                            new BlockingFlushFactory(options, action, supportsObserver));
            harness.open();
        }

        BlockingFlushOperator operator() {
            return (BlockingFlushOperator) harness.getOperator();
        }

        TimerGauge idleTimer() {
            return harness.getEnvironment()
                    .getMetricGroup()
                    .getIOMetricGroup()
                    .getIdleTimeMsPerSecond();
        }

        @Override
        public void close() throws Exception {
            harness.close();
        }
    }
}

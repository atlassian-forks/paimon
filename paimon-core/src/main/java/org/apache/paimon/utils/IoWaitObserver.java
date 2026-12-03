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

package org.apache.paimon.utils;

/**
 * Gets told when the writer thread is just waiting for the file system, for example for an S3
 * upload to complete. Flink uses this to count that waiting time as idle time instead of busy time.
 *
 * <p>The methods are always called from the thread that drives the writer. Every {@link
 * #waitStarted()} is followed by one {@link #waitEnded()}, and two waits never overlap.
 */
public interface IoWaitObserver {

    /** An observer that does nothing. */
    IoWaitObserver NOOP =
            new IoWaitObserver() {
                @Override
                public void waitStarted() {}

                @Override
                public void waitEnded() {}
            };

    /** The calling thread is about to block on I/O. */
    void waitStarted();

    /** The calling thread stopped blocking on I/O. */
    void waitEnded();
}

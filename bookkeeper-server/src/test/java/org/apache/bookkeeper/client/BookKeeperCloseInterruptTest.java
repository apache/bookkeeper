/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.bookkeeper.client;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.meta.zk.ZKMetadataClientDriver;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@link BookKeeper#close()} releases every resource it owns even when the
 * closing thread is interrupted while waiting for the scheduler to terminate.
 */
public class BookKeeperCloseInterruptTest extends BookKeeperClusterTestCase {

    public BookKeeperCloseInterruptTest() {
        super(1);
    }

    @Test
    public void testCloseReleasesAllResourcesWhenInterrupted() throws Exception {
        BookKeeper bk = new BookKeeper(newClientConfiguration());

        // Sanity check: the client owns its event loop group, so close() must release it.
        assertTrue(bk.ownEventLoopGroup, "The client should own its event loop group");

        AtomicReference<Throwable> closeError = new AtomicReference<>();
        AtomicBoolean interruptRestored = new AtomicBoolean();
        CountDownLatch done = new CountDownLatch(1);
        Thread closer = new Thread(() -> {
            // Trigger from the issue: the closing thread is interrupted while close()
            // waits for the scheduler to terminate. No step before
            // scheduler.awaitTermination consumes the interrupt flag, so the interrupt
            // reaches scheduler.awaitTermination deterministically.
            Thread.currentThread().interrupt();
            try {
                bk.close();
            } catch (Throwable t) {
                closeError.set(t);
            } finally {
                interruptRestored.set(Thread.currentThread().isInterrupted());
                done.countDown();
            }
        }, "bk-close-interrupt-test");
        closer.setDaemon(true);
        closer.start();
        assertTrue(done.await(60, TimeUnit.SECONDS), "close() did not finish within 60 seconds");

        // The interrupt must be reported (rethrown or restored), and must not surface as
        // some other error.
        Throwable error = closeError.get();
        assertTrue(error == null || error instanceof InterruptedException,
                "close() must not fail with an unexpected error: " + error);
        assertTrue(error instanceof InterruptedException || interruptRestored.get(),
                "the interrupt must be rethrown or restored after close()");

        // Expected behaviour: every resource owned by the client is released even though
        // close() was interrupted. Today close() escapes through
        // scheduler.awaitTermination(...) and skips the releases after it.
        assertAll(
                () -> assertTrue(bk.getMainWorkerPool().isShutdown(),
                        "mainWorkerPool was not shut down: close() skipped its release"),
                () -> assertTrue(bk.eventLoopGroup.isShuttingDown(),
                        "eventLoopGroup was not shut down: close() skipped its release"),
                () -> assertNull(((ZKMetadataClientDriver) bk.getMetadataClientDriver()).getZk(),
                        "metadata driver was not closed: close() skipped its release"));
    }
}
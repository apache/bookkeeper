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
package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.apache.bookkeeper.bookie.BookieException.Code;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.BookieServiceInfo;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.apache.bookkeeper.stats.StatsLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link BookieImpl#shutdown(int)} concurrency and cleanup behavior.
 */
public class BookieImplShutdownTest {

    private static ServerConfiguration newServerConfiguration(Path baseDir) throws IOException {
        File journalDir = Files.createDirectory(baseDir.resolve("journal")).toFile();
        File ledgerDir = Files.createDirectory(baseDir.resolve("ledgers")).toFile();

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirsName(new String[] { journalDir.getAbsolutePath() });
        conf.setLedgerDirNames(new String[] { ledgerDir.getAbsolutePath() });
        conf.setMetadataServiceUri(null);
        return conf;
    }

    private static void writeOneEntry(BookieImpl bookie) throws Exception {
        byte[] payload = "entry-0".getBytes(StandardCharsets.UTF_8);
        ByteBuf entry = Unpooled.buffer(8 + 8 + 8 + payload.length);
        entry.writeLong(1L);
        entry.writeLong(0L);
        entry.writeLong(-1L);
        entry.writeBytes(payload);

        CompletableFuture<Integer> writeFuture = new CompletableFuture<>();
        bookie.addEntry(
                entry,
                false,
                (rc, ledgerId, entryId, addr, ctx) -> writeFuture.complete(rc),
                null,
                new byte[0]);
        assertEquals(Code.OK, writeFuture.get(10, TimeUnit.SECONDS).intValue());
    }

    @Test
    @Timeout(30)
    public void testQueuedShutdownObservesStoppedStateAndPreservesExitCode(@TempDir Path tempDir) throws Exception {
        ServerConfiguration conf = newServerConfiguration(tempDir);

        CountDownLatch triggerFinished = new CountDownLatch(1);
        AtomicReference<Thread> triggerThread = new AtomicReference<>();
        AtomicReference<Throwable> triggerFailure = new AtomicReference<>();
        AtomicInteger triggerExitCode = new AtomicInteger(-1);

        TestBookieImpl bookie = new TestBookieImpl(new TestBookieImpl.ResourceBuilder(conf).build()) {
            @Override
            int shutdown(int exitCode) {
                boolean isTrigger = "BookieShutdownTrigger".equals(Thread.currentThread().getName());
                if (isTrigger) {
                    triggerThread.set(Thread.currentThread());
                }
                try {
                    int rc = super.shutdown(exitCode);
                    if (isTrigger) {
                        triggerExitCode.set(rc);
                    }
                    return rc;
                } catch (Throwable t) {
                    if (isTrigger) {
                        triggerFailure.set(t);
                    }
                    throw t;
                } finally {
                    if (isTrigger) {
                        triggerFinished.countDown();
                    }
                }
            }
        };

        bookie.start();
        try {
            assertTrue(bookie.isRunning());
            writeOneEntry(bookie);

            Thread callerThread = Thread.currentThread();
            AtomicBoolean firstCallerUnlock = new AtomicBoolean(true);
            AtomicBoolean triggerAcquiredLock = new AtomicBoolean(false);
            AtomicBoolean runningSeenByTrigger = new AtomicBoolean(true);
            AtomicBoolean triggerCompletedDuringPause = new AtomicBoolean(false);

            // Pause the first caller right after super.unlock() so the journal-triggered
            // BookieShutdownTrigger acquires the lock before any post-unlock step runs.
            bookie.lock = new ReentrantLock(true) {
                @Override
                public void lock() {
                    super.lock();
                    if (Thread.currentThread() != callerThread) {
                        triggerAcquiredLock.set(true);
                        runningSeenByTrigger.set(bookie.isRunning());
                    }
                }

                @Override
                public void unlock() {
                    super.unlock();
                    if (Thread.currentThread() == callerThread && firstCallerUnlock.compareAndSet(true, false)) {
                        try {
                            triggerCompletedDuringPause.set(triggerFinished.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            };

            int exitCode = bookie.shutdown();
            Thread trigger = triggerThread.get();
            if (trigger != null) {
                trigger.join(TimeUnit.SECONDS.toMillis(10));
            }

            assertTrue(triggerAcquiredLock.get(), "Journal-triggered shutdown should acquire the shutdown lock");
            assertTrue(triggerCompletedDuringPause.get(), "Queued shutdown should complete during unlock pause");
            assertNull(triggerFailure.get(), "Queued shutdown should skip the second flush and not throw");
            assertFalse(runningSeenByTrigger.get(), "Queued shutdown should observe running=false upon acquiring lock");
            assertTrue(bookie.syncThread.executor.isTerminated());
            assertEquals(ExitCode.OK, exitCode);
            assertEquals(ExitCode.OK, triggerExitCode.get());
            assertEquals(ExitCode.OK, bookie.getExitCode());
            assertFalse(bookie.isRunning());
        } finally {
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    @Timeout(30)
    public void testShutdownUnlocksWhenStateManagerCloseFails(@TempDir Path tempDir) throws Exception {
        ServerConfiguration conf = newServerConfiguration(tempDir);

        CountDownLatch triggerFinished = new CountDownLatch(1);
        AtomicReference<Thread> triggerThread = new AtomicReference<>();
        AtomicReference<Throwable> triggerFailure = new AtomicReference<>();

        TestBookieImpl bookie = new TestBookieImpl(new TestBookieImpl.ResourceBuilder(conf).build()) {
            @Override
            StateManager initializeStateManager() throws IOException {
                return new FailingCloseStateManager(this.conf, statsLogger, registrationManager,
                        getLedgerDirsManager(), bookieServiceInfoProvider);
            }

            @Override
            int shutdown(int exitCode) {
                boolean isTrigger = "BookieShutdownTrigger".equals(Thread.currentThread().getName());
                if (isTrigger) {
                    triggerThread.set(Thread.currentThread());
                }
                try {
                    return super.shutdown(exitCode);
                } catch (Throwable t) {
                    if (isTrigger) {
                        triggerFailure.set(t);
                    }
                    throw t;
                } finally {
                    if (isTrigger) {
                        triggerFinished.countDown();
                    }
                }
            }
        };

        bookie.start();
        try {
            assertTrue(bookie.isRunning());
            writeOneEntry(bookie);

            RuntimeException closeFailure = new RuntimeException("state manager close failed");
            ((FailingCloseStateManager) bookie.getStateManager()).failNextClose(closeFailure);

            RuntimeException thrown = assertThrows(RuntimeException.class, bookie::shutdown);
            assertSame(closeFailure, thrown);
            assertFalse(bookie.lock.isHeldByCurrentThread(), "Shutdown lock must be released when close() fails");

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                int exitCode = executor.submit(() -> bookie.shutdown()).get(10, TimeUnit.SECONDS);
                assertEquals(ExitCode.OK, exitCode);
            } finally {
                executor.shutdownNow();
            }

            assertTrue(triggerFinished.await(10, TimeUnit.SECONDS),
                    "Journal-triggered shutdown should complete after lock release");
            Thread trigger = triggerThread.get();
            if (trigger != null) {
                trigger.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertNull(triggerFailure.get());
            assertFalse(bookie.isRunning());
        } finally {
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    private static final class FailingCloseStateManager extends BookieStateManager {
        private final AtomicReference<RuntimeException> nextCloseFailure = new AtomicReference<>();

        FailingCloseStateManager(ServerConfiguration conf,
                                 StatsLogger statsLogger,
                                 RegistrationManager rm,
                                 LedgerDirsManager ledgerDirsManager,
                                 Supplier<BookieServiceInfo> bookieServiceInfoProvider) throws IOException {
            super(conf, statsLogger, rm, ledgerDirsManager, bookieServiceInfoProvider);
        }

        void failNextClose(RuntimeException failure) {
            nextCloseFailure.set(failure);
        }

        @Override
        public void close() {
            super.close();
            RuntimeException failure = nextCloseFailure.getAndSet(null);
            if (failure != null) {
                throw failure;
            }
        }
    }
}

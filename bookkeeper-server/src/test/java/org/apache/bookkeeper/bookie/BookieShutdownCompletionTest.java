/*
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
 */
package org.apache.bookkeeper.bookie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.BookieServiceInfo;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the synchronous close boundary around deferred and failed shutdowns. */
public class BookieShutdownCompletionTest {
    @TempDir
    Path tempDir;

    private ServerConfiguration newConfiguration() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setBookiePort(0);
        conf.setAllowEphemeralPorts(true);
        conf.setJournalDirName(Files.createDirectory(tempDir.resolve("journal")).toString());
        conf.setLedgerDirNames(new String[]{Files.createDirectory(tempDir.resolve("ledger")).toString()});
        return conf;
    }

    private BookieImpl newBookie(ServerConfiguration conf, LedgerStorage storage) throws Exception {
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        return new BookieImpl(conf, null, storage, diskChecker, dirs, dirs,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY);
    }

    @Test
    public void testNormalShutdownKeepsSuccessAndClearsDirtyMarker() throws Exception {
        ServerConfiguration conf = newConfiguration();
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        BookieImpl bookie = new TestBookieImpl(conf);
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        try {
            server.start();
            assertTrue(server.isRunning());
            assertTrue(marker.lastShutdownWasUnclean());
            server.shutdown();
            assertEquals(ExitCode.OK, server.getExitCode());
            assertEquals(ExitCode.OK, bookie.getExitCode());
            assertEquals(ExitCode.OK, bookie.shutdown());
            assertFalse(marker.lastShutdownWasUnclean());
        } finally {
            server.shutdown();
        }
    }

    @Test
    public void testServerCloseWaitsForStartupFatalCleanup() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        CountDownLatch cleanupEntered = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        doAnswer(invocation -> {
            cleanupEntered.countDown();
            releaseCleanup.await();
            return null;
        }).when(storage).shutdown();
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        BookieImpl bookie = new BookieImpl(conf, null, storage, diskChecker, dirs, dirs,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY) {
            @Override
            void readJournal() {
                triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            }
        };
        UncleanShutdownDetection marker = mock(UncleanShutdownDetection.class);
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        CountDownLatch closeComplete = new CountDownLatch(1);
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        Future<?> closeFuture = null;
        try {
            server.start();
            assertFalse(server.isRunning());
            assertTrue(cleanupEntered.await(10, TimeUnit.SECONDS));
            closeFuture = closeExecutor.submit(() -> {
                try {
                    server.shutdown();
                } finally {
                    closeComplete.countDown();
                }
            });
            assertFalse(closeComplete.await(200, TimeUnit.MILLISECONDS),
                    "public close returned before deferred cleanup");
            releaseCleanup.countDown();
            assertTrue(closeComplete.await(10, TimeUnit.SECONDS));
            closeFuture.get(10, TimeUnit.SECONDS);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            verify(marker, never()).registerCleanShutdown();
            verify(storage).shutdown();
        } finally {
            releaseCleanup.countDown();
            closeExecutor.shutdown();
            if (closeFuture != null) {
                closeFuture.get(10, TimeUnit.SECONDS);
            }
            closeExecutor.shutdownNow();
            server.shutdown();
        }
    }

    @Test
    public void testInterruptedCleanupFinishesBeforeReturning() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        CountDownLatch cleanupRetried = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            if (calls.getAndIncrement() == 0) {
                throw new InterruptedException("interrupted storage cleanup");
            }
            cleanupRetried.countDown();
            releaseCleanup.await();
            return null;
        }).when(storage).shutdown();
        BookieImpl bookie = newBookie(conf, storage);
        AtomicBoolean interruptRestored = new AtomicBoolean();
        CountDownLatch closeComplete = new CountDownLatch(1);
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        Future<?> closeFuture = null;
        try {
            closeFuture = closeExecutor.submit(() -> {
                try {
                    bookie.shutdown();
                    interruptRestored.set(Thread.currentThread().isInterrupted());
                } finally {
                    closeComplete.countDown();
                }
            });
            assertTrue(cleanupRetried.await(10, TimeUnit.SECONDS));
            assertFalse(closeComplete.await(200, TimeUnit.MILLISECONDS));
            releaseCleanup.countDown();
            assertTrue(closeComplete.await(10, TimeUnit.SECONDS));
            closeFuture.get(10, TimeUnit.SECONDS);
            assertTrue(interruptRestored.get(), "shutdown must preserve caller interruption");
            assertEquals(2, calls.get());
        } finally {
            releaseCleanup.countDown();
            closeExecutor.shutdown();
            if (closeFuture != null) {
                closeFuture.get(10, TimeUnit.SECONDS);
            }
            closeExecutor.shutdownNow();
            bookie.shutdown();
        }
    }

    @Test
    public void testFatalRequestUpgradesPendingSuccessfulShutdown() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        CountDownLatch cleanupEntered = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        doAnswer(invocation -> {
            cleanupEntered.countDown();
            releaseCleanup.await();
            return null;
        }).when(storage).shutdown();
        BookieImpl bookie = newBookie(conf, storage);
        try {
            bookie.triggerBookieShutdown(ExitCode.OK);
            assertTrue(cleanupEntered.await(10, TimeUnit.SECONDS));
            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
        } finally {
            releaseCleanup.countDown();
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.shutdown());
        }
        verify(storage).shutdown();
    }

    @Test
    public void testReplayFailureTakesPrecedenceOverDeferredSuccessfulShutdown() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        BookieImpl bookie = new BookieImpl(conf, null, storage, diskChecker, dirs, dirs,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY) {
            @Override
            void readJournal() throws IOException {
                triggerBookieShutdown(ExitCode.OK);
                throw new IOException("journal replay failed");
            }
        };
        try {
            bookie.start();
            assertFalse(bookie.isRunning());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
        } finally {
            bookie.shutdown();
        }
        verify(storage).shutdown();
    }

    @Test
    public void testCleanupFailureKeepsDirtyMarker() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        doThrow(new IllegalStateException("failed storage cleanup")).when(storage).shutdown();
        BookieImpl bookie = newBookie(conf, storage);
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        marker.registerStartUp();
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        try {
            server.shutdown();
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean());
        } finally {
            server.shutdown();
        }
    }

    @Test
    public void testShutdownCanFinishWhileJournalStartupExceptionHandlerWaits() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        CountDownLatch exceptionHandlerStarted = new CountDownLatch(1);
        CountDownLatch releaseExceptionHandler = new CountDownLatch(1);
        BookieImpl bookie = new BookieImpl(conf, null, storage, diskChecker, dirs, dirs,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY) {
            @Override
            public void run() {
                // Simulate the critical-thread handler waiting for the JVM shutdown hook.
                Thread.currentThread().setUncaughtExceptionHandler((thread, error) -> {
                    exceptionHandlerStarted.countDown();
                    Uninterruptibles.awaitUninterruptibly(releaseExceptionHandler);
                });
                throw new AssertionError("journal startup failed");
            }
        };
        ExecutorService closeExecutor = newCloseExecutor();
        try {
            bookie.start();
            assertTrue(exceptionHandlerStarted.await(10, TimeUnit.SECONDS));
            Future<Integer> closing = closeExecutor.submit(() -> bookie.shutdown());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, closing.get(10, TimeUnit.SECONDS).intValue());
            verify(storage).shutdown();
        } finally {
            releaseExceptionHandler.countDown();
            closeExecutor.shutdownNow();
        }
    }

    @Test
    public void testCleanupErrorReleasesWaitersAndKeepsDirtyMarker() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        AssertionError storageFailure = new AssertionError("storage close failed");
        AssertionError stateFailure = new AssertionError("state close failed");
        doThrow(storageFailure).when(storage).shutdown();
        BookieImpl bookie = newBookie(conf, storage);
        bookie.stateManager = spy(bookie.stateManager);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw stateFailure;
        }).when(bookie.stateManager).close();
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        ExecutorService closeExecutor = newCloseExecutor();
        try {
            server.start();
            assertTrue(marker.lastShutdownWasUnclean());
            assertSame(storageFailure, assertThrows(AssertionError.class, server::shutdown));
            assertEquals(1, storageFailure.getSuppressed().length);
            assertSame(stateFailure, storageFailure.getSuppressed()[0]);
            closeExecutor.submit(server::shutdown).get(10, TimeUnit.SECONDS);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean());
            verify(storage).shutdown();
        } finally {
            closeExecutor.shutdownNow();
        }
    }

    @Test
    public void testDeferredCleanupErrorReleasesWaitersAndPreservesExitCode() throws Exception {
        LedgerStorage storage = mock(LedgerStorage.class);
        CountDownLatch storageCloseStarted = new CountDownLatch(1);
        doAnswer(invocation -> {
            storageCloseStarted.countDown();
            throw new AssertionError("storage close failed");
        }).when(storage).shutdown();
        BookieImpl bookie = newBookie(newConfiguration(), storage);
        ExecutorService closeExecutor = newCloseExecutor();
        try {
            bookie.triggerBookieShutdown(ExitCode.ZK_REG_FAIL);
            assertTrue(storageCloseStarted.await(10, TimeUnit.SECONDS));
            Future<Integer> closing = closeExecutor.submit(() -> bookie.shutdown());
            assertEquals(ExitCode.ZK_REG_FAIL, closing.get(10, TimeUnit.SECONDS).intValue());
            verify(storage).shutdown();
        } finally {
            closeExecutor.shutdownNow();
        }
    }

    private ExecutorService newCloseExecutor() {
        return Executors.newSingleThreadExecutor(task -> {
            Thread thread = new Thread(task, "test-bookie-close");
            thread.setDaemon(true);
            return thread;
        });
    }

    @Test
    public void testPendingFatalRequestRejectsBothAddsAndReleasesBuffers() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        BookieImpl bookie = newBookie(conf, storage);
        try {
            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            for (boolean recovery : new boolean[]{false, true}) {
                ByteBuf entry = Unpooled.buffer(24).writeLong(1).writeLong(0).writeLong(0);
                try {
                    if (recovery) {
                        bookie.recoveryAddEntry(entry, null, null, new byte[0]);
                    } else {
                        bookie.addEntry(entry, false, null, null, new byte[0]);
                    }
                    fail("add accepted after a fatal shutdown request");
                } catch (IOException expected) {
                    assertEquals(0, entry.refCnt());
                }
            }
        } finally {
            bookie.shutdown();
        }
    }

    @Test
    public void testJournalShutdownRetriesInterruptedJoin() throws Exception {
        BookieImpl bookie = newBookie(newConfiguration(), mock(LedgerStorage.class));
        Journal journal = spy(bookie.journals.get(0));
        AtomicInteger joins = new AtomicInteger();
        doAnswer(invocation -> {
            if (joins.getAndIncrement() == 0) {
                throw new InterruptedException("interrupted journal join");
            }
            return invocation.callRealMethod();
        }).when(journal).joinThread();
        bookie.journals.set(0, journal);
        try {
            journal.start();
            journal.shutdown();
            assertTrue(Thread.interrupted(), "journal close must preserve interruption");
            assertEquals(2, joins.get(), "journal close must complete the interrupted join");
            assertFalse(journal.running);
        } finally {
            Thread.interrupted();
            bookie.shutdown();
        }
    }

    @Test
    public void testJournalProviderCloseFailureStopsWorkersAndKeepsDirtyMarker() throws Exception {
        ServerConfiguration conf = newConfiguration();
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        conf.setJournalChannelProvider(FailOnCloseFileChannelProvider.class.getName());
        BookieImpl bookie = new TestBookieImpl(conf);
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        try {
            server.start();
            server.shutdown();
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertFalse(bookie.journals.get(0).running);
            assertTrue(bookie.journals.get(0).hasUnexpectedExit());
            assertTrue(marker.lastShutdownWasUnclean());
        } finally {
            server.shutdown();
        }
    }

    @Test
    public void testJournalOpenFailureDuringFinalFlushKeepsDirtyMarker() throws Exception {
        assertJournalOpenFailureDuringShutdown(false);
    }

    @Test
    public void testJournalOpenFailureAfterStopRequestedKeepsDirtyMarker() throws Exception {
        assertJournalOpenFailureDuringShutdown(true);
    }

    @Test
    public void testForceWriteFailureAfterStopRequestedKeepsDirtyMarker() throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        BookieImpl bookie = newBookie(conf, storage);
        Journal journal = bookie.journals.get(0);
        JournalChannel channel = mock(JournalChannel.class);
        CountDownLatch forceEntered = new CountDownLatch(1);
        CountDownLatch forceInterrupted = new CountDownLatch(1);
        CountDownLatch failForce = new CountDownLatch(1);
        doAnswer(invocation -> {
            forceEntered.countDown();
            awaitUninterruptibly(failForce, forceInterrupted);
            throw new IOException("injected journal force failure");
        }).when(channel).forceWrite(false);
        Journal.ForceWriteRequest request = mock(Journal.ForceWriteRequest.class);
        Field logFile = Journal.ForceWriteRequest.class.getDeclaredField("logFile");
        logFile.setAccessible(true);
        logFile.set(request, channel);
        CountDownLatch finalFlush = new CountDownLatch(1);
        CountDownLatch releaseFlush = new CountDownLatch(1);
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Future<?> shutdown = null;
        Future<?> journalExit = null;
        try {
            server.start();
            doAnswer(invocation -> {
                finalFlush.countDown();
                releaseFlush.await();
                return null;
            }).when(storage).flush();
            shutdown = executor.submit(server::shutdown);
            assertTrue(finalFlush.await(10, TimeUnit.SECONDS));
            // The real ForceWriteThread invokes this request's private flush method,
            // which calls the injected JournalChannel.forceWrite failure.
            journal.forceWriteRequests.put(request);
            assertTrue(forceEntered.await(10, TimeUnit.SECONDS));
            releaseFlush.countDown();
            // Journal.shutdown() requests stop before interrupting its force worker.
            assertTrue(forceInterrupted.await(10, TimeUnit.SECONDS));
            failForce.countDown();
            journalExit = executor.submit(() -> {
                journal.joinThread();
                return null;
            });
            journalExit.get(10, TimeUnit.SECONDS);
            assertTrue(journal.hasUnexpectedExit());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            shutdown.get(10, TimeUnit.SECONDS);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean());
        } finally {
            releaseFlush.countDown();
            failForce.countDown();
            executor.shutdown();
            try {
                if (shutdown != null) {
                    shutdown.get(10, TimeUnit.SECONDS);
                }
                if (journalExit != null) {
                    journalExit.get(10, TimeUnit.SECONDS);
                }
            } finally {
                executor.shutdownNow();
                server.shutdown();
            }
        }
    }

    private void assertJournalOpenFailureDuringShutdown(boolean afterJournalStopRequested) throws Exception {
        ServerConfiguration conf = newConfiguration();
        LedgerStorage storage = mock(LedgerStorage.class);
        BookieImpl bookie = newBookie(conf, storage);
        Journal journal = spy(bookie.journals.get(0));
        bookie.journals.set(0, journal);
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch failOpen = new CountDownLatch(1);
        CountDownLatch finalFlush = new CountDownLatch(1);
        CountDownLatch releaseFlush = new CountDownLatch(1);
        CountDownLatch journalJoin = new CountDownLatch(1);
        doAnswer(invocation -> {
            opening.countDown();
            awaitUninterruptibly(failOpen);
            throw new IOException("injected failure opening journal segment");
        }).when(journal).newLogFile(anyLong(), any());
        doAnswer(invocation -> {
            journalJoin.countDown();
            return invocation.callRealMethod();
        }).when(journal).joinThread();
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Future<?> shutdown = null;
        Future<?> journalExit = null;
        try {
            server.start();
            assertTrue(server.isRunning());
            assertTrue(marker.lastShutdownWasUnclean());
            assertTrue(opening.await(10, TimeUnit.SECONDS));
            doAnswer(invocation -> {
                finalFlush.countDown();
                releaseFlush.await();
                return null;
            }).when(storage).flush();
            shutdown = executor.submit(server::shutdown);
            assertTrue(finalFlush.await(10, TimeUnit.SECONDS));
            if (afterJournalStopRequested) {
                releaseFlush.countDown();
                assertTrue(journalJoin.await(10, TimeUnit.SECONDS));
                assertFalse(journal.running);
            }
            failOpen.countDown();
            journalExit = executor.submit(() -> {
                journal.joinThread();
                return null;
            });
            journalExit.get(10, TimeUnit.SECONDS);
            assertTrue(journal.hasUnexpectedExit());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            releaseFlush.countDown();
            shutdown.get(10, TimeUnit.SECONDS);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean(), "A journal I/O failure during shutdown must preserve DIRTY");
        } finally {
            failOpen.countDown();
            releaseFlush.countDown();
            executor.shutdown();
            try {
                if (shutdown != null) {
                    shutdown.get(10, TimeUnit.SECONDS);
                }
                if (journalExit != null) {
                    journalExit.get(10, TimeUnit.SECONDS);
                }
            } finally {
                executor.shutdownNow();
                server.shutdown();
            }
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        awaitUninterruptibly(latch, null);
    }

    private static void awaitUninterruptibly(CountDownLatch latch, CountDownLatch interruptionObserved) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    latch.await();
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                    if (interruptionObserved != null) {
                        interruptionObserved.countDown();
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static class FailOnCloseFileChannelProvider implements FileChannelProvider {
        private final DefaultFileChannelProvider delegate = new DefaultFileChannelProvider();

        @Override
        public BookieFileChannel open(File file, ServerConfiguration configuration) throws IOException {
            return delegate.open(file, configuration);
        }

        @Override
        public void close(BookieFileChannel channel) throws IOException {
            delegate.close(channel);
        }

        @Override
        public void close() throws IOException {
            throw new IOException("failed to close file channel provider");
        }
    }
}

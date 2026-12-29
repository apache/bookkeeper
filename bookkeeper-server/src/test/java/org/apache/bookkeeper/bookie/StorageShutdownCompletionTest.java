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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.apache.bookkeeper.meta.LedgerUnderreplicationManager;
import org.apache.bookkeeper.meta.MetadataDrivers;
import org.apache.bookkeeper.meta.NullMetadataBookieDriver;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.versioning.Version;
import org.apache.bookkeeper.versioning.Versioned;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

/** Verifies worker termination before the resources used by those workers are closed. */
public class StorageShutdownCompletionTest {
    private GarbageCollectorThread newGc(ScheduledExecutorService executor) throws Exception {
        return new GarbageCollectorThread(gcConfiguration(), mock(LedgerManager.class), mock(LedgerDirsManager.class),
                mock(CompactableLedgerStorage.class), mock(EntryLogger.class), NullStatsLogger.INSTANCE, executor);
    }

    private ServerConfiguration gcConfiguration() {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setGcEntryLogMetadataCacheEnabled(false);
        return conf;
    }

    private SortedLedgerStorage newSortedStorage(InterleavedLedgerStorage interleaved,
                                                  ScheduledExecutorService scheduler) throws Exception {
        SortedLedgerStorage storage = new SortedLedgerStorage(interleaved);
        Field field = SortedLedgerStorage.class.getDeclaredField("scheduler");
        field.setAccessible(true);
        field.set(storage, scheduler);
        storage.memTable = mock(EntryMemTable.class);
        return storage;
    }

    @Test
    public void testGcRetryStillWaitsForCompactionAfterInterruption() throws Exception {
        ScheduledExecutorService gcExecutor = Executors.newSingleThreadScheduledExecutor();
        GarbageCollectorThread gc = newGc(gcExecutor);
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        Future<?> closeFuture = null;
        try {
            gc.compacting.set(true);
            Thread.currentThread().interrupt();
            try {
                gc.shutdown();
                fail("interrupted compaction wait returned normally");
            } catch (InterruptedException expected) {
                Thread.interrupted();
            }
            CountDownLatch closeEntered = new CountDownLatch(1);
            closeFuture = closeExecutor.submit(() -> {
                closeEntered.countDown();
                gc.shutdown();
                return null;
            });
            assertTrue(closeEntered.await(10, TimeUnit.SECONDS));
            try {
                closeFuture.get(200, TimeUnit.MILLISECONDS);
                fail("shutdown retry returned while compaction still owns the logger");
            } catch (TimeoutException expected) {
                assertFalse(gcExecutor.isShutdown());
            }
            gc.compacting.set(false);
            closeFuture.get(10, TimeUnit.SECONDS);
            assertTrue(gcExecutor.isTerminated());
        } finally {
            Thread.interrupted();
            gc.compacting.set(false);
            closeExecutor.shutdown();
            if (closeFuture != null) {
                closeFuture.get(10, TimeUnit.SECONDS);
            }
            closeExecutor.shutdownNow();
            gc.shutdown();
            gcExecutor.shutdownNow();
        }
    }

    @Test
    public void testGcRetryDoesNotWaitOnItsOwnCompactionGuard() throws Exception {
        ScheduledExecutorService gcExecutor = mock(ScheduledExecutorService.class);
        when(gcExecutor.awaitTermination(anyLong(), any())).thenThrow(new InterruptedException("interrupted join"))
                .thenReturn(true);
        GarbageCollectorThread gc = newGc(gcExecutor);
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        Future<?> closeFuture = null;
        try {
            try {
                gc.shutdown();
                fail("interrupted executor wait returned normally");
            } catch (InterruptedException expected) {
                Thread.interrupted();
            }
            closeFuture = closeExecutor.submit(() -> {
                gc.shutdown();
                return null;
            });
            closeFuture.get(10, TimeUnit.SECONDS);
        } finally {
            if (closeFuture != null && !closeFuture.isDone()) {
                closeFuture.cancel(true);
            }
            closeExecutor.shutdownNow();
            gc.shutdown();
        }
    }

    @Test
    public void testGcShutdownCancelsMetadataScanAndPendingChecks() throws Exception {
        ServerConfiguration conf = gcConfiguration();
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        conf.setUseTransactionalCompaction(false);
        conf.setMetadataServiceUri("gcshutdown://localhost/ledgers");
        MetadataDrivers.registerBookieDriver("gcshutdown", GcShutdownMetadataDriver.class);

        LedgerManagerFactory factory = mock(LedgerManagerFactory.class);
        LedgerUnderreplicationManager underreplication = mock(LedgerUnderreplicationManager.class);
        when(factory.newLedgerUnderreplicationManager()).thenReturn(underreplication);
        LedgerManager manager = mock(LedgerManager.class);
        CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
        EntryLogger entryLogger = mock(EntryLogger.class);
        when(storage.getActiveLedgersInRange(0L, Long.MAX_VALUE)).thenReturn(List.of(1L, 2L, 3L));
        LedgerMetadata metadata = mock(LedgerMetadata.class);
        when(metadata.isClosed()).thenReturn(true);
        doReturn(Collections.emptyNavigableMap()).when(metadata).getAllEnsembles();
        Versioned<LedgerMetadata> closedLedger = new Versioned<>(metadata, Version.NEW);
        CompletableFuture<Versioned<LedgerMetadata>> pendingCheck = new CompletableFuture<>();
        CompletableFuture<Versioned<LedgerMetadata>> blockedPrecheck = new CompletableFuture<>();
        CompletableFuture<Versioned<LedgerMetadata>> nextPrecheck = new CompletableFuture<>();
        CountDownLatch precheckStarted = new CountDownLatch(1);
        when(manager.readLedgerMetadata(1L)).thenReturn(CompletableFuture.completedFuture(closedLedger), pendingCheck);
        when(manager.readLedgerMetadata(2L)).thenAnswer(invocation -> {
            precheckStarted.countDown();
            return blockedPrecheck;
        });
        when(manager.readLedgerMetadata(3L)).thenReturn(nextPrecheck);

        ScheduledExecutorService gcExecutor = Executors.newSingleThreadScheduledExecutor();
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        GcShutdownMetadataDriver.factory = factory;
        try {
            GarbageCollectorThread gc = new GarbageCollectorThread(conf, manager, mock(LedgerDirsManager.class),
                    storage, entryLogger, NullStatsLogger.INSTANCE, gcExecutor);
            Field lastScan = ScanAndCompareGarbageCollector.class
                    .getDeclaredField("lastOverReplicatedLedgerGcTimeMillis");
            lastScan.setAccessible(true);
            lastScan.setLong(gc.garbageCollector, 0L);
            Future<?> scan = gc.triggerGC(false, true, true);
            assertTrue(precheckStarted.await(10, TimeUnit.SECONDS));
            Future<?> shutdown = closeExecutor.submit(() -> {
                gc.shutdown();
                return null;
            });
            shutdown.get(10, TimeUnit.SECONDS);
            scan.get(10, TimeUnit.SECONDS);
            assertTrue(gcExecutor.isTerminated());
            verify(manager, never()).readLedgerMetadata(3L);
            verify(manager, never()).getLedgerRanges(anyLong());
            verify(entryLogger, never()).getFlushedLogIds();
            InOrder lockAndClose = inOrder(underreplication, factory);
            lockAndClose.verify(underreplication).acquireUnderreplicatedLedger(1L);
            lockAndClose.verify(underreplication).close();
            lockAndClose.verify(factory).close();
            assertTrue(pendingCheck.complete(closedLedger));
            verify(underreplication, never()).releaseUnderreplicatedLedger(anyLong());
            verify(storage, never()).deleteLedger(anyLong());
        } finally {
            IOException abandoned = new IOException("test finished");
            pendingCheck.completeExceptionally(abandoned);
            blockedPrecheck.completeExceptionally(abandoned);
            nextPrecheck.completeExceptionally(abandoned);
            gcExecutor.shutdownNow();
            closeExecutor.shutdownNow();
            GcShutdownMetadataDriver.factory = null;
        }
    }

    /** Lets the GC worker use the same lock manager as the test. */
    public static class GcShutdownMetadataDriver extends NullMetadataBookieDriver {
        private static volatile LedgerManagerFactory factory;

        @Override
        public LedgerManagerFactory getLedgerManagerFactory() {
            return factory;
        }
    }

    @Test
    public void testSortedShutdownWaitsForCancelledWorkerBeforeClosingMemtable() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        InterleavedLedgerStorage interleaved = mock(InterleavedLedgerStorage.class);
        SortedLedgerStorage storage = newSortedStorage(interleaved, scheduler);
        CountDownLatch workerEntered = new CountDownLatch(1);
        CountDownLatch workerInterrupted = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        Future<?> closeFuture = null;
        try {
            scheduler.submit(() -> {
                workerEntered.countDown();
                while (true) {
                    try {
                        releaseWorker.await();
                        return;
                    } catch (InterruptedException expected) {
                        workerInterrupted.countDown();
                    }
                }
            });
            assertTrue(workerEntered.await(10, TimeUnit.SECONDS));
            closeFuture = closeExecutor.submit(() -> {
                storage.shutdown();
                return null;
            });
            assertTrue(workerInterrupted.await(10, TimeUnit.SECONDS));
            assertFalse(closeFuture.isDone());
            verify(storage.memTable, never()).close();
            verify(interleaved, never()).shutdown();
            releaseWorker.countDown();
            closeFuture.get(10, TimeUnit.SECONDS);
            verify(storage.memTable).close();
            verify(interleaved).shutdown();
        } finally {
            releaseWorker.countDown();
            closeExecutor.shutdown();
            if (closeFuture != null) {
                closeFuture.get(10, TimeUnit.SECONDS);
            }
            closeExecutor.shutdownNow();
            scheduler.shutdownNow();
            storage.shutdown();
        }
    }

    @Test
    public void testSortedRetryDoesNotCloseMemtableTwice() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        InterleavedLedgerStorage interleaved = mock(InterleavedLedgerStorage.class);
        doThrow(new InterruptedException("interrupted GC shutdown")).doNothing().when(interleaved).shutdown();
        SortedLedgerStorage storage = newSortedStorage(interleaved, scheduler);
        try {
            try {
                storage.shutdown();
                fail("interrupted storage shutdown returned normally");
            } catch (InterruptedException expected) {
                Thread.interrupted();
            }
            storage.shutdown();
            verify(storage.memTable).close();
        } finally {
            scheduler.shutdownNow();
            storage.shutdown();
        }
    }
}

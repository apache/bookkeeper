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
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.CheckpointSource;
import org.apache.bookkeeper.bookie.EntryLogWriteException;
import org.apache.bookkeeper.bookie.GarbageCollectorThread;
import org.apache.bookkeeper.bookie.LedgerDirsManager;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.LoggerOutput;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.event.Level;

/**
 * Tests shutdown cleanup for {@link SingleDirectoryDbLedgerStorage}.
 */
public class SingleDirectoryDbLedgerStorageShutdownTest {

    private static final long MB = 1024 * 1024;

    @RegisterExtension
    public final LoggerOutput loggerOutput = new LoggerOutput();

    @TempDir
    File tmpDir;

    private EntryLogger entryLogger;
    private SingleDirectoryDbLedgerStorage storage;
    private EntryLogWriteException flushFailure;

    @BeforeEach
    public void setup() throws Exception {
        File curDir = BookieImpl.getCurrentDirectory(tmpDir);
        BookieImpl.checkDirectoryStructure(curDir);

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setLedgerDirNames(new String[] { tmpDir.toString() });
        DiskChecker diskChecker = new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold());
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(), diskChecker);
        LedgerDirsManager indexDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(), diskChecker);
        entryLogger = mock(EntryLogger.class);

        storage = new SingleDirectoryDbLedgerStorage(conf, mock(LedgerManager.class),
                ledgerDirsManager, indexDirsManager, entryLogger, NullStatsLogger.INSTANCE,
                ByteBufAllocator.DEFAULT, MB, MB, 1, 1024);
    }

    @AfterEach
    public void teardown() throws Exception {
        if (storage != null) {
            if (flushFailure == null) {
                storage.shutdown();
            } else {
                assertSame(flushFailure, assertThrows(UncheckedIOException.class, storage::shutdown).getCause());
            }
        }
    }

    @Test
    public void shutdownContinuesCleanupAfterFlushFailure() throws Exception {
        when(entryLogger.addEntry(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.any())).thenReturn(0L);
        flushFailure = new EntryLogWriteException("entry log flush failed", new IOException("injected"));
        doThrow(flushFailure).when(entryLogger).flush();

        storage.setMasterKey(1L, "key".getBytes());
        ByteBuf entry = Unpooled.buffer(32);
        try {
            entry.writeLong(1L);
            entry.writeLong(0L);
            storage.addEntry(entry);
        } finally {
            entry.release();
        }

        assertSame(flushFailure, assertThrows(UncheckedIOException.class, storage::shutdown).getCause());
        verify(entryLogger).flush();
        verify(entryLogger).close();
        assertFalse(isGcThreadRunning());
        assertTrue(getCleanupExecutor().isShutdown());
        storage = null;
    }

    @Test
    public void failedFlushPreventsLaterEmptyCheckpointCompletion() throws Exception {
        CheckpointSource checkpointSource = mock(CheckpointSource.class);
        when(checkpointSource.newCheckpoint()).thenReturn(CheckpointSource.Checkpoint.MAX);
        storage.setCheckpointSource(checkpointSource);
        when(entryLogger.addEntry(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.any())).thenReturn(0L);
        flushFailure = new EntryLogWriteException("entry log flush failed", new IOException("injected"));
        doThrow(flushFailure).when(entryLogger).flush();

        storage.setMasterKey(1L, "key".getBytes());
        ByteBuf entry = Unpooled.buffer(32);
        try {
            entry.writeLong(1L);
            entry.writeLong(0L);
            storage.addEntry(entry);
        } finally {
            entry.release();
        }

        boolean firstFailed = false;
        try {
            storage.flush();
        } catch (EntryLogWriteException expected) {
            // First flush records the terminal entry-log failure.
            firstFailed = true;
        }
        assertTrue(firstFailed, "first flush should fail");

        boolean secondFailed = false;
        try {
            storage.flush();
        } catch (EntryLogWriteException expected) {
            // A later empty-cache flush must remain failed.
            secondFailed = true;
        }
        assertTrue(secondFailed, "later empty-cache flush should remain failed");
        verify(checkpointSource, never()).checkpointComplete(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyBoolean());
    }

    @Test
    public void emptyCheckpointRejectsTerminalFailureAfterAcquiringMutex() throws Exception {
        CheckpointSource checkpointSource = mock(CheckpointSource.class);
        when(checkpointSource.newCheckpoint()).thenReturn(CheckpointSource.Checkpoint.MAX);
        storage.setCheckpointSource(checkpointSource);
        when(entryLogger.addEntry(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.any())).thenReturn(0L);
        flushFailure = new EntryLogWriteException("entry log flush failed", new IOException("injected"));
        doThrow(flushFailure).when(entryLogger).flush();

        storage.setMasterKey(1L, "key".getBytes());
        ByteBuf entry = Unpooled.buffer(32);
        try {
            entry.writeLong(1L);
            entry.writeLong(0L);
            storage.addEntry(entry);
        } finally {
            entry.release();
        }

        try {
            storage.flush();
            fail("first flush should fail");
        } catch (EntryLogWriteException expected) {
            // First flush records the terminal entry-log failure.
        }

        // The write cache is empty now; a checkpoint invoked directly (as SyncThread does)
        // must still observe the terminal failure after acquiring the mutex.
        try {
            storage.checkpoint(CheckpointSource.Checkpoint.MAX);
            fail("checkpoint must observe the terminal entry-log failure");
        } catch (EntryLogWriteException expected) {
            // expected
        }
        verify(checkpointSource, never()).checkpointComplete(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyBoolean());
    }

    @Test
    public void queuedCheckpointRechecksTerminalFailureAfterAcquiringMutex() throws Exception {
        CheckpointSource checkpointSource = mock(CheckpointSource.class);
        when(checkpointSource.newCheckpoint()).thenReturn(CheckpointSource.Checkpoint.MAX);
        storage.setCheckpointSource(checkpointSource);
        when(entryLogger.addEntry(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.any())).thenReturn(0L);
        storage.setMasterKey(1L, "key".getBytes());
        ByteBuf entry = Unpooled.buffer(32);
        try {
            entry.writeLong(1L);
            entry.writeLong(0L);
            storage.addEntry(entry);
        } finally {
            entry.release();
        }

        storage.flushMutex.lock();
        ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        CountDownLatch firstFlushStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstFlush = new CountDownLatch(1);
        flushFailure = new EntryLogWriteException("injected", new IOException("injected"));
        doAnswer(invocation -> {
            firstFlushStarted.countDown();
            releaseFirstFlush.await();
            throw flushFailure;
        }).when(entryLogger).flush();
        Future<?> firstFlush;
        Future<?> queuedCheckpoint;
        try {
            firstFlush = executor.submit(() -> {
                try {
                    storage.flush();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        } finally {
            storage.flushMutex.unlock();
        }
        try {
            assertTrue(firstFlushStarted.await(10, TimeUnit.SECONDS));
            queuedCheckpoint = executor.submit(() -> {
                try {
                    storage.checkpoint(CheckpointSource.Checkpoint.MAX);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!storage.flushMutex.hasQueuedThreads() && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertTrue(storage.flushMutex.hasQueuedThreads(),
                    "queued checkpoint did not wait for flush mutex");
            releaseFirstFlush.countDown();

            try {
                firstFlush.get(10, TimeUnit.SECONDS);
                fail("first flush should fail");
            } catch (java.util.concurrent.ExecutionException expected) {
                assertTrue(expected.getCause().getCause() instanceof EntryLogWriteException);
            }
            try {
                queuedCheckpoint.get(10, TimeUnit.SECONDS);
                fail("queued checkpoint should fail after terminal entry-log failure");
            } catch (java.util.concurrent.ExecutionException expected) {
                assertTrue(expected.getCause().getCause() instanceof EntryLogWriteException);
            }
        } finally {
            executor.shutdownNow();
            releaseFirstFlush.countDown();
        }
        verify(checkpointSource, never()).checkpointComplete(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyBoolean());
    }

    @Test
    public void interruptedGcShutdownDoesNotCloseResources() throws Exception {
        Field gcThreadField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("gcThread");
        gcThreadField.setAccessible(true);
        GarbageCollectorThread gcThread = (GarbageCollectorThread) gcThreadField.get(storage);
        Field compactingField = GarbageCollectorThread.class.getDeclaredField("compacting");
        compactingField.setAccessible(true);
        ((AtomicBoolean) compactingField.get(gcThread)).set(true);

        Thread.currentThread().interrupt();
        try {
            storage.shutdown();
            fail("shutdown should propagate interruption while GC is compacting");
        } catch (InterruptedException expected) {
            // The shutdown path must not close resources until GC confirms compaction stopped.
            verify(entryLogger, never()).close();
        } finally {
            ((AtomicBoolean) compactingField.get(gcThread)).set(false);
            Thread.interrupted();
        }
    }

    @Test
    public void completedShutdownCanBeRetriedAfterCleanupInterruption() throws Exception {
        ExecutorService originalCleanupExecutor = getCleanupExecutor();
        originalCleanupExecutor.shutdownNow();
        assertTrue(originalCleanupExecutor.awaitTermination(10, TimeUnit.SECONDS));

        ScheduledExecutorService cleanupExecutor = mock(ScheduledExecutorService.class);
        when(cleanupExecutor.isTerminated()).thenReturn(false, false, false, true);
        when(cleanupExecutor.awaitTermination(10, TimeUnit.SECONDS))
                .thenReturn(false)
                .thenThrow(new InterruptedException("injected cleanup interruption"))
                .thenReturn(true);
        Field cleanupExecutorField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("cleanupExecutor");
        cleanupExecutorField.setAccessible(true);
        cleanupExecutorField.set(storage, cleanupExecutor);

        WriteCache writeCache = spy(storage.writeCache);
        WriteCache writeCacheBeingFlushed = spy(storage.writeCacheBeingFlushed);
        storage.writeCache = writeCache;
        storage.writeCacheBeingFlushed = writeCacheBeingFlushed;
        Field readCacheField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("readCache");
        readCacheField.setAccessible(true);
        ReadCache readCache = spy((ReadCache) readCacheField.get(storage));
        readCacheField.set(storage, readCache);

        try {
            storage.shutdown();
            fail("The completed shutdown must preserve the cleanup interruption");
        } catch (InterruptedException expected) {
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        storage.shutdown();
        verify(entryLogger, times(1)).close();
        verify(writeCache, times(1)).close();
        verify(writeCacheBeingFlushed, times(1)).close();
        verify(readCache, times(1)).close();
        loggerOutput.expect(events -> assertEquals(1L, events.stream()
                .filter(event -> event.getLevel() == Level.WARN
                        && event.getMessage().contains("Waiting for DB index cleanup executor to stop"))
                .count()));
    }

    private boolean isGcThreadRunning() throws Exception {
        Field gcThreadField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("gcThread");
        gcThreadField.setAccessible(true);
        GarbageCollectorThread gcThread = (GarbageCollectorThread) gcThreadField.get(storage);

        Field runningField = GarbageCollectorThread.class.getDeclaredField("running");
        runningField.setAccessible(true);
        return runningField.getBoolean(gcThread);
    }

    private ExecutorService getCleanupExecutor() throws Exception {
        Field cleanupExecutorField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("cleanupExecutor");
        cleanupExecutorField.setAccessible(true);
        return (ExecutorService) cleanupExecutorField.get(storage);
    }

}

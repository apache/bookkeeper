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
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.StampedLock;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.CheckpointSource;
import org.apache.bookkeeper.bookie.EntryLogWriteException;
import org.apache.bookkeeper.bookie.LedgerDirsManager;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests cache admission around terminal entry-log failures, including across directories. */
public class DbLedgerStorageFatalAdmissionTest {
    private static final long MB = 1024 * 1024;

    @TempDir
    Path temporaryFolder;

    private final List<EntryLogger> entryLoggers = new ArrayList<>();
    private DbLedgerStorage storage;
    private SingleDirectoryDbLedgerStorage failingDirectory;
    private SingleDirectoryDbLedgerStorage otherDirectory;
    private ExecutorService executor;
    private final EntryLogWriteException failure = new EntryLogWriteException("injected", new IOException("injected"));
    private boolean flushFailed;

    @BeforeEach
    public void setup() throws Exception {
        File firstDirectory = Files.createDirectory(temporaryFolder.resolve("first")).toFile();
        File secondDirectory = Files.createDirectory(temporaryFolder.resolve("second")).toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(firstDirectory));
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(secondDirectory));
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setLedgerDirNames(new String[] {firstDirectory.toString(), secondDirectory.toString()});
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 2);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 2);
        conf.setProperty(DbLedgerStorage.MAX_THROTTLE_TIME_MILLIS, 30000);
        DiskChecker diskChecker = new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold());
        LedgerDirsManager directories = new LedgerDirsManager(conf, conf.getLedgerDirs(), diskChecker);
        storage = new DbLedgerStorage() {
            @Override
            protected SingleDirectoryDbLedgerStorage newSingleDirectoryDbLedgerStorage(ServerConfiguration config,
                    LedgerManager ledgerManager, LedgerDirsManager ledgerDirsManager,
                    LedgerDirsManager indexDirsManager, EntryLogger entryLogger, StatsLogger statsLogger,
                    long writeCacheSize, long readCacheSize, int readAheadCacheBatchSize,
                    long readAheadCacheBatchBytesSize) throws IOException {
                EntryLogger logger = spy(entryLogger);
                entryLoggers.add(logger);
                return super.newSingleDirectoryDbLedgerStorage(config, ledgerManager, ledgerDirsManager,
                        indexDirsManager, logger, statsLogger, writeCacheSize, readCacheSize,
                        readAheadCacheBatchSize, readAheadCacheBatchBytesSize);
            }
        };
        storage.initialize(conf, mock(LedgerManager.class), directories, directories,
                NullStatsLogger.INSTANCE, ByteBufAllocator.DEFAULT);
        failingDirectory = storage.getLedgerStorageList().get(0);
        otherDirectory = storage.getLedgerStorageList().get(1);
        storage.setMasterKey(0, new byte[] {1});
        storage.setMasterKey(1, new byte[] {1});
        addEntry(0, 0);
        executor = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    public void teardown() throws Exception {
        if (executor != null) {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        if (storage != null) {
            if (flushFailed) {
                assertShutdownReportsFlushFailure();
            } else {
                storage.shutdown();
            }
        }
    }

    @Test
    public void terminalFlushFailureRejectsBothDirectoriesAndPreservesCallerBuffer() throws Exception {
        failEntryLogFlush();
        assertRejected(0, failingDirectory);
        assertRejected(1, otherDirectory);
        ByteBuf entry = newEntry(1, 1);
        try {
            storage.addEntry(entry);
            fail("The parent storage must reject a write mapped to another directory");
        } catch (EntryLogWriteException expected) {
            assertSame(failure, expected);
            assertEquals(1, entry.refCnt());
            assertEquals(0, entry.readerIndex());
            assertEquals(24, entry.writerIndex());
        } finally {
            entry.release();
        }
    }

    @Test
    public void failurePublishedDuringOptimisticPutRejectsWriter() throws Exception {
        CountDownLatch putStarted = new CountDownLatch(1);
        CountDownLatch releasePut = new CountDownLatch(1);
        replaceOtherWriteCache(new WriteCache(ByteBufAllocator.DEFAULT, MB) {
            @Override
            public boolean put(long ledgerId, long entryId, ByteBuf entry) {
                putStarted.countDown();
                try {
                    assertTrue(releasePut.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return super.put(ledgerId, entryId, entry);
            }
        });
        Future<?> writer = executor.submit(() -> addEntry(1, 1));
        try {
            assertTrue(putStarted.await(10, TimeUnit.SECONDS));
            failEntryLogFlush();
        } finally {
            releasePut.countDown();
        }
        assertWriterFailed(writer);
    }

    @Test
    public void writerWaitingForCacheRotationRechecksFailure() throws Exception {
        Field rotationLockField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("writeCacheRotationLock");
        rotationLockField.setAccessible(true);
        StampedLock rotationLock = (StampedLock) rotationLockField.get(otherDirectory);
        AtomicReference<Thread> writerThread = new AtomicReference<>();
        long stamp = rotationLock.writeLock();
        Future<?> writer;
        try {
            writer = executor.submit(() -> {
                writerThread.set(Thread.currentThread());
                addEntry(1, 1);
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while ((writerThread.get() == null || writerThread.get().getState() != Thread.State.WAITING)
                    && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(Thread.State.WAITING, writerThread.get().getState(),
                    "Writer did not wait for the cache rotation lock");
            failEntryLogFlush();
        } finally {
            rotationLock.unlockWrite(stamp);
        }
        assertWriterFailed(writer);
        assertEquals(0, otherDirectory.writeCache.count());
    }

    @Test
    public void cacheFullWriterStopsWaitingAfterAnotherDirectoryFails() throws Exception {
        CountDownLatch putAttempted = new CountDownLatch(1);
        replaceOtherWriteCache(new WriteCache(ByteBufAllocator.DEFAULT, MB) {
            @Override
            public boolean put(long ledgerId, long entryId, ByteBuf entry) {
                putAttempted.countDown();
                return false;
            }
        });
        // Keep the writer in the retry loop without scheduling an unrelated flush.
        otherDirectory.hasFlushBeenTriggered.set(true);
        Future<?> writer = executor.submit(() -> addEntry(1, 1));
        assertTrue(putAttempted.await(10, TimeUnit.SECONDS));
        failEntryLogFlush();
        assertWriterFailed(writer);
    }

    @Test
    public void noWritableDirectoryDoesNotLatchTerminalFailure() throws Exception {
        NoWritableLedgerDirException unavailable = new NoWritableLedgerDirException("injected");
        doThrow(unavailable).doNothing().when(entryLoggers.get(0)).flush();
        try {
            failingDirectory.flush();
            fail("Expected the nonterminal flush failure");
        } catch (NoWritableLedgerDirException expected) {
            assertSame(unavailable, expected);
        }
        addEntry(0, 1);
        addEntry(1, 1);
    }

    @Test
    public void healthyDirectoryDrainsAcceptedEntriesAfterAnotherDirectoryFails() throws Exception {
        CheckpointSource checkpointSource = mock(CheckpointSource.class);
        when(checkpointSource.newCheckpoint()).thenReturn(CheckpointSource.Checkpoint.MAX);
        storage.setCheckpointSource(checkpointSource);
        addEntry(1, 1);
        failEntryLogFlush();

        // A rejected normal checkpoint must not turn the healthy directory into a locally
        // failed directory, or prevent its later shutdown drain.
        try {
            otherDirectory.flush();
            fail("Normal flush must still reject the shared terminal failure");
        } catch (EntryLogWriteException expected) {
            assertSame(failure, expected);
        }
        assertRejected(0, failingDirectory);
        assertRejected(1, otherDirectory);

        AtomicLong healthyLocation = new AtomicLong();
        doAnswer(invocation -> {
            healthyLocation.set(otherDirectory.getEntryLocationIndex().getLocation(1, 1));
            return invocation.callRealMethod();
        }).when(entryLoggers.get(1)).close();

        assertShutdownReportsFlushFailure();

        assertTrue(healthyLocation.get() > 0, "The accepted healthy entry must have a persisted index");
        verify(entryLoggers.get(1)).addEntry(eq(1L), any(ByteBuf.class));
        // The failed directory must not attempt to rewrite its poisoned entry log.
        verify(entryLoggers.get(0)).addEntry(eq(0L), any(ByteBuf.class));
        verify(checkpointSource, never()).checkpointComplete(any(), anyBoolean());
    }

    @Test
    public void queuedBackgroundFlushRejectionDoesNotPoisonHealthyShutdown() throws Exception {
        addEntry(1, 1);
        WriteCache fullCache = spy(otherDirectory.writeCache);
        doReturn(false).when(fullCache).put(org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong(), any(ByteBuf.class));
        otherDirectory.writeCache = fullCache;

        Field executorField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        ExecutorService originalExecutor = (ExecutorService) executorField.get(otherDirectory);
        originalExecutor.shutdownNow();
        assertTrue(originalExecutor.awaitTermination(10, TimeUnit.SECONDS));
        ExecutorService flushExecutor = mock(ExecutorService.class);
        when(flushExecutor.awaitTermination(1, TimeUnit.SECONDS)).thenReturn(true);
        executorField.set(otherDirectory, flushExecutor);
        AtomicReference<Runnable> flushTask = new AtomicReference<>();
        CountDownLatch flushQueued = new CountDownLatch(1);
        doAnswer(invocation -> {
            flushTask.set(invocation.getArgument(0));
            flushQueued.countDown();
            return null;
        }).when(flushExecutor).execute(any(Runnable.class));

        Future<?> writer = executor.submit(() -> addEntry(1, 2));
        assertTrue(flushQueued.await(10, TimeUnit.SECONDS));
        failEntryLogFlush();
        assertWriterFailed(writer);
        // Run the previously queued task only after the other directory has failed.
        flushTask.get().run();

        AtomicLong healthyLocation = new AtomicLong();
        doAnswer(invocation -> {
            healthyLocation.set(otherDirectory.getEntryLocationIndex().getLocation(1, 1));
            return invocation.callRealMethod();
        }).when(entryLoggers.get(1)).close();
        assertShutdownReportsFlushFailure();

        assertTrue(healthyLocation.get() > 0, "A global rejection must not prevent the local shutdown drain");
        verify(entryLoggers.get(1)).addEntry(eq(1L), any(ByteBuf.class));
    }

    @Test
    public void interruptedShutdownRetryReportsEarlierDirectoryFailure() throws Exception {
        addEntry(1, 1);
        failEntryLogFlush();

        Field executorField = SingleDirectoryDbLedgerStorage.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        ExecutorService originalExecutor = (ExecutorService) executorField.get(otherDirectory);
        originalExecutor.shutdownNow();
        assertTrue(originalExecutor.awaitTermination(10, TimeUnit.SECONDS));
        ExecutorService flushExecutor = mock(ExecutorService.class);
        executorField.set(otherDirectory, flushExecutor);
        when(flushExecutor.awaitTermination(1, TimeUnit.SECONDS))
                .thenThrow(new InterruptedException("injected")).thenReturn(true);

        assertThrows(InterruptedException.class, storage::shutdown);
        verify(entryLoggers.get(1), never()).close();

        AtomicLong healthyLocation = new AtomicLong();
        doAnswer(invocation -> {
            healthyLocation.set(otherDirectory.getEntryLocationIndex().getLocation(1, 1));
            return invocation.callRealMethod();
        }).when(entryLoggers.get(1)).close();
        assertShutdownReportsFlushFailure();

        assertTrue(healthyLocation.get() > 0);
        verify(entryLoggers.get(0)).close();
    }

    private void failEntryLogFlush() throws Exception {
        doThrow(failure).when(entryLoggers.get(0)).flush();
        try {
            failingDirectory.flush();
            fail("Expected the injected entry-log failure");
        } catch (EntryLogWriteException expected) {
            assertSame(failure, expected);
            flushFailed = true;
        }
    }

    private void assertShutdownReportsFlushFailure() {
        UncheckedIOException shutdownFailure = assertThrows(UncheckedIOException.class, storage::shutdown);
        assertSame(failure, shutdownFailure.getCause());
        flushFailed = false;
    }

    private void replaceOtherWriteCache(WriteCache cache) {
        otherDirectory.writeCache.close();
        otherDirectory.writeCache = cache;
    }

    private void assertRejected(long ledgerId, SingleDirectoryDbLedgerStorage directory) throws Exception {
        ByteBuf entry = newEntry(ledgerId, 1);
        try {
            directory.addEntry(entry);
            fail("A terminal failure must reject subsequent cache admission");
        } catch (EntryLogWriteException expected) {
            assertSame(failure, expected);
            assertEquals(1, entry.refCnt());
        } finally {
            entry.release();
        }
    }

    private void assertWriterFailed(Future<?> writer) throws Exception {
        try {
            writer.get(10, TimeUnit.SECONDS);
            fail("The in-flight write must observe the terminal failure");
        } catch (ExecutionException expected) {
            assertSame(failure, expected.getCause().getCause());
        }
    }

    private void addEntry(long ledgerId, long entryId) {
        ByteBuf entry = newEntry(ledgerId, entryId);
        try {
            storage.addEntry(entry);
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            entry.release();
        }
    }

    private static ByteBuf newEntry(long ledgerId, long entryId) {
        return Unpooled.buffer(24).writeLong(ledgerId).writeLong(entryId).writeLong(entryId - 1);
    }
}

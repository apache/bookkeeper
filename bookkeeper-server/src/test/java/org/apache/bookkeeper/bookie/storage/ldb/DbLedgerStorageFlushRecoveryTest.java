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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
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
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.Bookie.NoLedgerException;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.CheckpointSource;
import org.apache.bookkeeper.bookie.LedgerDirsManager;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.bookie.storage.ldb.KeyValueStorage.Batch;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests recovery of the cache being flushed without losing a newer active cache. */
public class DbLedgerStorageFlushRecoveryTest {
    private static final long MB = 1024 * 1024;

    @TempDir
    Path temporaryFolder;

    @Test
    public void emptyActiveCacheRetriesFailedEntryLogAppend() throws Exception {
        assertEmptyActiveRetry(FailurePoint.ENTRY_LOG_APPEND);
    }

    @Test
    public void emptyActiveCacheRetriesFailedEntryLogFlush() throws Exception {
        assertEmptyActiveRetry(FailurePoint.ENTRY_LOG_FLUSH);
    }

    @Test
    public void emptyActiveCacheRetriesFailedLocationIndexBatch() throws Exception {
        assertEmptyActiveRetry(FailurePoint.LOCATION_INDEX_BATCH);
    }

    @Test
    public void emptyActiveCacheRetriesFailedLedgerIndexFlush() throws Exception {
        assertEmptyActiveRetry(FailurePoint.LEDGER_INDEX_FLUSH);
    }

    private void assertEmptyActiveRetry(FailurePoint failurePoint) throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.add(0, 1);
            NoWritableLedgerDirException failure = fixture.failNext(failurePoint);
            assertSame(failure, assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush));
            assertEquals(0, fixture.storage.writeCache.count());
            assertEquals(1, fixture.pendingCache().count());
            assertTrue(fixture.storage.isFlushRequired(), "The pending cache must still require a flush");
            verify(fixture.checkpointSource, never()).checkpointComplete(any(), anyBoolean());

            fixture.storage.flush();

            assertEquals(0, fixture.storage.writeCache.count());
            assertEquals(0, fixture.pendingCache().count());
            assertFalse(fixture.storage.isFlushRequired());
            assertTrue(fixture.storage.getEntryLocationIndex().getLocation(1, 0) > 0);
            verify(fixture.checkpointSource).checkpointComplete(CheckpointSource.Checkpoint.MAX, true);
        }
    }

    @Test
    public void retryDrainsPendingBeforeNewerActiveEntriesAndIndexes() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.add(0, 1);
            fixture.failNext(FailurePoint.ENTRY_LOG_APPEND);
            assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
            fixture.add(0, 2);
            fixture.add(1, 3);
            assertEquals(1, fixture.pendingCache().count());
            assertEquals(2, fixture.storage.writeCache.count());

            fixture.storage.flush();

            assertEquals(0, fixture.pendingCache().count());
            assertEquals(0, fixture.storage.writeCache.count());
            long latestLocation = fixture.storage.getEntryLocationIndex().getLocation(1, 0);
            assertEquals(Integer.valueOf(2), fixture.valuesByLocation.get(latestLocation));
            long secondLocation = fixture.storage.getEntryLocationIndex().getLocation(1, 1);
            assertEquals(Integer.valueOf(3), fixture.valuesByLocation.get(secondLocation));
            assertEquals(3, fixture.valuesByLocation.size());
            // An empty flush must not resurrect the older replayed copy.
            fixture.storage.flush();
            assertEquals(latestLocation, fixture.storage.getEntryLocationIndex().getLocation(1, 0));
            assertEquals(3, fixture.valuesByLocation.size());
        }
    }

    @Test
    public void repeatedFailureKeepsBothCachesUntilSuccessfulRetry() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.add(0, 1);
            NoWritableLedgerDirException failure = new NoWritableLedgerDirException("still full");
            doThrow(failure).doThrow(failure).doAnswer(fixture::append)
                    .when(fixture.entryLogger).addEntry(anyLong(), any());
            assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
            fixture.add(1, 2);
            assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
            assertEquals(1, fixture.pendingCache().count());
            assertEquals(1, fixture.storage.writeCache.count());
            verify(fixture.checkpointSource, never()).checkpointComplete(any(), anyBoolean());

            fixture.storage.flush();

            assertEquals(0, fixture.pendingCache().count());
            assertEquals(0, fixture.storage.writeCache.count());
            assertTrue(fixture.storage.getEntryLocationIndex().getLocation(1, 0) > 0);
            assertTrue(fixture.storage.getEntryLocationIndex().getLocation(1, 1) > 0);
            verify(fixture.checkpointSource).checkpointComplete(CheckpointSource.Checkpoint.MAX, true);
        }
    }

    @Test
    public void retryDoesNotRestoreDeletedLedgerLocation() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.add(0, 1);
            fixture.failNext(FailurePoint.ENTRY_LOG_APPEND);
            assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
            fixture.storage.deleteLedger(1);

            // Let the asynchronous index removal complete before retrying the pending cache.
            fixture.failNext(FailurePoint.ENTRY_LOG_FLUSH);
            assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
            ScheduledExecutorService cleanupExecutor = (ScheduledExecutorService) fixture.getField("cleanupExecutor");
            cleanupExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
            fixture.storage.flush();

            assertEquals(0, fixture.pendingCache().count());
            assertEquals(0, fixture.storage.getEntryLocationIndex().getLocation(1, 0));
            assertThrows(NoLedgerException.class, () -> fixture.storage.entryExists(1, 0));
        }
    }

    @Test
    public void shutdownDrainsLocalDataWithoutPublishingJournalCheckpoint() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.add(0, 1);
            AtomicLong persistedLocation = new AtomicLong();
            doAnswer(invocation -> {
                persistedLocation.set(fixture.storage.getEntryLocationIndex().getLocation(1, 0));
                return null;
            }).when(fixture.entryLogger).close();

            fixture.storage.shutdown();

            assertTrue(persistedLocation.get() > 0);
            verify(fixture.entryLogger).addEntry(anyLong(), any());
            verify(fixture.entryLogger).flush();
            verify(fixture.checkpointSource, never()).checkpointComplete(any(), anyBoolean());
        }
    }

    @Test
    public void staleCheckpointRetryDoesNotRegressCompletedCheckpoint() throws Exception {
        try (Fixture fixture = new Fixture()) {
            ExecutorService executor = Executors.newSingleThreadExecutor();
            AtomicReference<Thread> checkpointThread = new AtomicReference<>();
            CountDownLatch checkpointCaptured = new CountDownLatch(1);
            when(fixture.checkpointSource.newCheckpoint()).thenAnswer(invocation -> {
                if (Thread.currentThread() == checkpointThread.get()) {
                    checkpointCaptured.countDown();
                    return CheckpointSource.Checkpoint.MIN;
                }
                return CheckpointSource.Checkpoint.MAX;
            });
            Future<?> staleCheckpoint;
            try {
                fixture.storage.flushMutex.lock();
                try {
                    staleCheckpoint = executor.submit(() -> {
                        checkpointThread.set(Thread.currentThread());
                        fixture.storage.checkpoint(CheckpointSource.Checkpoint.MIN);
                        return null;
                    });
                    assertTrue(checkpointCaptured.await(10, TimeUnit.SECONDS));
                    fixture.add(0, 1);
                    fixture.storage.flush();
                    fixture.add(1, 2);
                    fixture.failNext(FailurePoint.ENTRY_LOG_APPEND);
                    assertThrows(NoWritableLedgerDirException.class, fixture.storage::flush);
                } finally {
                    fixture.storage.flushMutex.unlock();
                }

                staleCheckpoint.get(10, TimeUnit.SECONDS);

                assertEquals(0, fixture.pendingCache().count());
                assertTrue(fixture.storage.getEntryLocationIndex().getLocation(1, 1) > 0);
                assertSame(CheckpointSource.Checkpoint.MAX, fixture.getField("lastCheckpoint"));
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    private enum FailurePoint {
        ENTRY_LOG_APPEND, ENTRY_LOG_FLUSH, LOCATION_INDEX_BATCH, LEDGER_INDEX_FLUSH
    }

    private final class Fixture implements AutoCloseable {
        private final EntryLogger entryLogger = mock(EntryLogger.class);
        private final CheckpointSource checkpointSource = mock(CheckpointSource.class);
        private final Map<Long, Integer> valuesByLocation = new HashMap<>();
        private final AtomicLong nextLocation = new AtomicLong(100);
        private final SingleDirectoryDbLedgerStorage storage;

        private Fixture() throws Exception {
            File directory = Files.createTempDirectory(temporaryFolder, "ledger").toFile();
            BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(directory));
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            conf.setAdvertisedAddress("127.0.0.1");
            conf.setAllowLoopback(true);
            conf.setLedgerDirNames(new String[] {directory.getAbsolutePath()});
            DiskChecker checker = new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold());
            LedgerDirsManager dirs = new LedgerDirsManager(conf, conf.getLedgerDirs(), checker);
            storage = new SingleDirectoryDbLedgerStorage(conf, mock(LedgerManager.class), dirs, dirs,
                    entryLogger, NullStatsLogger.INSTANCE, ByteBufAllocator.DEFAULT, MB, MB, 1, 1024);
            when(checkpointSource.newCheckpoint()).thenReturn(CheckpointSource.Checkpoint.MAX);
            storage.setCheckpointSource(checkpointSource);
            storage.setMasterKey(1, new byte[] {1});
            doAnswer(this::append).when(entryLogger).addEntry(anyLong(), any());
        }

        private Object append(org.mockito.invocation.InvocationOnMock invocation) {
            ByteBuf entry = invocation.getArgument(1);
            long location = nextLocation.incrementAndGet();
            valuesByLocation.put(location, (int) entry.getUnsignedByte(entry.readerIndex() + 24));
            return location;
        }

        private void add(long entryId, int value) throws Exception {
            ByteBuf entry = Unpooled.buffer(25).writeLong(1).writeLong(entryId).writeLong(entryId).writeByte(value);
            try {
                storage.addEntry(entry);
            } finally {
                entry.release();
            }
        }

        private WriteCache pendingCache() throws Exception {
            return (WriteCache) getField("writeCacheBeingFlushed");
        }

        private Object getField(String name) throws Exception {
            Field field = SingleDirectoryDbLedgerStorage.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(storage);
        }

        private void setField(String name, Object value) throws Exception {
            Field field = SingleDirectoryDbLedgerStorage.class.getDeclaredField(name);
            field.setAccessible(true);
            field.set(storage, value);
        }

        private NoWritableLedgerDirException failNext(FailurePoint point) throws Exception {
            NoWritableLedgerDirException failure = new NoWritableLedgerDirException("temporary " + point);
            switch (point) {
                case ENTRY_LOG_APPEND:
                    doThrow(failure).doAnswer(this::append).when(entryLogger).addEntry(anyLong(), any());
                    break;
                case ENTRY_LOG_FLUSH:
                    doThrow(failure).doNothing().when(entryLogger).flush();
                    break;
                case LOCATION_INDEX_BATCH:
                    EntryLocationIndex index = spy(storage.getEntryLocationIndex());
                    setField("entryLocationIndex", index);
                    AtomicBoolean firstBatch = new AtomicBoolean(true);
                    doAnswer(invocation -> {
                        Batch batch = (Batch) invocation.callRealMethod();
                        if (firstBatch.getAndSet(false)) {
                            Batch failedBatch = mock(Batch.class, delegatesTo(batch));
                            doThrow(failure).when(failedBatch).flush();
                            return failedBatch;
                        }
                        return batch;
                    }).when(index).newBatch();
                    break;
                case LEDGER_INDEX_FLUSH:
                    LedgerMetadataIndex ledgerIndex = spy((LedgerMetadataIndex) getField("ledgerIndex"));
                    setField("ledgerIndex", ledgerIndex);
                    doThrow(failure).doCallRealMethod().when(ledgerIndex).flush();
                    break;
                default:
                    throw new AssertionError(point);
            }
            return failure;
        }

        @Override
        public void close() throws InterruptedException {
            storage.shutdown();
        }
    }
}

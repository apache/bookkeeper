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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.CheckpointSource.Checkpoint;
import org.apache.bookkeeper.bookie.LedgerDirsManager.LedgerDirsListener;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that sorted storage stops writing and completing checkpoints after a fatal entry log failure.
 */
public class SortedLedgerStorageFatalTest {

    @TempDir
    Path tempDir;

    @Test
    public void testFatalShutdownPersistsHealthyMemtableEntriesWithoutJournalData() throws Exception {
        File ledgerDir = Files.createDirectory(tempDir.resolve("ledger")).toFile();
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setReadOnlyModeEnabled(true);
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        conf.setEntryLogPerLedgerEnabled(true);
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setJournalWriteData(false);
        conf.setJournalFlushWhenQueueEmpty(true);
        conf.setFlushInterval((int) TimeUnit.HOURS.toMillis(1));
        conf.setGcWaitTime(TimeUnit.HOURS.toMillis(1));
        conf.setJournalDirName(Files.createDirectory(tempDir.resolve("journal")).toString());
        conf.setLedgerDirNames(new String[] {ledgerDir.getPath()});

        File lastMark = new File(BookieImpl.getCurrentDirectory(ledgerDir), "lastMark");
        FileChannel forceFailedFile;
        TestBookieImpl bookie = new TestBookieImpl(conf);
        try {
            bookie.start();
            assertTrue(bookie.isRunning());
            addAcknowledgedEntry(bookie, 1, 0, Integer.BYTES);
            addAcknowledgedEntry(bookie, 2, 0, Integer.BYTES);
            addAcknowledgedEntry(bookie, 3, 0, Integer.BYTES);
            Journal journal = bookie.journals.get(0);
            forceJournal(bookie, 2);
            bookie.syncThread.requestFlush().get(10, TimeUnit.SECONDS);
            byte[] originalCheckpoint = Files.readAllBytes(lastMark.toPath());
            LogMark originalMark = new LogMark(journal.getLastLogMark().getCurMark());

            SortedLedgerStorage storage = (SortedLedgerStorage) bookie.getLedgerStorage();
            EntryLogManagerForEntryLogPerLedger manager =
                    (EntryLogManagerForEntryLogPerLedger) storage.getEntryLogger().getEntryLogManager();
            DefaultEntryLogger.BufferedLogChannel failedLog = manager.getCurrentLogForLedger(1);
            DefaultEntryLogger.BufferedLogChannel healthyLog = manager.getCurrentLogForLedger(2);
            DefaultEntryLogger.BufferedLogChannel forceFailedLog = manager.getCurrentLogForLedger(3);
            long healthyLogPosition = healthyLog.position();
            FileChannel originalFile = failedLog.fileChannel;
            FileChannel failedFile = interceptFileChannel(failedLog);
            IOException writeFailure = new IOException("injected snapshot write failure");
            AtomicInteger writes = new AtomicInteger();
            doAnswer(invocation -> {
                if (writes.incrementAndGet() == 1) {
                    throw writeFailure;
                }
                return originalFile.write(invocation.getArgument(0, ByteBuffer.class));
            }).when(failedFile).write(any(ByteBuffer.class));
            forceFailedFile = interceptFileChannel(forceFailedLog);
            doThrow(new IOException("injected final force failure")).when(forceFailedFile).force(anyBoolean());

            // Put ledger 2 in both tables, with ledger 1 failing in the earlier snapshot.
            addAcknowledgedEntry(bookie, 1, 1, conf.getWriteBufferBytes());
            addAcknowledgedEntry(bookie, 2, 1, Integer.BYTES);
            Checkpoint checkpoint = storage.memTable.snapshot();
            assertTrue(checkpoint != null);
            addAcknowledgedEntry(bookie, 2, 2, Integer.BYTES);
            addAcknowledgedEntry(bookie, 3, 1, Integer.BYTES);
            addAcknowledgedEntry(bookie, 4, 0, Integer.BYTES);
            forceJournal(bookie, 4);
            assertTrue(journal.getLastLogMark().getCurMark().compare(originalMark) > 0);
            assertEquals(healthyLogPosition, healthyLog.position());

            storage.onSizeLimitReached(checkpoint);
            await().atMost(10, TimeUnit.SECONDS).until(() -> bookie.getExitCode() == ExitCode.BOOKIE_EXCEPTION);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.shutdown());
            verify(failedFile, times(1)).write(any(ByteBuffer.class));
            verify(failedFile, never()).force(anyBoolean());
            assertArrayEquals(originalCheckpoint, Files.readAllBytes(lastMark.toPath()));
        } finally {
            bookie.shutdown();
        }

        TestBookieImpl reopened = new TestBookieImpl(conf);
        try {
            reopened.start();
            assertTrue(reopened.isRunning());
            assertEntryReadable(reopened, 2, 0);
            assertEntryReadable(reopened, 2, 2);
            assertEntryReadable(reopened, 2, 1);
            assertEntryReadable(reopened, 4, 0);
            assertEntryReadable(reopened, 3, 0);
            assertThrows(Bookie.NoEntryException.class, () -> reopened.readEntry(3, 1));
        } finally {
            reopened.shutdown();
        }
        verify(forceFailedFile).force(anyBoolean());
    }

    private static FileChannel interceptFileChannel(DefaultEntryLogger.BufferedLogChannel log)
            throws ReflectiveOperationException {
        FileChannel file = mock(FileChannel.class, delegatesTo(log.fileChannel));
        Field field = BufferedChannelBase.class.getDeclaredField("fileChannel");
        field.setAccessible(true);
        field.set(log, file);
        return file;
    }

    private static void addAcknowledgedEntry(BookieImpl bookie, long ledgerId, long entryId, int payloadSize)
            throws Exception {
        ByteBuf entry = Unpooled.buffer(3 * Long.BYTES + payloadSize)
                .writeLong(ledgerId).writeLong(entryId).writeLong(entryId - 1).writeInt(1234);
        entry.writeZero(payloadSize - Integer.BYTES);
        CompletableFuture<Integer> result = new CompletableFuture<>();
        bookie.addEntry(entry, false, (rc, lid, eid, address, ctx) -> result.complete(rc), null, new byte[] {1});
        assertEquals(0, result.get(10, TimeUnit.SECONDS).intValue());
    }

    private static void forceJournal(BookieImpl bookie, long ledgerId) throws Exception {
        CompletableFuture<Integer> result = new CompletableFuture<>();
        bookie.forceLedger(ledgerId, (rc, lid, eid, address, ctx) -> result.complete(rc), null);
        assertEquals(0, result.get(10, TimeUnit.SECONDS).intValue());
    }

    private static void assertEntryReadable(BookieImpl bookie, long ledgerId, long entryId) throws Exception {
        ByteBuf entry = bookie.readEntry(ledgerId, entryId);
        try {
            assertEquals(ledgerId, entry.readLong());
            assertEquals(entryId, entry.readLong());
            assertEquals(entryId - 1, entry.readLong());
            assertEquals(1234, entry.readInt());
        } finally {
            entry.release();
        }
    }

    @Test
    public void testFatalEntryLogWriteFailureShutsDownBookie() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            EntryLogWriteException failure = newFailure();
            addEntry(fixture.sorted, 0);
            fixture.sorted.memTable.snapshot();
            doThrow(failure).when(fixture.interleaved).processEntry(anyLong(), anyLong(), any(), anyBoolean());

            // The shared failure must be visible before the shutdown handler is notified.
            AtomicReference<EntryLogWriteException> failureAtShutdown = new AtomicReference<>();
            doAnswer(invocation -> {
                failureAtShutdown.set(assertThrows(EntryLogWriteException.class, fixture.sorted::flush));
                return null;
            }).when(fixture.shutdownHandler).shutdown(ExitCode.BOOKIE_EXCEPTION);

            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitFlush();

            verify(fixture.shutdownHandler).shutdown(ExitCode.BOOKIE_EXCEPTION);
            assertSame(failure, failureAtShutdown.get());
            verify(fixture.stateManager, never()).transitionToReadOnlyMode();
            verify(fixture.entryLogger, never()).commitEntryMemTableFlush();
            assertRejected(fixture.sorted, failure);
        }
    }

    @Test
    public void testCheckpointPreparationFailureIsTerminal() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            EntryLogWriteException failure = newFailure();
            addEntry(fixture.sorted, 0);
            doThrow(failure).when(fixture.entryLogger).prepareSortedLedgerStorageCheckpoint(anyLong());

            assertSame(failure, assertThrows(EntryLogWriteException.class,
                    () -> fixture.sorted.checkpoint(Checkpoint.MAX)));

            // A later error must not replace the first failure that made the writer unsafe.
            fixture.sorted.memTable.recordFatalEntryLogWriteFailure(newFailure());
            assertRejected(fixture.sorted, failure);
            verify(fixture.interleaved, never()).checkpoint(any());
            verify(fixture.shutdownHandler, never()).shutdown(anyInt());
        }
    }

    @Test
    public void testUnderlyingCheckpointFailureIsTerminal() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            EntryLogWriteException failure = newFailure();
            doThrow(failure).when(fixture.interleaved).checkpoint(any());

            assertSame(failure, assertThrows(EntryLogWriteException.class,
                    () -> fixture.sorted.checkpoint(Checkpoint.MAX)));

            assertRejected(fixture.sorted, failure);
            verify(fixture.interleaved).checkpoint(Checkpoint.MAX);
        }
    }

    @Test
    public void testUnderlyingFlushFailureIsTerminal() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            EntryLogWriteException failure = newFailure();
            doThrow(failure).when(fixture.interleaved).flush();

            assertSame(failure, assertThrows(EntryLogWriteException.class, fixture.sorted::flush));

            assertRejected(fixture.sorted, failure);
            verify(fixture.interleaved).flush();
        }
    }

    @Test
    public void testMemTableFlushCommitFailureIsTerminal() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            EntryLogWriteException failure = newFailure();
            when(fixture.entryLogger.commitEntryMemTableFlush()).thenThrow(failure);

            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitFlush();

            verify(fixture.shutdownHandler).shutdown(ExitCode.BOOKIE_EXCEPTION);
            verify(fixture.interleaved.checkpointer, never()).startCheckpoint(any());
            assertRejected(fixture.sorted, failure);
        }
    }

    @Test
    public void testOrdinaryCheckpointIOExceptionCanBeRetried() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            IOException failure = new IOException("temporary checkpoint failure");
            doThrow(failure).doNothing().when(fixture.entryLogger)
                    .prepareSortedLedgerStorageCheckpoint(anyLong());

            assertSame(failure, assertThrows(IOException.class,
                    () -> fixture.sorted.checkpoint(Checkpoint.MAX)));

            addEntry(fixture.sorted, 0);
            fixture.sorted.checkpoint(Checkpoint.MAX);
            fixture.sorted.flush();
            verify(fixture.interleaved).checkpoint(Checkpoint.MAX);
            verify(fixture.shutdownHandler, never()).shutdown(anyInt());
        }
    }

    @Test
    public void testNoWritableDirectoryRemainsRecoverable() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            NoWritableLedgerDirException failure = new NoWritableLedgerDirException("all disks full");
            doThrow(failure).doNothing().when(fixture.interleaved).flush();

            assertSame(failure, assertThrows(NoWritableLedgerDirException.class, fixture.sorted::flush));

            addEntry(fixture.sorted, 0);
            fixture.sorted.flush();
            fixture.sorted.checkpoint(Checkpoint.MAX);
            verify(fixture.shutdownHandler, never()).shutdown(anyInt());
        }
    }

    @Test
    public void testOrdinaryAsyncIOExceptionCanBeRetried() throws Exception {
        try (StorageFixture fixture = new StorageFixture()) {
            when(fixture.entryLogger.commitEntryMemTableFlush())
                    .thenThrow(new IOException("temporary flush failure")).thenReturn(true);

            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitFlush();
            verify(fixture.stateManager).transitionToReadOnlyMode();

            addEntry(fixture.sorted, 0);
            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitFlush();
            fixture.sorted.flush();
            verify(fixture.interleaved.checkpointer).startCheckpoint(Checkpoint.MAX);
            verify(fixture.shutdownHandler, never()).shutdown(anyInt());
        }
    }

    @Test
    public void testQueuedCheckpointsDoNotCompleteAfterFailedRotation() throws Exception {
        runQueuedCheckpoints(true);
    }

    @Test
    public void testQueuedCheckpointsCompleteWithHealthyRotation() throws Exception {
        runQueuedCheckpoints(false);
    }

    @Test
    public void testConcurrentCheckpointCannotPassFailedAsyncRotation() throws Exception {
        runConcurrentCheckpoint(true);
    }

    @Test
    public void testConcurrentCheckpointCompletesAfterHealthyAsyncRotation() throws Exception {
        runConcurrentCheckpoint(false);
    }

    private void runConcurrentCheckpoint(boolean failRotation) throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        File ledgerDir = Files.createTempDirectory(tempDir, "ledger").toFile();
        conf.setLedgerDirNames(new String[] { ledgerDir.toString() });
        conf.setEntryLogFilePreAllocationEnabled(false);
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));
        LedgerDirsManager dirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        InterleavedLedgerStorage interleaved = new InterleavedLedgerStorage();
        SortedLedgerStorage sorted = new SortedLedgerStorage(interleaved);
        TestCheckpointSource source = new TestCheckpointSource();
        sorted.initialize(conf, null, dirsManager, dirsManager,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);
        sorted.setCheckpointSource(source);
        // Only the explicitly submitted checkpoint should advance this test's source.
        sorted.setCheckpointer(Checkpointer.NULL);
        BookieStateManager stateManager = mock(BookieStateManager.class);
        StateManager.ShutdownHandler shutdownHandler = mock(StateManager.ShutdownHandler.class);
        when(stateManager.getShutdownHandler()).thenReturn(shutdownHandler);
        sorted.setStateManager(stateManager);
        LedgerDirsListener listener = mock(LedgerDirsListener.class);
        SyncThread sync = new SyncThread(conf, listener, sorted, source, NullStatsLogger.INSTANCE);
        CountDownLatch commitEntered = new CountDownLatch(1);
        CountDownLatch finishCommit = new CountDownLatch(1);
        CountDownLatch checkpointPreparing = new CountDownLatch(1);
        CountDownLatch asyncFinished = new CountDownLatch(1);
        CountDownLatch fatalNotified = new CountDownLatch(1);
        CountDownLatch finishFatalNotification = new CountDownLatch(1);
        CountDownLatch fatalNotificationFinished = new CountDownLatch(1);
        AtomicReference<Throwable> asyncFailure = new AtomicReference<>();
        AtomicReference<Thread> checkpointThread = new AtomicReference<>();
        Future<?> checkpoint = null;
        Future<?> asyncCompletion = null;
        try {
            doAnswer(invocation -> {
                fatalNotified.countDown();
                try {
                    // Only the test's finally block may release the callback.
                    finishFatalNotification.await();
                } catch (Error | InterruptedException failure) {
                    asyncFailure.compareAndSet(null, failure);
                    if (failure instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw failure;
                } finally {
                    fatalNotificationFinished.countDown();
                }
                return null;
            }).when(shutdownHandler).shutdown(ExitCode.BOOKIE_EXCEPTION);
            DefaultEntryLogger logger = spy(sorted.getEntryLogger());
            interleaved.entryLogger = logger;
            doAnswer(invocation -> {
                commitEntered.countDown();
                try {
                    finishCommit.await();
                } catch (Error | InterruptedException failure) {
                    asyncFailure.compareAndSet(null, failure);
                    if (failure instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw failure;
                }
                if (failRotation) {
                    EntryLogManagerBase manager = (EntryLogManagerBase) logger.getEntryLogManager();
                    manager.getCurrentLogForLedger(9L).fileChannel.close();
                }
                return invocation.callRealMethod();
            }).when(logger).commitEntryMemTableFlush();
            doAnswer(invocation -> {
                checkpointPreparing.countDown();
                CountDownLatch commitFinished = failRotation ? fatalNotified : asyncFinished;
                assertTrue(commitFinished.await(10, TimeUnit.SECONDS), "async commit must finish");
                return invocation.callRealMethod();
            }).when(logger).prepareSortedLedgerStorageCheckpoint(anyLong());
            sorted.setMasterKey(9L, new byte[0]);
            addEntry(sorted, 1);
            sorted.memTable.snapshot();
            sorted.onSizeLimitReached(Checkpoint.MAX);
            asyncCompletion = sorted.getScheduler().submit(asyncFinished::countDown);
            assertTrue(commitEntered.await(10, TimeUnit.SECONDS), "async flush must reach commit");

            checkpoint = sync.getExecutor().submit(() -> {
                checkpointThread.set(Thread.currentThread());
                sync.checkpoint(Checkpoint.MAX);
            });
            // Without storage-level serialization the checkpoint passes its initial fatal check
            // and reaches prepare(0). With serialization it waits at the storage monitor instead.
            await().atMost(10, TimeUnit.SECONDS).until(() -> checkpointPreparing.getCount() == 0
                    || (checkpointThread.get() != null
                        && checkpointThread.get().getState() == Thread.State.BLOCKED));
            finishCommit.countDown();
            CountDownLatch commitFinished = failRotation ? fatalNotified : asyncFinished;
            assertTrue(commitFinished.await(10, TimeUnit.SECONDS), "async commit must finish");
            // A shutdown handler may wait for other threads; checkpoints must reject without
            // waiting for that handler to return and release the storage monitor.
            checkpoint.get(5, TimeUnit.SECONDS);

            if (failRotation) {
                assertEquals(1, finishFatalNotification.getCount(),
                        "fatal notification must still await the test's release");
                assertEquals(1, fatalNotificationFinished.getCount(),
                        "checkpoint must return while the shutdown callback is blocked");
                assertFalse(asyncCompletion.isDone(), "async flush must still await the shutdown callback");
                verify(shutdownHandler).shutdown(ExitCode.BOOKIE_EXCEPTION);
                assertEquals(0, source.completed.get(), "concurrent checkpoint must not cross the failed active log");
                verify(listener).fatalError();
                EntryLogWriteException failure = assertThrows(EntryLogWriteException.class, sorted::flush);
                assertRejected(sorted, failure);
            } else {
                verify(shutdownHandler, never()).shutdown(anyInt());
                verify(listener, never()).fatalError();
                assertEquals(1, source.completed.get());
                addEntry(sorted, 2);
                sorted.flush();
            }
        } finally {
            finishCommit.countDown();
            finishFatalNotification.countDown();
            asyncFinished.countDown();
            try {
                awaitConcurrentTasks(asyncFailure, checkpoint, asyncCompletion);
            } finally {
                try {
                    sync.shutdown();
                } finally {
                    sorted.shutdown();
                }
            }
        }
    }

    private static void awaitConcurrentTasks(AtomicReference<Throwable> asyncFailure, Future<?>... tasks) {
        for (Future<?> task : tasks) {
            if (task != null) {
                try {
                    task.get(5, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    asyncFailure.compareAndSet(null, failure);
                }
            }
        }
        if (asyncFailure.get() != null) {
            throw new AssertionError("asynchronous test task failed", asyncFailure.get());
        }
    }

    private void runQueuedCheckpoints(boolean failRotation) throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        File ledgerDir = Files.createTempDirectory(tempDir, "ledger").toFile();
        conf.setLedgerDirNames(new String[] { ledgerDir.toString() });
        conf.setEntryLogFilePreAllocationEnabled(false);
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));
        LedgerDirsManager dirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        SortedLedgerStorage sorted = new SortedLedgerStorage();
        TestCheckpointSource source = new TestCheckpointSource();
        LedgerDirsListener listener = mock(LedgerDirsListener.class);
        sorted.initialize(conf, null, dirsManager, dirsManager,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);
        sorted.setCheckpointSource(source);
        SyncThread sync = new SyncThread(conf, listener, sorted, source, NullStatsLogger.INSTANCE);
        sorted.setCheckpointer(sync);
        sync.suspendSync();
        try {
            DefaultEntryLogger logger = sorted.getEntryLogger();
            ByteBuf seed = newEntry(0);
            try {
                logger.addEntry(9L, seed);
            } finally {
                seed.release();
            }
            sorted.setMasterKey(9L, new byte[0]);
            addEntry(sorted, 1);

            // Real rotation callbacks queue two checkpoints while SyncThread is suspended.
            EntryLogManagerBase manager = (EntryLogManagerBase) logger.getEntryLogManager();
            manager.createNewLog(9L);
            manager.createNewLog(9L);
            assertEquals(3, source.marks.get());
            if (failRotation) {
                // The first checkpoint drains the memtable, then fails while preparing its rotation.
                manager.getCurrentLogForLedger(9L).fileChannel.close();
            }

            sync.resumeSync();
            sync.getExecutor().submit(() -> { }).get(10, TimeUnit.SECONDS);

            if (failRotation) {
                verify(listener, times(2)).fatalError();
                assertEquals(0, source.completed.get(), "queued checkpoint must not advance the journal mark");
                EntryLogWriteException failure = assertThrows(EntryLogWriteException.class, sorted::flush);
                assertRejected(sorted, failure);
            } else {
                verify(listener, never()).fatalError();
                assertTrue(source.completed.get() >= 2, "healthy rotation should complete both queued checkpoints");
                addEntry(sorted, 2);
                sorted.flush();
            }
        } finally {
            sync.resumeSync();
            try {
                sync.shutdown();
            } finally {
                sorted.shutdown();
            }
        }
    }

    private static EntryLogWriteException newFailure() {
        return new EntryLogWriteException("injected", new IOException("disk error"));
    }

    private static ByteBuf newEntry(long entryId) {
        return Unpooled.buffer(3 * Long.BYTES).writeLong(9L).writeLong(entryId).writeLong(entryId);
    }

    private static void addEntry(SortedLedgerStorage sorted, long entryId) throws IOException {
        ByteBuf entry = newEntry(entryId);
        try {
            sorted.addEntry(entry);
        } finally {
            entry.release();
        }
    }

    private static void assertRejected(SortedLedgerStorage sorted, EntryLogWriteException failure) {
        assertSame(failure, assertThrows(EntryLogWriteException.class, sorted::flush));
        assertSame(failure, assertThrows(EntryLogWriteException.class, () -> sorted.checkpoint(Checkpoint.MAX)));
        assertSame(failure, assertThrows(EntryLogWriteException.class, () -> addEntry(sorted, 100)));
    }

    private static final class TestCheckpoint implements Checkpoint {
        private final int mark;

        private TestCheckpoint(int mark) {
            this.mark = mark;
        }

        @Override
        public int compareTo(Checkpoint other) {
            if (other == Checkpoint.MAX) {
                return -1;
            }
            if (other == Checkpoint.MIN) {
                return 1;
            }
            return Integer.compare(mark, ((TestCheckpoint) other).mark);
        }
    }

    private static final class TestCheckpointSource implements CheckpointSource {
        private final AtomicInteger marks = new AtomicInteger();
        private final AtomicInteger completed = new AtomicInteger();

        @Override
        public Checkpoint newCheckpoint() {
            return new TestCheckpoint(marks.incrementAndGet());
        }

        @Override
        public void checkpointComplete(Checkpoint checkpoint, boolean compact) {
            completed.incrementAndGet();
        }
    }

    private static final class StorageFixture implements AutoCloseable {
        private final InterleavedLedgerStorage interleaved = mock(InterleavedLedgerStorage.class);
        private final DefaultEntryLogger entryLogger = mock(DefaultEntryLogger.class);
        private final BookieStateManager stateManager = mock(BookieStateManager.class);
        private final StateManager.ShutdownHandler shutdownHandler = mock(StateManager.ShutdownHandler.class);
        private final SortedLedgerStorage sorted = new SortedLedgerStorage(interleaved);

        private StorageFixture() throws IOException {
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            interleaved.ledgerCache = mock(LedgerCache.class);
            interleaved.checkpointer = mock(Checkpointer.class);
            when(interleaved.getEntryLogger()).thenReturn(entryLogger);
            when(stateManager.getShutdownHandler()).thenReturn(shutdownHandler);
            sorted.initialize(conf, null, null, null, NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);
            sorted.setCheckpointSource(CheckpointSource.DEFAULT);
            sorted.setStateManager(stateManager);
        }

        private void awaitFlush() throws Exception {
            sorted.getScheduler().submit(() -> { }).get(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws InterruptedException {
            sorted.shutdown();
        }
    }
}

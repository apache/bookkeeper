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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.LedgerDirsManager.LedgerDirsListener;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Exercises fatal entry log failures during journal replay.
 */
public class BookieSortedReplayFatalTest {
    @TempDir
    Path tempDir;

    @Test
    public void testFatalFlushUnblocksJournalReplayAndCleansUp() throws Exception {
        assertFatalFlushUnblocksJournalReplayAndCleansUp(false);
    }

    @Test
    public void testFatalFlushUnblocksInterruptedJournalReplayAndCleansUp() throws Exception {
        assertFatalFlushUnblocksJournalReplayAndCleansUp(true);
    }

    @Test
    public void testFatalForceOnStartupRetryAbortsRegistration() throws Exception {
        File journalDirectory = Files.createDirectory(tempDir.resolve("journal")).toFile();
        File ledgerDirectory = Files.createDirectory(tempDir.resolve("ledgers")).toFile();
        File currentJournalDirectory = BookieImpl.getCurrentDirectory(journalDirectory);
        BookieImpl.checkDirectoryStructure(currentJournalDirectory);
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDirectory));
        writeJournal(currentJournalDirectory, 1);

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setJournalDirName(journalDirectory.getPath());
        conf.setLedgerDirNames(new String[] { ledgerDirectory.getPath() });
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setReadOnlyModeEnabled(true);

        TestBookieImpl bookie = new TestBookieImpl(new TestBookieImpl.ResourceBuilder(conf)
                .withRegistrationManager(mock(RegistrationManager.class)).build());
        SortedLedgerStorage sorted = (SortedLedgerStorage) bookie.getLedgerStorage();
        InterleavedLedgerStorage storage = (InterleavedLedgerStorage) sorted.getUnderlyingLedgerStorage();
        LedgerCache ledgerCache = spy(storage.ledgerCache);
        AtomicInteger indexFlushes = new AtomicInteger();
        AtomicBoolean failedForce = new AtomicBoolean();
        try {
            Field fileChannel = BufferedChannelBase.class.getDeclaredField("fileChannel");
            fileChannel.setAccessible(true);
            doAnswer(invocation -> {
                if (indexFlushes.incrementAndGet() == 1) {
                    // The first flush appends the replayed entry before the index runs out of space.
                    assertTrue(sorted.memTable.isEmpty());
                    EntryLogManagerBase logManager = (EntryLogManagerBase) sorted.getEntryLogger().getEntryLogManager();
                    DefaultEntryLogger.BufferedLogChannel active = logManager.getCurrentLogForLedger(1L);
                    FileChannel channel = mock(FileChannel.class, delegatesTo(active.fileChannel));
                    doAnswer(force -> {
                        failedForce.set(true);
                        throw new IOException("injected force failure on startup retry");
                    }).when(channel).force(anyBoolean());
                    fileChannel.set(active, channel);
                    throw new NoWritableLedgerDirException("injected temporary index directory exhaustion");
                }
                return invocation.callRealMethod();
            }).when(ledgerCache).flushLedger(true);
            storage.ledgerCache = ledgerCache;

            bookie.start();

            assertEquals(2, indexFlushes.get(), "startup should retry the recoverable index flush");
            assertTrue(failedForce.get(), "the retry should reach the entry log force");
            assertFalse(bookie.isRunning(), "fatal force failure must abort startup");
            // The earlier read-only transition may register directly. Only normal startup sets this flag.
            assertFalse(bookie.getStateManager().isRegistered(), "startup must not complete registration");
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
        } finally {
            bookie.shutdown();
        }
    }

    @Test
    public void testSortedCompactionFailureDuringReplayAbortsStartup() throws Exception {
        assertCompactionFailureDuringReplayAbortsStartup(SortedLedgerStorage.class);
    }

    @Test
    public void testInterleavedCompactionFailureDuringReplayAbortsStartup() throws Exception {
        assertCompactionFailureDuringReplayAbortsStartup(InterleavedLedgerStorage.class);
    }

    private void assertCompactionFailureDuringReplayAbortsStartup(Class<? extends LedgerStorage> storageClass)
            throws Exception {
        File journalDirectory = Files.createDirectory(tempDir.resolve("journal")).toFile();
        File ledgerDirectory = Files.createDirectory(tempDir.resolve("ledgers")).toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDirectory));
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDirectory));
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setJournalDirName(journalDirectory.getPath());
        conf.setLedgerDirNames(new String[] { ledgerDirectory.getPath() });
        conf.setLedgerStorageClass(storageClass.getName());
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setFlushIntervalInBytes(1);

        // Create a real source log before startup, as an earlier bookie process would.
        EntryLogMetadata sourceMetadata;
        try (DefaultEntryLogger sourceLogger = new DefaultEntryLogger(conf)) {
            ByteBuf sourceEntry = Unpooled.buffer().writeLong(900L).writeLong(0L).writeLong(0L);
            try {
                sourceLogger.addEntry(900L, sourceEntry);
            } finally {
                sourceEntry.release();
            }
            sourceLogger.flush();
            long sourceLogId = ((EntryLogManagerBase) sourceLogger.getEntryLogManager())
                    .getCurrentLogForLedger(900L).getLogId();
            sourceMetadata = sourceLogger.getEntryLogMetadata(sourceLogId, null);
        }

        AtomicBoolean failureInjected = new AtomicBoolean();
        AtomicBoolean replayCompleted = new AtomicBoolean();
        TestBookieImpl bookie = new TestBookieImpl(conf) {
            @Override
            void readJournal() throws IOException, BookieException {
                LedgerStorage storage = getLedgerStorage();
                DefaultEntryLogger logger = storage instanceof SortedLedgerStorage
                        ? ((SortedLedgerStorage) storage).getEntryLogger()
                        : ((InterleavedLedgerStorage) storage).getEntryLogger();
                EntryLogCompactor compactor = new EntryLogCompactor(conf, logger,
                        (CompactableLedgerStorage) storage, logId -> { });
                assertFalse(compactor.compact(sourceMetadata), "a failed live writer must abort compaction");
                assertTrue(failureInjected.get(), "compaction must fail while writing the destination log");
                // Empty replay leaves ILS.somethingWritten false: its startup flush can skip this writer.
                super.readJournal();
                replayCompleted.set(true);
            }
        };
        LedgerStorage storage = bookie.getLedgerStorage();
        DefaultEntryLogger logger = storage instanceof SortedLedgerStorage
                ? ((SortedLedgerStorage) storage).getEntryLogger()
                : ((InterleavedLedgerStorage) storage).getEntryLogger();
        AtomicInteger customFatalNotifications = new AtomicInteger();
        logger.setFatalErrorListener(new LedgerDirsListener() {
            @Override
            public void fatalError() {
                customFatalNotifications.incrementAndGet();
            }
        });
        try {
            ByteBuf seed = Unpooled.buffer().writeLong(900L).writeLong(1L).writeLong(0L);
            try {
                logger.addEntry(900L, seed);
            } finally {
                seed.release();
            }
            DefaultEntryLogger.BufferedLogChannel active =
                    ((EntryLogManagerBase) logger.getEntryLogManager()).getCurrentLogForLedger(900L);
            FileChannel original = active.fileChannel;
            FileChannel channel = mock(FileChannel.class, delegatesTo(original));
            doAnswer(invocation -> {
                failureInjected.set(true);
                throw new IOException("injected entry log write failure during compaction");
            }).when(channel).write(any(ByteBuffer.class));
            Field fileChannel = BufferedChannelBase.class.getDeclaredField("fileChannel");
            fileChannel.setAccessible(true);
            fileChannel.set(active, channel);

            bookie.start();

            assertEquals(1, customFatalNotifications.get(),
                    "compaction must preserve the caller's fatal error listener");
            assertTrue(replayCompleted.get(), "startup must finish replay after the compactor reports its fatal error");
            assertThrows(IOException.class, active::checkWritable);
            assertFalse(bookie.isRunning(), "fatal compaction during replay must abort bookie startup");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
                assertFalse(original.isOpen(), "failed startup must close the live entry log");
                if (storage instanceof SortedLedgerStorage) {
                    assertTrue(((SortedLedgerStorage) storage).getScheduler().isTerminated(),
                            "failed startup must stop the sorted flusher");
                }
            });
        } finally {
            bookie.shutdown();
        }
    }

    private void assertFatalFlushUnblocksJournalReplayAndCleansUp(boolean interruptReplay) throws Exception {
        File journalDirectory = Files.createDirectory(tempDir.resolve("journal")).toFile();
        File ledgerDirectory = Files.createDirectory(tempDir.resolve("ledgers")).toFile();
        File currentJournalDirectory = BookieImpl.getCurrentDirectory(journalDirectory);
        BookieImpl.checkDirectoryStructure(currentJournalDirectory);
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDirectory));
        writeJournal(currentJournalDirectory, 40);

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setJournalDirName(journalDirectory.getPath());
        conf.setLedgerDirNames(new String[] { ledgerDirectory.getPath() });
        conf.setLedgerStorageClass(SortedLedgerStorage.class.getName());
        conf.setSkipListSizeLimit(256);
        conf.setFlushIntervalInBytes(1);

        TestBookieImpl bookie = new TestBookieImpl(conf);
        SortedLedgerStorage storage = (SortedLedgerStorage) bookie.getLedgerStorage();
        DefaultEntryLogger logger = storage.getEntryLogger();
        AtomicReference<Thread> startupThread = new AtomicReference<>();
        AtomicBoolean startupReturnedInterrupted = new AtomicBoolean();
        CountDownLatch allowFailure = new CountDownLatch(1);
        ExecutorService startupExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "fatal-journal-replay-test");
            thread.setDaemon(true);
            startupThread.set(thread);
            return thread;
        });
        Future<?> startup = null;
        try {
            ByteBuf seed = Unpooled.buffer().writeLong(900L).writeLong(0L).writeLong(0L);
            try {
                logger.addEntry(900L, seed);
            } finally {
                seed.release();
            }
            DefaultEntryLogger.BufferedLogChannel active =
                    ((EntryLogManagerBase) logger.getEntryLogManager()).getCurrentLogForLedger(900L);
            FileChannel original = active.fileChannel;
            FileChannel channel = mock(FileChannel.class, delegatesTo(original));
            AtomicBoolean failOnce = new AtomicBoolean(true);
            CountDownLatch failureInjected = new CountDownLatch(1);
            doAnswer(invocation -> {
                if (failOnce.compareAndSet(true, false)) {
                    failureInjected.countDown();
                    assertTrue(allowFailure.await(10, TimeUnit.SECONDS),
                            "injected entry log write failure should be released");
                    throw new IOException("injected transient entry log write failure");
                }
                return original.write((ByteBuffer) invocation.getArgument(0));
            }).when(channel).write(any(ByteBuffer.class));
            Field fileChannel = BufferedChannelBase.class.getDeclaredField("fileChannel");
            fileChannel.setAccessible(true);
            fileChannel.set(active, channel);

            startup = startupExecutor.submit(() -> {
                bookie.start();
                startupReturnedInterrupted.set(Thread.currentThread().isInterrupted());
            });
            assertTrue(failureInjected.await(10, TimeUnit.SECONDS),
                    "journal replay should hit the injected flush failure");
            if (interruptReplay) {
                Awaitility.await().atMost(10, TimeUnit.SECONDS)
                        .until(storage.memTable.skipListSemaphore::hasQueuedThreads);
                startupThread.get().interrupt();
                Awaitility.await().atMost(10, TimeUnit.SECONDS)
                        .until(() -> !startupThread.get().isInterrupted()
                                && storage.memTable.skipListSemaphore.hasQueuedThreads());
            }
            allowFailure.countDown();
            startup.get(10, TimeUnit.SECONDS);

            assertEquals(interruptReplay, startupReturnedInterrupted.get(),
                    "startup must preserve the replay thread's interrupt status");
            assertFalse(bookie.isRunning(), "failed journal replay must not start the bookie");
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            assertTrue(storage.getScheduler().isTerminated(), "failed startup must stop the sorted flusher");
            assertFalse(original.isOpen(), "failed startup must close the entry log channel");
        } finally {
            allowFailure.countDown();
            if (startup != null && !startup.isDone()) {
                // Allow an unfixed implementation to finish so a failing regression test leaves no replay thread.
                storage.memTable.skipListSemaphore.release(100_000);
                startup.get(10, TimeUnit.SECONDS);
            }
            startupExecutor.shutdownNow();
            bookie.shutdown();
        }
    }

    private static void writeJournal(File directory, int entries) throws IOException {
        ByteBuf record = Unpooled.buffer(4 + 3 * Long.BYTES);
        try (JournalChannel channel = new JournalChannel(directory, 1L)) {
            record.writeInt(2 * Long.BYTES + Integer.BYTES);
            record.writeLong(1L).writeLong(BookieImpl.METAENTRY_ID_LEDGER_KEY).writeInt(0);
            channel.getBufferedChannel().write(record);
            for (int entryId = 0; entryId < entries; entryId++) {
                record.clear();
                record.writeInt(3 * Long.BYTES);
                record.writeLong(1L).writeLong(entryId).writeLong(entryId - 1L);
                channel.getBufferedChannel().write(record);
            }
            channel.getBufferedChannel().flushAndForceWrite(true);
        } finally {
            record.release();
        }
    }
}

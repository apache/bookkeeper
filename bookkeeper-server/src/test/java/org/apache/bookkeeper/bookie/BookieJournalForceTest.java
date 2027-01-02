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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.bookie.Journal.ForceWriteRequest;
import org.apache.bookkeeper.bookie.Journal.LastLogMark;
import org.apache.bookkeeper.bookie.stats.JournalStats;
import org.apache.bookkeeper.common.collections.BatchedArrayBlockingQueue;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks.WriteCallback;
import org.apache.bookkeeper.stats.Counter;
import org.apache.bookkeeper.test.TestStatsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;

/**
 * Test the bookie journal.
 */
@Slf4j
@ExtendWith(MockitoExtension.class)
public class BookieJournalForceTest {

    private static final ByteBuf DATA = Unpooled.wrappedBuffer(new byte[]{});

    @TempDir
    public Path tempDir;

    @Test
    public void testAckAfterSync() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setJournalDirName(journalDir.getPath())
            .setMetadataServiceUri(null)
            .setJournalAdaptiveGroupWrites(false);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager);
        // machinery to suspend ForceWriteThread
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue =
                enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        journal = spy(journal);
        JournalChannel jc = spy(new JournalChannel(journalDir, 1));
        doReturn(jc).when(journal).newLogFile(anyLong(), nullable(Long.class));

        journal.start();

        LogMark lastLogMarkBeforeWrite = journal.getLastLogMark().markLog().getCurMark();
        CountDownLatch latch = new CountDownLatch(1);
        long ledgerId = 1;
        long entryId = 0;
        journal.logAddEntry(ledgerId, entryId, DATA, false /* ackBeforeSync */, new WriteCallback() {
            @Override
            public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                latch.countDown();
            }
        }, null);

        // logAddEntry should not complete even if ForceWriteThread is suspended
        // wait that an entry is written to the ForceWriteThread queue
        while (supportQueue.isEmpty()) {
            Thread.sleep(100);
        }
        assertEquals(1, latch.getCount());
        assertEquals(1, supportQueue.size());

        // in constructor of JournalChannel we are calling forceWrite(true) but it is not tracked by PowerMock
        // because the 'spy' is applied only on return from the constructor
        verify(jc, times(0)).forceWrite(true);

        // let ForceWriteThread work
        forceWriteThreadSuspendedLatch.countDown();

        // callback should complete now
        assertTrue(latch.await(20, TimeUnit.SECONDS));

        verify(jc, atLeast(1)).forceWrite(false);

        assertEquals(0, supportQueue.size());

        // verify that log marker advanced
        LastLogMark lastLogMarkAfterForceWrite = journal.getLastLogMark();
        assertTrue(lastLogMarkAfterForceWrite.getCurMark().compare(lastLogMarkBeforeWrite) > 0);

        journal.shutdown();
    }

    @Test
    public void testRolloverForceWriteFailureDoesNotAcknowledgeBatch() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setJournalDirName(journalDir.getPath())
            .setMetadataServiceUri(null)
            .setJournalAdaptiveGroupWrites(false)
            .setMaxJournalSizeMB(1);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        CountDownLatch journalInterrupted = new CountDownLatch(1);
        CountDownLatch journalExited = new CountDownLatch(1);
        CopyOnWriteArrayList<JournalChannel> journalChannels = new CopyOnWriteArrayList<>();
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager) {
            @Override
            JournalChannel newLogFile(long logId, Long replaceLogId) throws IOException {
                JournalChannel channel = spy(new JournalChannel(journalDir, logId));
                journalChannels.add(channel);
                return channel;
            }

            @Override
            public void interruptThread() {
                journalInterrupted.countDown();
                super.interruptThread();
            }

            @Override
            public void run() {
                try {
                    super.run();
                } finally {
                    journalExited.countDown();
                }
            }
        };
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue =
                enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        AtomicInteger successfulCallbacks = new AtomicInteger();
        CountDownLatch callbacks = new CountDownLatch(10);
        journal.start();
        try {
            LogMark markBeforeWrites = journal.getLastLogMark().markLog().getCurMark();
            for (int i = 0; i < 9; i++) {
                ByteBuf data = Unpooled.buffer(128 * 1024).writeZero(128 * 1024);
                journal.logAddEntry(1, i, data, false, (rc, ledgerId, entryId, addr, ctx) -> {
                    if (rc == 0) {
                        successfulCallbacks.incrementAndGet();
                    }
                    callbacks.countDown();
                }, null);
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while ((supportQueue.isEmpty() || journalChannels.size() < 2)
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(supportQueue.size() >= 1, "Expected the first journal force-write request");
            assertTrue(journalChannels.size() >= 2, "Expected the first journal to roll over");

            ByteBuf data = Unpooled.buffer(128 * 1024).writeZero(128 * 1024);
            journal.logAddEntry(1, 9, data, false, (rc, ledgerId, entryId, addr, ctx) -> {
                if (rc == 0) {
                    successfulCallbacks.incrementAndGet();
                }
                callbacks.countDown();
            }, null);

            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (supportQueue.size() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(supportQueue.size() >= 2, "Expected a force-write request from the new journal");

            CountDownLatch forceFailureAttempted = new CountDownLatch(1);
            doAnswer(invocation -> {
                forceFailureAttempted.countDown();
                throw new IOException("injected journal rollover force failure");
            }).when(journalChannels.get(0)).forceWrite(false);

            forceWriteThreadSuspendedLatch.countDown();
            assertTrue(forceFailureAttempted.await(20, TimeUnit.SECONDS),
                    "ForceWriteThread did not attempt to force the final journal");
            // The force thread interrupts the journal thread after catching the IOException.
            assertTrue(journalInterrupted.await(20, TimeUnit.SECONDS),
                    "Journal thread was not interrupted after the force-write failure");
            assertTrue(journalExited.await(20, TimeUnit.SECONDS),
                    "Journal thread did not exit after the force-write failure");
            verify(journalChannels.get(0), times(1)).forceWrite(false);
            journal.shutdown();

            assertEquals(0, successfulCallbacks.get(),
                    "No entries in the failed force-write batch may be acknowledged");
            assertEquals(10, callbacks.getCount(),
                    "Callbacks must not report success after the failed journal force");
            assertEquals(0, journal.getLastLogMark().getCurMark().compare(markBeforeWrites),
                    "The durable journal mark must not advance after a rollover force failure");
        } finally {
            forceWriteThreadSuspendedLatch.countDown();
            journal.shutdown();
        }
    }


    @Test
    public void testFinalRolloverForceWriteFailureDoesNotAcknowledgeBatch() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setJournalDirName(journalDir.getPath())
            .setMetadataServiceUri(null)
            .setJournalAdaptiveGroupWrites(false)
            .setMaxJournalSizeMB(1);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        CountDownLatch journalInterrupted = new CountDownLatch(1);
        CountDownLatch journalExited = new CountDownLatch(1);
        CopyOnWriteArrayList<JournalChannel> journalChannels = new CopyOnWriteArrayList<>();
        CountDownLatch forceFailureAttempted = new CountDownLatch(1);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager) {
            @Override
            JournalChannel newLogFile(long logId, Long replaceLogId) throws IOException {
                boolean failForceWrite = !journalChannels.isEmpty();
                JournalChannel channel = new JournalChannel(journalDir, logId) {
                    @Override
                    public void forceWrite(boolean forceMetadata) throws IOException {
                        if (!forceMetadata && failForceWrite) {
                            forceFailureAttempted.countDown();
                            throw new IOException("injected final journal force failure");
                        }
                        super.forceWrite(forceMetadata);
                    }
                };
                journalChannels.add(channel);
                return channel;
            }

            @Override
            public void interruptThread() {
                journalInterrupted.countDown();
                super.interruptThread();
            }

            @Override
            public void run() {
                try {
                    super.run();
                } finally {
                    journalExited.countDown();
                }
            }
        };
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue =
                enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        AtomicInteger successfulCallbacks = new AtomicInteger();
        CountDownLatch callbacks = new CountDownLatch(10);
        journal.start();
        try {
            LogMark markBeforeWrites = journal.getLastLogMark().markLog().getCurMark();
            for (int i = 0; i < 9; i++) {
                ByteBuf data = Unpooled.buffer(128 * 1024).writeZero(128 * 1024);
                journal.logAddEntry(1, i, data, false, (rc, ledgerId, entryId, addr, ctx) -> {
                    if (rc == 0) {
                        successfulCallbacks.incrementAndGet();
                    }
                    callbacks.countDown();
                }, null);
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while ((supportQueue.isEmpty() || journalChannels.size() < 2)
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(supportQueue.size() >= 1, "Expected the first journal force-write request");
            assertTrue(journalChannels.size() >= 2, "Expected the first journal to roll over");

            ByteBuf data = Unpooled.buffer(128 * 1024).writeZero(128 * 1024);
            journal.logAddEntry(1, 9, data, false, (rc, ledgerId, entryId, addr, ctx) -> {
                if (rc == 0) {
                    successfulCallbacks.incrementAndGet();
                }
                callbacks.countDown();
            }, null);

            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (supportQueue.size() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(supportQueue.size() >= 2, "Expected a force-write request from the new journal");

            forceWriteThreadSuspendedLatch.countDown();
            assertTrue(forceFailureAttempted.await(20, TimeUnit.SECONDS),
                    "ForceWriteThread did not attempt to force the old journal");
            // The force thread interrupts the journal thread after catching the IOException.
            assertTrue(journalInterrupted.await(20, TimeUnit.SECONDS),
                    "Journal thread was not interrupted after the force-write failure");
            assertTrue(journalExited.await(20, TimeUnit.SECONDS),
                    "Journal thread did not exit after the force-write failure");
            assertTrue(journalChannels.size() >= 2, "Expected the final journal channel");
            assertEquals(0, journal.getLastLogMark().getCurMark().compare(markBeforeWrites),
                    "The durable journal mark must not advance after the final journal force failure");
            journal.shutdown();

            assertEquals(0, successfulCallbacks.get(),
                    "No entries in the failed force-write batch may be acknowledged");
            assertEquals(10, callbacks.getCount(),
                    "Callbacks must not report success after the failed journal force");
            assertEquals(0, journal.getLastLogMark().getCurMark().compare(markBeforeWrites),
                    "The durable journal mark must not advance after a rollover force failure");
        } finally {
            forceWriteThreadSuspendedLatch.countDown();
            journal.shutdown();
        }
    }

    @Test
    public void testAckBeforeSync() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath())
            .setMetadataServiceUri(null)
            .setJournalAdaptiveGroupWrites(false);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager);
        // machinery to suspend ForceWriteThread
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue =
                enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        journal = spy(journal);
        JournalChannel jc = spy(new JournalChannel(journalDir, 1));
        doReturn(jc).when(journal).newLogFile(anyLong(), nullable(Long.class));

        journal.start();

        LogMark lastLogMarkBeforeWrite = journal.getLastLogMark().markLog().getCurMark();
        CountDownLatch latch = new CountDownLatch(1);
        long ledgerId = 1;
        long entryId = 0;
        journal.logAddEntry(ledgerId, entryId, DATA, true /* ackBeforeSync */, new WriteCallback() {
            @Override
            public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                latch.countDown();
            }
        }, null);
        // logAddEntry should complete even if ForceWriteThread is suspended
        latch.await(20, TimeUnit.SECONDS);

        // in constructor of JournalChannel we are calling forceWrite(true) but it is not tracked by PowerMock
        // because the 'spy' is applied only on return from the constructor
        verify(jc, times(0)).forceWrite(true);

        // we are never calling forceWrite
        verify(jc, times(0)).forceWrite(false);

        // verify that log marker did not advance
        LastLogMark lastLogMarkAfterForceWrite = journal.getLastLogMark();
        assertEquals(0, lastLogMarkAfterForceWrite.getCurMark().compare(lastLogMarkBeforeWrite));

        // let the forceWriteThread exit
        forceWriteThreadSuspendedLatch.countDown();

        journal.shutdown();
    }

    @Test
    public void testAckBeforeSyncWithJournalBufferedEntriesThreshold() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        final int journalBufferedEntriesThreshold = 10;
        // sending a burst of entries, more than journalBufferedEntriesThreshold
        final int numEntries = journalBufferedEntriesThreshold + 50;

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath())
            .setJournalBufferedEntriesThreshold(journalBufferedEntriesThreshold)
            .setMetadataServiceUri(null)
            .setJournalAdaptiveGroupWrites(false);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager);
        // machinery to suspend ForceWriteThread
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        journal = spy(journal);
        JournalChannel jc = spy(new JournalChannel(journalDir, 1));
        doReturn(jc).when(journal).newLogFile(anyLong(), nullable(Long.class));

        JournalStats journalStats = journal.getJournalStats();
        TestStatsProvider testStatsProvider = new TestStatsProvider();
        Counter flushMaxOutstandingBytesCounter = testStatsProvider.getStatsLogger("test")
                                                        .getCounter("flushMaxOutstandingBytesCounter");
        journalStats.setFlushMaxOutstandingBytesCounter(flushMaxOutstandingBytesCounter);

        journal.start();

        LogMark lastLogMarkBeforeWrite = journal.getLastLogMark().markLog().getCurMark();
        CountDownLatch latch = new CountDownLatch(numEntries);
        long ledgerId = 1;
        for (long entryId = 0; entryId < numEntries; entryId++) {
            journal.logAddEntry(ledgerId, entryId, DATA, true /* ackBeforeSync */, new WriteCallback() {
                @Override
                public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                    latch.countDown();
                }
            }, null);
        }

        // logAddEntry should complete even if ForceWriteThread is suspended
        latch.await(20, TimeUnit.SECONDS);

        // in constructor of JournalChannel we are calling forceWrite(true) but it is not tracked by PowerMock
        // because the 'spy' is applied only on return from the constructor
        verify(jc, times(0)).forceWrite(true);

        // anyway we are never calling forceWrite
        verify(jc, times(0)).forceWrite(false);

        // verify that log marker did not advance
        LastLogMark lastLogMarkAfterForceWrite = journal.getLastLogMark();
        assertEquals(0, lastLogMarkAfterForceWrite.getCurMark().compare(lastLogMarkBeforeWrite));

        // let the forceWriteThread exit
        forceWriteThreadSuspendedLatch.countDown();

        assertTrue(flushMaxOutstandingBytesCounter.get() > 1);
        journal.shutdown();
    }

    @Test
    public void testInterleavedRequests() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath())
            .setMetadataServiceUri(null);

        JournalChannel jc = spy(new JournalChannel(journalDir, 1));

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = spy(new Journal(0, journalDir, conf, ledgerDirsManager));
        doReturn(jc).when(journal).newLogFile(anyLong(), nullable(Long.class));

        journal.start();

        final int numEntries = 100;
        CountDownLatch latchAckBeforeSynch = new CountDownLatch(numEntries);
        CountDownLatch latchAckAfterSynch = new CountDownLatch(numEntries);

        long ledgerIdAckBeforeSync = 1;
        long ledgerIdAckAfterSync = 2;
        for (long entryId = 0; entryId < numEntries; entryId++) {
            journal.logAddEntry(ledgerIdAckBeforeSync, entryId, DATA, true, new WriteCallback() {
                @Override
                public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                    latchAckBeforeSynch.countDown();
                }
            }, null);
            journal.logAddEntry(ledgerIdAckAfterSync, entryId, DATA, false, new WriteCallback() {
                @Override
                public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                    latchAckAfterSynch.countDown();
                }
            }, null);
        }
        assertTrue(latchAckBeforeSynch.await(20, TimeUnit.SECONDS));
        assertTrue(latchAckAfterSynch.await(20, TimeUnit.SECONDS));

        // in constructor of JournalChannel we are calling forceWrite(true) but it is not tracked by PowerMock
        // because the 'spy' is applied only on return from the constructor
        verify(jc, times(0)).forceWrite(true);

        verify(jc, atLeast(1)).forceWrite(false);

        journal.shutdown();
    }

    @SuppressWarnings("unchecked")
    private BatchedArrayBlockingQueue<ForceWriteRequest> enableForceWriteThreadSuspension(
        CountDownLatch forceWriteThreadSuspendedLatch,
        Journal journal) throws InterruptedException {
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue = new BatchedArrayBlockingQueue<>(10000);
        BatchedArrayBlockingQueue<ForceWriteRequest> forceWriteRequests = mock(BatchedArrayBlockingQueue.class);
        doAnswer((Answer) (InvocationOnMock iom) -> {
            supportQueue.put(iom.getArgument(0));
            return null;
        }).when(forceWriteRequests).put(any(ForceWriteRequest.class));
        doAnswer((Answer) (InvocationOnMock iom) -> {
            forceWriteThreadSuspendedLatch.await();
            ForceWriteRequest[] array = iom.getArgument(0);
            return supportQueue.takeAll(array);
        }).when(forceWriteRequests).takeAll(any());
        journal.setForceWriteRequests(forceWriteRequests);
        return supportQueue;
    }

    @Test
    public void testForceLedger() throws Exception {
        File journalDir = Files.createTempDirectory(tempDir, "tmp").toFile();
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath());
        conf.setJournalAdaptiveGroupWrites(false);

        LedgerDirsManager ledgerDirsManager = mock(LedgerDirsManager.class);
        Journal journal = new Journal(0, journalDir, conf, ledgerDirsManager);
        // machinery to suspend ForceWriteThread
        CountDownLatch forceWriteThreadSuspendedLatch = new CountDownLatch(1);
        BatchedArrayBlockingQueue<ForceWriteRequest> supportQueue =
                enableForceWriteThreadSuspension(forceWriteThreadSuspendedLatch, journal);

        JournalChannel jc = spy(new JournalChannel(journalDir, 1));
        journal = spy(journal);
        doReturn(jc).when(journal).newLogFile(anyLong(), nullable(Long.class));

        journal.start();

        LogMark lastLogMarkBeforeWrite = journal.getLastLogMark().markLog().getCurMark();
        CountDownLatch latch = new CountDownLatch(1);
        long ledgerId = 1;
        journal.forceLedger(ledgerId, new WriteCallback() {
            @Override
            public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                latch.countDown();
            }
        }, null);

        // forceLedger should not complete even if ForceWriteThread is suspended
        // wait that an entry is written to the ForceWriteThread queue
        while (supportQueue.isEmpty()) {
            Thread.sleep(100);
        }
        assertEquals(1, latch.getCount());
        assertEquals(1, supportQueue.size());

        // in constructor of JournalChannel we are calling forceWrite(true) but it is not tracked by PowerMock
        // because the 'spy' is applied only on return from the constructor
        verify(jc, times(0)).forceWrite(true);

        // let ForceWriteThread work
        forceWriteThreadSuspendedLatch.countDown();

        // callback should complete now
        assertTrue(latch.await(20, TimeUnit.SECONDS));

        verify(jc, atLeast(1)).forceWrite(false);

        assertEquals(0, supportQueue.size());

        // verify that log marker advanced
        LastLogMark lastLogMarkAfterForceWrite = journal.getLastLogMark();
        assertTrue(lastLogMarkAfterForceWrite.getCurMark().compare(lastLogMarkBeforeWrite) > 0);

        journal.shutdown();
    }

    @Test
    public void testFileChannelProvider() throws Exception {
        File bookieFileDirectory = Files.createTempFile(tempDir, "tmp", "").toFile();
        ServerConfiguration config = TestBKConfiguration.newServerConfiguration();

        DefaultFileChannel defaultFileChannel = spy(new DefaultFileChannel(bookieFileDirectory, config));

        FileChannelProvider provider = spy(DefaultFileChannelProvider.class);
        when(provider.open(bookieFileDirectory, config)).thenReturn(defaultFileChannel);
        log.info("Journal Channel Provider: " + config.getJournalChannelProvider());
        // Open should return spied DefaultFileChannel here.
        BookieFileChannel bookieFileChannel = provider.open(bookieFileDirectory, config);
        bookieFileChannel.getFileChannel();
        verify(defaultFileChannel, times (1)).getFileChannel();
        bookieFileChannel.getFD();
        verify(defaultFileChannel, times (1)).getFD();
        bookieFileChannel.fileExists(bookieFileDirectory);
        verify(defaultFileChannel, times (1)).fileExists(bookieFileDirectory);
        provider.close(bookieFileChannel);
        verify(defaultFileChannel, times (1)).close();
    }

}

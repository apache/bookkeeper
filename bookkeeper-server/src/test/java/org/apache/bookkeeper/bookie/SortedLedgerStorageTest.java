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

import static org.apache.bookkeeper.bookie.BookKeeperServerStats.BOOKIE_SCOPE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.PrimitiveIterator.OfLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.bookkeeper.bookie.CheckpointSource.Checkpoint;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.test.TestStatsProvider;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Testing SortedLedgerStorage.
 */
public class SortedLedgerStorageTest {

    TestStatsProvider statsProvider = new TestStatsProvider();
    ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
    LedgerDirsManager ledgerDirsManager;
    SortedLedgerStorage sortedLedgerStorage = new SortedLedgerStorage();

    final long numWrites = 2000;
    final long moreNumOfWrites = 3000;
    final long entriesPerWrite = 2;
    final long numOfLedgers = 5;

    public static Stream<Boolean> elplSetting() {
        return Stream.of(true, false);
    }

    CheckpointSource checkpointSource = new CheckpointSource() {
        @Override
        public Checkpoint newCheckpoint() {
            return Checkpoint.MAX;
        }

        @Override
        public void checkpointComplete(Checkpoint checkpoint, boolean compact) throws IOException {
        }
    };

    Checkpointer checkpointer = new Checkpointer() {
        @Override
        public void startCheckpoint(Checkpoint checkpoint) {
            // No-op
        }

        @Override
        public void start() {
            // no-op
        }
    };

    private void setUp(boolean elplSetting) throws Exception {
        conf.setEntryLogSizeLimit(2048);
        conf.setEntryLogPerLedgerEnabled(elplSetting);
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        File curDir = BookieImpl.getCurrentDirectory(tmpDir);
        BookieImpl.checkDirectoryStructure(curDir);

        conf.setLedgerDirNames(new String[] { tmpDir.toString() });
        ledgerDirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
        sortedLedgerStorage.initialize(conf, null, ledgerDirsManager, ledgerDirsManager,
                                       statsProvider.getStatsLogger(BOOKIE_SCOPE), UnpooledByteBufAllocator.DEFAULT);
        sortedLedgerStorage.setCheckpointSource(checkpointSource);
        sortedLedgerStorage.setCheckpointer(checkpointer);
    }

    @ParameterizedTest
    @MethodSource("elplSetting")
    public void testGetListOfEntriesOfLedger(boolean elplSetting) throws Exception {
        setUp(elplSetting);
        long nonExistingLedgerId = 123456L;
        OfLong entriesItr = sortedLedgerStorage.getListOfEntriesOfLedger(nonExistingLedgerId);
        assertFalse(entriesItr.hasNext(), "There shouldn't be any entries for this ledger");
        // Insert some ledger & entries in the interleaved storage
        for (long entryId = 0; entryId < numWrites; entryId++) {
            for (long ledgerId = 0; ledgerId < numOfLedgers; ledgerId++) {
                if (entryId == 0) {
                    sortedLedgerStorage.setMasterKey(ledgerId, ("ledger-" + ledgerId).getBytes());
                    sortedLedgerStorage.setFenced(ledgerId);
                }
                ByteBuf entry = Unpooled.buffer(128);
                entry.writeLong(ledgerId);
                entry.writeLong(entryId * entriesPerWrite);
                entry.writeBytes(("entry-" + entryId).getBytes());

                sortedLedgerStorage.addEntry(entry);
            }
        }

        for (long ledgerId = 0; ledgerId < numOfLedgers; ledgerId++) {
            OfLong entriesOfLedger = sortedLedgerStorage.getListOfEntriesOfLedger(ledgerId);
            ArrayList<Long> arrayList = new ArrayList<Long>();
            Consumer<Long> addMethod = arrayList::add;
            entriesOfLedger.forEachRemaining(addMethod);
            assertEquals(numWrites, arrayList.size(), "Number of entries");
            assertTrue(IntStream.range(0, arrayList.size()).allMatch(i -> {
                return arrayList.get(i) == (i * entriesPerWrite);
            }), "Entries of Ledger");
        }

        nonExistingLedgerId = 456789L;
        entriesItr = sortedLedgerStorage.getListOfEntriesOfLedger(nonExistingLedgerId);
        assertFalse(entriesItr.hasNext(), "There shouldn't be any entry");
    }

    @ParameterizedTest
    @MethodSource("elplSetting")
    public void testGetListOfEntriesOfLedgerAfterFlush(boolean elplSetting) throws Exception {
        setUp(elplSetting);
        // Insert some ledger & entries in the interleaved storage
        for (long entryId = 0; entryId < numWrites; entryId++) {
            for (long ledgerId = 0; ledgerId < numOfLedgers; ledgerId++) {
                if (entryId == 0) {
                    sortedLedgerStorage.setMasterKey(ledgerId, ("ledger-" + ledgerId).getBytes());
                    sortedLedgerStorage.setFenced(ledgerId);
                }
                ByteBuf entry = Unpooled.buffer(128);
                entry.writeLong(ledgerId);
                entry.writeLong(entryId * entriesPerWrite);
                entry.writeBytes(("entry-" + entryId).getBytes());

                sortedLedgerStorage.addEntry(entry);
            }
        }

        sortedLedgerStorage.flush();

        // Insert some more ledger & entries in the interleaved storage
        for (long entryId = numWrites; entryId < moreNumOfWrites; entryId++) {
            for (long ledgerId = 0; ledgerId < numOfLedgers; ledgerId++) {
                ByteBuf entry = Unpooled.buffer(128);
                entry.writeLong(ledgerId);
                entry.writeLong(entryId * entriesPerWrite);
                entry.writeBytes(("entry-" + entryId).getBytes());

                sortedLedgerStorage.addEntry(entry);
            }
        }

        for (long ledgerId = 0; ledgerId < numOfLedgers; ledgerId++) {
            OfLong entriesOfLedger = sortedLedgerStorage.getListOfEntriesOfLedger(ledgerId);
            ArrayList<Long> arrayList = new ArrayList<Long>();
            Consumer<Long> addMethod = arrayList::add;
            entriesOfLedger.forEachRemaining(addMethod);
            assertEquals(moreNumOfWrites, arrayList.size(), "Number of entries");
            assertTrue(IntStream.range(0, arrayList.size()).allMatch(i -> {
                return arrayList.get(i) == (i * entriesPerWrite);
            }), "Entries of Ledger");
        }
    }

    @Test
    public void testShutdownStillReleasesWhenInterruptedDuringSchedulerWait() throws Exception {
        // A storage whose InterleavedLedgerStorage records whether shutdown() ran.
        RecordingInterleavedLedgerStorage interleavedStorage = new RecordingInterleavedLedgerStorage();
        SortedLedgerStorage storage = new SortedLedgerStorage(interleavedStorage);
        storage.initialize(conf, null, ledgerDirsManager, ledgerDirsManager,
                           statsProvider.getStatsLogger(BOOKIE_SCOPE), UnpooledByteBufAllocator.DEFAULT);
        storage.setCheckpointer(checkpointer);
        storage.setCheckpointSource(checkpointSource);

        // Replace the memtable with one that records close().
        AtomicBoolean memTableClosed = new AtomicBoolean();
        storage.memTable = new EntryMemTable(conf, checkpointSource,
                statsProvider.getStatsLogger(BOOKIE_SCOPE)) {
            @Override
            public void close() throws Exception {
                memTableClosed.set(true);
                super.close();
            }
        };

        // Keep one task running on the scheduler, so that awaitTermination() inside
        // shutdown() actually waits instead of returning immediately. The task records
        // whether it was interrupted, which is what scheduler.shutdownNow() does.
        CountDownLatch schedulerTaskStarted = new CountDownLatch(1);
        CountDownLatch releaseSchedulerTask = new CountDownLatch(1);
        CountDownLatch schedulerTaskInterrupted = new CountDownLatch(1);
        storage.getScheduler().submit(() -> {
            schedulerTaskStarted.countDown();
            try {
                releaseSchedulerTask.await();
            } catch (InterruptedException e) {
                schedulerTaskInterrupted.countDown();
            }
        });
        assertTrue("the placeholder task must be running on the scheduler",
                schedulerTaskStarted.await(10, TimeUnit.SECONDS));

        try {
            // Interrupt the thread that runs shutdown(), like an external interrupt of
            // the bookie shutdown thread would do.
            Thread.currentThread().interrupt();
            storage.shutdown();
        } catch (InterruptedException e) {
            // The current code lets the interrupt escape from here and skips the
            // releases below. A fix might also rethrow the interrupt after releasing,
            // so only the releases and the restored flag are asserted.
        } finally {
            // Do not call shutdownNow() here: the assertion below must show that
            // shutdown() itself stopped the scheduler. Letting the task finish is enough
            // for the scheduler to terminate.
            releaseSchedulerTask.countDown();
        }

        // Read and clear the interrupt flag, so that the waits below are not interrupted.
        boolean interruptFlagRestored = Thread.interrupted();

        assertTrue("shutdown() must stop the scheduler (shutdownNow) when interrupted while"
                        + " waiting for it to terminate",
                schedulerTaskInterrupted.await(10, TimeUnit.SECONDS));
        assertTrue("memTable.close() must still run when the thread is interrupted while"
                        + " waiting for the scheduler to terminate",
                memTableClosed.get());
        assertTrue("interleavedLedgerStorage.shutdown() must still run when the thread is"
                        + " interrupted while waiting for the scheduler to terminate",
                interleavedStorage.shutdownCalled.get());
        assertTrue("shutdown() must restore the interrupt flag", interruptFlagRestored);
    }

    static class RecordingInterleavedLedgerStorage extends InterleavedLedgerStorage {
        final AtomicBoolean shutdownCalled = new AtomicBoolean();

        @Override
        public void shutdown() throws InterruptedException {
            shutdownCalled.set(true);
            super.shutdown();
        }
    }
}

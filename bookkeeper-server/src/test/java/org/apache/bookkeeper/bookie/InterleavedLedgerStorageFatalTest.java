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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.bookie.EntryLogManagerForEntryLogPerLedger.BufferedLogChannelWithDirInfo;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests fatal entry log write handling in {@link InterleavedLedgerStorage}.
 */
public class InterleavedLedgerStorageFatalTest {

    @TempDir
    Path tempDir;

    @Test
    public void testFatalWriteFailureIsStickyAcrossFlushAndCheckpoint() throws Exception {
        InterleavedLedgerStorage storage = new InterleavedLedgerStorage();
        DefaultEntryLogger entryLogger = mock(DefaultEntryLogger.class);
        when(entryLogger.addEntry(anyLong(), any(ByteBuf.class), anyBoolean()))
                .thenThrow(new EntryLogWriteException("injected", new IOException("disk error")));
        storage.entryLogger = entryLogger;

        ByteBuf entry = Unpooled.buffer(24);
        try {
            try {
                storage.processEntry(0L, 0L, entry, false);
                fail("processEntry should propagate the fatal write failure");
            } catch (EntryLogWriteException expected) {
                // expected
            }
        } finally {
            entry.release();
        }

        // The sticky failure must abort later flush/checkpoint calls before they can write
        // another entry log or complete a checkpoint. A second flush pins the flush-level
        // guard: without it, the first call clears somethingWritten and the next one returns
        // silently, letting SyncThread complete a checkpoint after the fatal write.
        try {
            storage.flush();
            fail("flush must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }
        try {
            storage.flush();
            fail("later flush must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }
        try {
            storage.checkpoint(CheckpointSource.Checkpoint.MAX);
            fail("checkpoint must remain failed after a fatal entry log write");
        } catch (EntryLogWriteException expected) {
            // expected
        }

        verify(entryLogger, never()).flush();
        verify(entryLogger, never()).checkpoint();
    }

    @Test
    public void testHealthyPerLedgerLogSurvivesFatalForceWithoutJournalData() throws Exception {
        File ledgerDir = Files.createDirectory(tempDir.resolve("ledger")).toFile();
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setLedgerStorageClass(InterleavedLedgerStorage.class.getName());
        conf.setEntryLogPerLedgerEnabled(true);
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setJournalWriteData(false);
        conf.setJournalFlushWhenQueueEmpty(true);
        conf.setFlushInterval((int) TimeUnit.HOURS.toMillis(1));
        conf.setGcWaitTime(TimeUnit.HOURS.toMillis(1));
        conf.setJournalDirName(Files.createDirectory(tempDir.resolve("journal")).toString());
        conf.setLedgerDirNames(new String[] {ledgerDir.getPath()});

        File lastMark = new File(BookieImpl.getCurrentDirectory(ledgerDir), "lastMark");
        long healthyLedger;
        long rotatedLedger = 3L;
        FileChannel rotatedFile;
        TestBookieImpl bookie = new TestBookieImpl(conf);
        try {
            bookie.start();
            assertTrue(bookie.isRunning());
            byte[] initialCheckpoint = Files.readAllBytes(lastMark.toPath());
            Journal journal = bookie.journals.get(0);
            LogMark initialMark = new LogMark(journal.getLastLogMark().getCurMark());

            InterleavedLedgerStorage storage = (InterleavedLedgerStorage) bookie.getLedgerStorage();
            EntryLogManagerForEntryLogPerLedger manager =
                    (EntryLogManagerForEntryLogPerLedger) storage.getEntryLogger().getEntryLogManager();
            addAcknowledgedEntry(bookie, rotatedLedger);
            BufferedLogChannel rotatedLog = manager.getCurrentLogForLedger(rotatedLedger);
            rotatedFile = interceptFileChannel(rotatedLog);
            manager.createNewLog(rotatedLedger);
            assertTrue(manager.getRotatedLogChannels().contains(rotatedLog));
            verify(rotatedFile, never()).force(anyBoolean());

            addAcknowledgedEntry(bookie, 1L);
            addAcknowledgedEntry(bookie, 2L);
            // Select according to the same stable current-log snapshot order as the flush.
            List<BufferedLogChannel> currentLogs = manager.getCopyOfCurrentLogs().stream()
                    .map(BufferedLogChannelWithDirInfo::getLogChannel)
                    .filter(log -> log.getLedgerIdAssigned() != rotatedLedger)
                    .toList();
            assertEquals(2, currentLogs.size());
            BufferedLogChannel failedLog = currentLogs.get(0);
            healthyLedger = currentLogs.get(1).getLedgerIdAssigned();
            FileChannel original = failedLog.fileChannel;
            FileChannel failedFile = interceptFileChannel(failedLog);
            AtomicInteger forceAttempts = new AtomicInteger();
            doAnswer(invocation -> {
                if (forceAttempts.incrementAndGet() == 1) {
                    throw new IOException("injected one-shot force failure in one entry log");
                }
                original.force(invocation.getArgument(0));
                return null;
            }).when(failedFile).force(anyBoolean());

            // Commit the master-key journal records so a successful checkpoint would move lastMark.
            CompletableFuture<Integer> journalResult = new CompletableFuture<>();
            bookie.forceLedger(healthyLedger, (rc, lid, eid, address, ctx) -> journalResult.complete(rc), null);
            assertEquals(0, journalResult.get(10, TimeUnit.SECONDS).intValue());
            assertTrue(journal.getLastLogMark().getCurMark().compare(initialMark) > 0);

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> bookie.syncThread.requestFlush().get(10, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof EntryLogWriteException);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.shutdown());
            assertEquals(1, forceAttempts.get(), "Shutdown must not re-force the poisoned log");
            assertArrayEquals(initialCheckpoint, Files.readAllBytes(lastMark.toPath()),
                    "Failed checkpoint must leave the journal mark unchanged");
        } finally {
            bookie.shutdown();
        }

        TestBookieImpl reopened = new TestBookieImpl(conf);
        try {
            reopened.start();
            assertTrue(reopened.isRunning());
            assertEntryReadable(reopened, healthyLedger);
            assertEntryReadable(reopened, rotatedLedger);
        } finally {
            reopened.shutdown();
        }
        verify(rotatedFile).force(anyBoolean());
    }

    private static FileChannel interceptFileChannel(BufferedLogChannel log) throws ReflectiveOperationException {
        FileChannel file = mock(FileChannel.class, delegatesTo(log.fileChannel));
        Field fileChannel = BufferedChannelBase.class.getDeclaredField("fileChannel");
        fileChannel.setAccessible(true);
        fileChannel.set(log, file);
        return file;
    }

    private static void addAcknowledgedEntry(BookieImpl bookie, long ledgerId) throws Exception {
        ByteBuf entry = Unpooled.buffer(28).writeLong(ledgerId).writeLong(0L).writeLong(-1L).writeInt(11);
        AtomicInteger result = new AtomicInteger(-1);
        bookie.addEntry(entry, false, (rc, lid, eid, address, ctx) -> result.set(rc), null, new byte[] {1});
        assertEquals(0, result.get(), "The journal-data-disabled write must already be acknowledged");
        assertEquals(0, entry.refCnt());
    }

    private static void assertEntryReadable(BookieImpl bookie, long ledgerId) throws Exception {
        ByteBuf entry = bookie.readEntry(ledgerId, 0L);
        try {
            assertEquals(ledgerId, entry.readLong());
            assertEquals(0L, entry.readLong());
            assertEquals(-1L, entry.readLong());
            assertEquals(11, entry.readInt());
        } finally {
            entry.release();
        }
    }
}

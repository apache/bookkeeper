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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.bookie.storage.ldb.SingleDirectoryDbLedgerStorage;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exercises DB shutdown failures with journal data writes disabled. */
public class BookieMultiDirectoryFatalShutdownTest {
    @TempDir
    Path tempDir;

    @Test
    public void testHealthyDirectoryRetainsAcknowledgedEntriesWithoutJournalData() throws Exception {
        ServerConfiguration conf = newConfiguration(
                Files.createDirectory(tempDir.resolve("first")).toString(),
                Files.createDirectory(tempDir.resolve("second")).toString());
        TestBookieImpl bookie = new TestBookieImpl(conf);
        try {
            bookie.start();
            assertTrue(bookie.isRunning());
            addAcknowledgedEntry(bookie, 0, 0);
            addAcknowledgedEntry(bookie, 1, 0);
            bookie.syncThread.requestFlush().get(10, TimeUnit.SECONDS);

            DbLedgerStorage storage = (DbLedgerStorage) bookie.getLedgerStorage();
            Method getEntryLogger = SingleDirectoryDbLedgerStorage.class.getDeclaredMethod("getEntryLogger");
            getEntryLogger.setAccessible(true);
            DefaultEntryLogger failingLogger = (DefaultEntryLogger) getEntryLogger.invoke(
                    storage.getLedgerStorageList().get(0));
            EntryLogManagerForSingleEntryLog manager =
                    (EntryLogManagerForSingleEntryLog) failingLogger.getEntryLogManager();

            addAcknowledgedEntry(bookie, 0, 1);
            addAcknowledgedEntry(bookie, 1, 1);
            manager.getCurrentLogForLedger(0).fileChannel.close();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> bookie.syncThread.requestFlush().get(10, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof EntryLogWriteException);
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.shutdown());
        } finally {
            bookie.shutdown();
        }

        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager directories = BookieResources.createLedgerDirsManager(
                conf, diskChecker, NullStatsLogger.INSTANCE);
        DbLedgerStorage reopened = new DbLedgerStorage();
        reopened.initialize(conf, mock(LedgerManager.class), directories, directories,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);
        try {
            ByteBuf entry = reopened.getEntry(1, 1);
            try {
                assertEquals(1L, entry.readLong());
                assertEquals(1L, entry.readLong());
                assertEquals(0L, entry.readLong());
                assertEquals(101, entry.readInt());
            } finally {
                entry.release();
            }
        } finally {
            reopened.shutdown();
        }
    }

    @Test
    public void testFailedShutdownDrainLeavesUncleanMarker() throws Exception {
        ServerConfiguration conf = newConfiguration(Files.createDirectory(tempDir.resolve("ledger")).toString());
        conf.setBookiePort(0);
        conf.setAllowEphemeralPorts(true);
        TestBookieImpl bookie = new TestBookieImpl(conf);
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        BookieServer server = new BookieServer(conf, bookie, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, marker);
        try {
            server.start();
            assertTrue(server.isRunning());
            assertTrue(marker.lastShutdownWasUnclean());
            addAcknowledgedEntry(bookie, 0, 0);
            bookie.syncThread.requestFlush().get(10, TimeUnit.SECONDS);
            addAcknowledgedEntry(bookie, 0, 1);

            DbLedgerStorage storage = (DbLedgerStorage) bookie.getLedgerStorage();
            SingleDirectoryDbLedgerStorage directory = storage.getLedgerStorageList().get(0);
            Field entryLogger = SingleDirectoryDbLedgerStorage.class.getDeclaredField("entryLogger");
            entryLogger.setAccessible(true);
            EntryLogger failingLogger = spy((EntryLogger) entryLogger.get(directory));
            entryLogger.set(directory, failingLogger);
            doThrow(new NoWritableLedgerDirException("injected final flush failure"))
                    .doThrow(new EntryLogWriteException("injected shutdown drain failure", new IOException()))
                    .when(failingLogger).addEntry(anyLong(), any());

            server.shutdown();

            verify(failingLogger, times(2)).addEntry(anyLong(), any());
            verify(failingLogger).close();
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean());
        } finally {
            server.shutdown();
        }
    }

    private ServerConfiguration newConfiguration(String... ledgerDirs) throws IOException {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(null);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setAllowLoopback(true);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setJournalWriteData(false);
        conf.setEntryLogPerLedgerEnabled(false);
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setFlushInterval((int) TimeUnit.HOURS.toMillis(1));
        conf.setJournalDirName(Files.createDirectory(tempDir.resolve("journal")).toString());
        conf.setLedgerDirNames(ledgerDirs);
        return conf;
    }

    private void addAcknowledgedEntry(BookieImpl bookie, long ledgerId, long entryId) throws Exception {
        ByteBuf entry = Unpooled.buffer(28).writeLong(ledgerId).writeLong(entryId).writeLong(entryId - 1)
                .writeInt((int) (100 + entryId));
        AtomicInteger result = new AtomicInteger(-1);
        bookie.addEntry(entry, false, (rc, ledger, id, address, context) -> result.set(rc),
                null, new byte[] {1});
        assertEquals(0, result.get(), "A journal-data-disabled write must already be acknowledged");
        assertEquals(0, entry.refCnt());
    }
}

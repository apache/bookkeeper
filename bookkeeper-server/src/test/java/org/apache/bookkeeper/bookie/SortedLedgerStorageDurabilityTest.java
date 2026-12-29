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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.CheckpointSource.Checkpoint;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.bookie.LedgerDirsManager.LedgerDirsListener;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests checkpoint durability after a recoverable failure has already drained the memtable. */
public class SortedLedgerStorageDurabilityTest {

    @TempDir
    Path tempDir;

    @Test
    public void testEmptyCheckpointRetryForcesEntriesAfterDirectoryRecovery() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.addEntry();
            fixture.failNextRotation();

            fixture.sync.checkpoint(Checkpoint.MAX);
            assertTrue(fixture.sorted.memTable.isEmpty());
            assertEquals(0, fixture.completed.get());
            assertEquals(0, fixture.forced.get());

            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertEquals(1, fixture.forced.get());
            assertEquals(1, fixture.forceCountAtCompletion.get());
        }
    }

    @Test
    public void testRepeatedUnwritableCheckpointDoesNotAppendMoreLedgerMaps() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.addEntry();
            doThrow(new NoWritableLedgerDirException("still full"))
                    .when(fixture.dirs).getWritableLedgerDirsForNewLog();

            fixture.sync.checkpoint(Checkpoint.MAX);
            assertTrue(fixture.sorted.memTable.isEmpty());
            long positionAfterDrainingMemtable = fixture.originalActive.position();
            for (int retry = 0; retry < 3; retry++) {
                fixture.sync.checkpoint(Checkpoint.MAX);
                assertEquals(positionAfterDrainingMemtable, fixture.originalActive.position());
                assertEquals(0, fixture.completed.get());
                assertEquals(0, fixture.forced.get());
                assertSame(fixture.originalActive, fixture.manager.getCurrentLogForLedger(9));
            }

            doCallRealMethod().when(fixture.dirs).getWritableLedgerDirsForNewLog();
            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertEquals(1, fixture.forced.get());
            assertEquals(1, fixture.forceCountAtCompletion.get());
        }
    }

    @Test
    public void testNewEntriesAfterUnwritableCheckpointRemainReadableAfterRecovery() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.addEntry();
            doThrow(new NoWritableLedgerDirException("still full"))
                    .when(fixture.dirs).getWritableLedgerDirsForNewLog();
            fixture.sync.checkpoint(Checkpoint.MAX);
            long positionAfterFirstEntry = fixture.originalActive.position();

            ByteBuf next = newEntry(2);
            try {
                fixture.sorted.addEntry(next);
            } finally {
                next.release();
            }
            fixture.sync.checkpoint(Checkpoint.MAX);
            assertTrue(fixture.sorted.memTable.isEmpty());
            // Only the new entry and its length prefix may extend the active log.
            assertEquals(positionAfterFirstEntry + 24 + Integer.BYTES, fixture.originalActive.position());
            assertEquals(0, fixture.completed.get());
            assertEquals(0, fixture.forced.get());

            doCallRealMethod().when(fixture.dirs).getWritableLedgerDirsForNewLog();
            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertEquals(1, fixture.forceCountAtCompletion.get());
            for (long entryId = 1; entryId <= 2; entryId++) {
                ByteBuf entry = fixture.sorted.getEntry(9, entryId);
                try {
                    assertEquals(entryId, entry.getLong(entry.readerIndex() + Long.BYTES));
                } finally {
                    entry.release();
                }
            }
        }
    }

    @Test
    public void testEmptyCheckpointAfterFailedAsyncCommitForcesEntries() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.addEntry();
            fixture.sorted.memTable.snapshot();
            fixture.failNextRotation();

            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitAsyncFlush();
            assertTrue(fixture.sorted.memTable.isEmpty());
            assertEquals(0, fixture.forced.get());
            verify(fixture.stateManager).transitionToReadOnlyMode();

            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertTrue(fixture.forced.get() > 0);
        }
    }

    @Test
    public void testEmptyCheckpointAfterAsyncCommitWithoutRotationForcesEntries() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.addEntry();
            fixture.sorted.memTable.snapshot();

            fixture.sorted.onSizeLimitReached(Checkpoint.MAX);
            fixture.awaitAsyncFlush();
            assertTrue(fixture.sorted.memTable.isEmpty());
            assertEquals(0, fixture.forced.get());
            verify(fixture.stateManager, never()).transitionToReadOnlyMode();

            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertTrue(fixture.forced.get() > 0);
        }
    }

    @Test
    public void testFailedFullFlushRemainsDirtyForEmptyFullFlushRetry() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.addEntry();
            fixture.failNextRotation();
            assertThrows(NoWritableLedgerDirException.class,
                    () -> fixture.sorted.checkpoint(Checkpoint.MAX));
            fixture.interleaved.ledgerCache = spy(fixture.interleaved.ledgerCache);
            doThrow(new NoWritableLedgerDirException("temporarily full index directory"))
                    .doCallRealMethod().when(fixture.interleaved.ledgerCache).flushLedger(true);

            assertThrows(NoWritableLedgerDirException.class, fixture.sorted::flush);
            assertEquals(0, fixture.forced.get());
            fixture.sorted.flush();

            assertTrue(fixture.forced.get() > 0);
            // A real full force satisfies the pending rotation even with all directories still full.
            doThrow(new NoWritableLedgerDirException("still full"))
                    .when(fixture.dirs).getWritableLedgerDirsForNewLog();
            fixture.sync.checkpoint(Checkpoint.MAX);
            assertEquals(1, fixture.completed.get());
            assertSame(fixture.originalActive, fixture.manager.getCurrentLogForLedger(9));
            verify(fixture.dirs).getWritableLedgerDirsForNewLog();
        }
    }

    @Test
    public void testNoOpFullFlushCannotSatisfyPendingEntryLogForce() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            ByteBuf entry = newEntry(1);
            try {
                fixture.manager.addEntry(9, entry, false);
            } finally {
                entry.release();
            }

            // No ILS write was recorded, so this full flush returns without forcing a log.
            fixture.sorted.flush();
            assertEquals(0, fixture.forced.get());
            fixture.sync.checkpoint(Checkpoint.MAX);

            assertEquals(1, fixture.completed.get());
            assertTrue(fixture.forced.get() > 0);
        }
    }

    private static ByteBuf newEntry(long entryId) {
        return Unpooled.buffer(24).writeLong(9).writeLong(entryId).writeLong(entryId);
    }

    private final class Fixture implements AutoCloseable {
        private final AtomicInteger completed = new AtomicInteger();
        private final AtomicInteger forced = new AtomicInteger();
        private final AtomicInteger forceCountAtCompletion = new AtomicInteger();
        private final InterleavedLedgerStorage interleaved = new InterleavedLedgerStorage();
        private final SortedLedgerStorage sorted = new SortedLedgerStorage(interleaved);
        private final StateManager stateManager = mock(StateManager.class);
        private final LedgerDirsManager dirs;
        private final EntryLogManagerForSingleEntryLog manager;
        private final BufferedLogChannel originalActive;
        private final SyncThread sync;

        private Fixture(boolean rotateAtCommit) throws Exception {
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            conf.setAdvertisedAddress("127.0.0.1");
            conf.setAllowLoopback(true);
            conf.setEntryLogFilePreAllocationEnabled(false);
            conf.setFlushIntervalInBytes(0);
            conf.setEntryLogSizeLimit(rotateAtCommit ? 1 : 64 * 1024 * 1024);
            conf.setLedgerDirNames(new String[]{Files.createTempDirectory(tempDir, "ledger").toString()});
            BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(conf.getLedgerDirs()[0]));
            dirs = spy(new LedgerDirsManager(conf, conf.getLedgerDirs(),
                    new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold())));
            CheckpointSource source = new CheckpointSource() {
                @Override
                public Checkpoint newCheckpoint() {
                    return Checkpoint.MIN;
                }

                @Override
                public void checkpointComplete(Checkpoint checkpoint, boolean compact) {
                    forceCountAtCompletion.set(forced.get());
                    completed.incrementAndGet();
                }
            };
            sorted.initialize(conf, null, dirs, dirs, NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);
            sorted.setCheckpointSource(source);
            sorted.setCheckpointer(Checkpointer.NULL);
            sorted.setStateManager(stateManager);
            sorted.setMasterKey(9, new byte[0]);
            DefaultEntryLogger logger = sorted.getEntryLogger();
            ByteBuf seed = newEntry(0);
            try {
                logger.addEntry(9, seed);
            } finally {
                seed.release();
            }
            manager = (EntryLogManagerForSingleEntryLog) logger.getEntryLogManager();
            originalActive = manager.getCurrentLogForLedger(9);
            FileChannel original = originalActive.fileChannel;
            FileChannel observed = mock(FileChannel.class, delegatesTo(original));
            doAnswer(invocation -> {
                forced.incrementAndGet();
                original.force(invocation.getArgument(0));
                return null;
            }).when(observed).force(anyBoolean());
            Field fileChannel = BufferedChannelBase.class.getDeclaredField("fileChannel");
            fileChannel.setAccessible(true);
            fileChannel.set(originalActive, observed);
            sync = new SyncThread(conf, mock(LedgerDirsListener.class), sorted, source, NullStatsLogger.INSTANCE);
            clearInvocations(dirs);
        }

        private void addEntry() throws IOException {
            ByteBuf entry = newEntry(1);
            try {
                sorted.addEntry(entry);
            } finally {
                entry.release();
            }
        }

        private void failNextRotation() throws IOException {
            doThrow(new NoWritableLedgerDirException("temporarily full entry log directory"))
                    .doCallRealMethod().when(dirs).getWritableLedgerDirsForNewLog();
        }

        private void awaitAsyncFlush() throws Exception {
            sorted.getScheduler().submit(() -> { }).get(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws InterruptedException {
            try {
                sync.shutdown();
            } finally {
                sorted.shutdown();
            }
        }
    }
}

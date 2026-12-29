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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.junit.jupiter.api.Test;

/** Tests that rotation and close failures cannot discard an entry log's durability obligation. */
public class EntryLogManagerForSingleEntryLogDurabilityTest {

    @Test
    public void testFailedCheckpointRotationSurvivesAnotherMemtablePrepare() throws Exception {
        Fixture fixture = new Fixture();
        fixture.writeSortedEntry();
        doThrow(new NoWritableLedgerDirException("temporarily full"))
                .doReturn(Collections.singletonList(fixture.directory))
                .when(fixture.dirs).getWritableLedgerDirsForNewLog();

        assertThrows(NoWritableLedgerDirException.class,
                () -> fixture.manager.prepareSortedLedgerStorageCheckpoint(24));
        fixture.manager.prepareEntryMemTableFlush();
        assertTrue(fixture.manager.commitEntryMemTableFlush());
        fixture.manager.checkpoint();

        verify(fixture.active).flushAndForceWrite(true);
        assertEquals(2, fixture.status.getLeastUnflushedLogId());
    }

    @Test
    public void testCommitWithoutRotationRetainsCheckpointObligation() throws Exception {
        Fixture fixture = new Fixture();
        fixture.manager.prepareEntryMemTableFlush();
        fixture.writeSortedEntry();
        assertFalse(fixture.manager.commitEntryMemTableFlush());

        fixture.manager.prepareSortedLedgerStorageCheckpoint(0);
        fixture.manager.checkpoint();

        verify(fixture.active).flushAndForceWrite(true);
        assertEquals(2, fixture.status.getLeastUnflushedLogId());
    }

    @Test
    public void testSuccessfulFullFlushSatisfiesFailedRotation() throws Exception {
        Fixture fixture = new Fixture();
        fixture.writeSortedEntry();
        doThrow(new NoWritableLedgerDirException("temporarily full"))
                .when(fixture.dirs).getWritableLedgerDirsForNewLog();
        assertThrows(NoWritableLedgerDirException.class,
                () -> fixture.manager.prepareSortedLedgerStorageCheckpoint(24));

        fixture.manager.flush();
        fixture.manager.prepareEntryMemTableFlush();
        assertFalse(fixture.manager.commitEntryMemTableFlush());
        fixture.manager.prepareSortedLedgerStorageCheckpoint(0);
        fixture.manager.checkpoint();

        assertSame(fixture.active, fixture.manager.getCurrentLogForLedger(9));
        verify(fixture.active).flushAndForceWrite(true);
        verify(fixture.dirs).getWritableLedgerDirsForNewLog();
    }

    @Test
    public void testSortedWriteDuringFullForceRetainsCheckpointObligation() throws Exception {
        Fixture fixture = new Fixture();
        fixture.writeSortedEntry();
        AtomicBoolean writeDuringForce = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (writeDuringForce.getAndSet(false)) {
                fixture.writeSortedEntry();
            }
            return null;
        }).when(fixture.active).flushAndForceWrite(true);

        fixture.manager.flush();
        fixture.manager.prepareSortedLedgerStorageCheckpoint(0);
        fixture.manager.checkpoint();

        verify(fixture.active, times(2)).flushAndForceWrite(true);
        verify(fixture.allocator).createNewLog(fixture.directory);
    }

    @Test
    public void testCloseFailurePreservesLaterAndConcurrentlyRotatedChannels() throws Exception {
        Fixture fixture = new Fixture();
        BufferedLogChannel second = fixture.channel(2);
        BufferedLogChannel third = fixture.channel(3);
        BufferedLogChannel fourth = fixture.channel(4);
        fixture.manager.setCurrentLogForLedgerAndAddToRotate(9, second);
        fixture.manager.setCurrentLogForLedgerAndAddToRotate(9, third);
        doAnswer(invocation -> {
            fixture.manager.setCurrentLogForLedgerAndAddToRotate(9, fourth);
            return null;
        }).when(fixture.active).flushAndForceWrite(true);
        IOException failure = new IOException("close failed after force");
        doThrow(failure).doNothing().when(fixture.active).close();

        assertSame(failure, assertThrows(IOException.class, fixture.manager::checkpoint));
        assertEquals(Arrays.asList(second, third), fixture.manager.getRotatedLogChannels());
        verify(second, never()).flushAndForceWrite(true);
        assertEquals(1, fixture.status.getLeastUnflushedLogId());

        fixture.manager.checkpoint();

        verify(fixture.active).flushAndForceWrite(true);
        verify(fixture.active, times(2)).close();
        verify(second).flushAndForceWrite(true);
        verify(third).flushAndForceWrite(true);
        assertTrue(fixture.manager.getRotatedLogChannels().isEmpty());
        assertEquals(4, fixture.status.getLeastUnflushedLogId());
    }

    @Test
    public void testForceCloseRetriesChannelWhoseCloseFailed() throws Exception {
        Fixture fixture = new Fixture();
        BufferedLogChannel second = fixture.channel(2);
        BufferedLogChannel third = fixture.channel(3);
        fixture.manager.setCurrentLogForLedgerAndAddToRotate(9, second);
        fixture.manager.setCurrentLogForLedgerAndAddToRotate(9, third);
        doThrow(new IOException("close failed after force")).doNothing().when(fixture.active).close();

        assertThrows(IOException.class, fixture.manager::checkpoint);
        fixture.manager.forceClose();
        fixture.manager.forceClose();

        verify(fixture.active).flushAndForceWrite(true);
        verify(fixture.active, times(2)).close();
        verify(second).close();
    }

    private static final class Fixture {
        private final File directory = new File("unused");
        private final LedgerDirsManager dirs = mock(LedgerDirsManager.class);
        private final EntryLoggerAllocator allocator = mock(EntryLoggerAllocator.class);
        private final DefaultEntryLogger.RecentEntryLogsStatus status =
                new DefaultEntryLogger.RecentEntryLogsStatus(1);
        private final EntryLogManagerForSingleEntryLog manager;
        private final BufferedLogChannel active;

        private Fixture() throws IOException {
            ServerConfiguration conf = mock(ServerConfiguration.class);
            when(conf.getEntryLogSizeLimit()).thenReturn(1024L * 1024);
            when(dirs.getWritableLedgerDirsForNewLog()).thenReturn(Collections.singletonList(directory));
            manager = new EntryLogManagerForSingleEntryLog(conf, dirs, allocator, Collections.emptyList(), status);
            active = channel(1);
            manager.setCurrentLogForLedgerAndAddToRotate(9, active);
            when(allocator.createNewLog(any(File.class))).thenAnswer(invocation -> channel(2));
        }

        private BufferedLogChannel channel(long id) {
            BufferedLogChannel channel = mock(BufferedLogChannel.class);
            when(channel.getLogId()).thenReturn(id);
            when(channel.position()).thenReturn(1024L);
            status.createdEntryLog(id);
            return channel;
        }

        private void writeSortedEntry() throws IOException {
            ByteBuf entry = Unpooled.buffer(24).writeLong(9).writeLong(1).writeLong(1);
            try {
                manager.addEntry(9, entry, false);
            } finally {
                entry.release();
            }
        }
    }
}

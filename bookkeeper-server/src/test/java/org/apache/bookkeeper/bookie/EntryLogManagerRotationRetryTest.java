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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import org.apache.bookkeeper.bookie.DefaultEntryLogger.BufferedLogChannel;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests recoverable directory shortages before entry-log rotation changes the active file. */
public class EntryLogManagerRotationRetryTest {
    private static final long LEDGER_ID = 9;

    @ParameterizedTest(name = "entryLogPerLedger={0}")
    @ValueSource(booleans = {false, true})
    public void testUnwritableDirectoryDoesNotModifyActiveLogBeforeRecovery(boolean entryLogPerLedger)
            throws Exception {
        Fixture fixture = new Fixture(entryLogPerLedger);
        NoWritableLedgerDirException unavailable = new NoWritableLedgerDirException("temporarily full");
        doThrow(unavailable).when(fixture.dirs).getWritableLedgerDirsForNewLog();

        for (int retry = 0; retry < 3; retry++) {
            assertSame(unavailable, assertThrows(NoWritableLedgerDirException.class,
                    () -> fixture.manager.createNewLog(LEDGER_ID)));
            assertSame(fixture.active, fixture.manager.getCurrentLogForLedger(LEDGER_ID));
            assertTrue(fixture.manager.getRotatedLogChannels().isEmpty());
        }
        verify(fixture.active, never()).flush();
        verify(fixture.active, never()).appendLedgersMap();
        verify(fixture.allocator, never()).createNewLog(any(File.class));

        doReturn(Collections.singletonList(fixture.directory)).when(fixture.dirs).getWritableLedgerDirsForNewLog();
        fixture.manager.createNewLog(LEDGER_ID);
        fixture.manager.checkpoint();

        assertSame(fixture.replacement, fixture.manager.getCurrentLogForLedger(LEDGER_ID));
        verify(fixture.active).flush();
        verify(fixture.active).appendLedgersMap();
        verify(fixture.active).flushAndForceWrite(true);
        verify(fixture.allocator).createNewLog(fixture.directory);
        assertTrue(fixture.manager.getRotatedLogChannels().isEmpty());
    }

    @ParameterizedTest(name = "entryLogPerLedger={0}")
    @ValueSource(booleans = {false, true})
    public void testAllocatorFailureRemainsFatalAndRetainsActiveLog(boolean entryLogPerLedger)
            throws Exception {
        Fixture fixture = new Fixture(entryLogPerLedger);
        IOException failure = new IOException("failed to create a replacement file");
        when(fixture.allocator.createNewLog(fixture.directory)).thenThrow(failure);

        EntryLogWriteException thrown = assertThrows(EntryLogWriteException.class,
                () -> fixture.manager.createNewLog(LEDGER_ID));

        assertSame(failure, thrown.getCause());
        assertSame(fixture.active, fixture.manager.getCurrentLogForLedger(LEDGER_ID));
        assertTrue(fixture.manager.getRotatedLogChannels().isEmpty());
        verify(fixture.active).appendLedgersMap();
    }

    @ParameterizedTest(name = "entryLogPerLedger={0}")
    @ValueSource(booleans = {false, true})
    public void testLedgerMapFailureRemainsFatalAndDoesNotAllocateReplacement(boolean entryLogPerLedger)
            throws Exception {
        Fixture fixture = new Fixture(entryLogPerLedger);
        IOException failure = new IOException("failed to write the ledger map");
        doThrow(failure).when(fixture.active).appendLedgersMap();

        EntryLogWriteException thrown = assertThrows(EntryLogWriteException.class,
                () -> fixture.manager.createNewLog(LEDGER_ID));

        assertSame(failure, thrown.getCause());
        assertSame(fixture.active, fixture.manager.getCurrentLogForLedger(LEDGER_ID));
        assertEquals(0, fixture.manager.getRotatedLogChannels().size());
        verify(fixture.allocator, never()).createNewLog(any(File.class));
    }

    private static final class Fixture {
        private final File directory = new File("unused");
        private final LedgerDirsManager dirs = mock(LedgerDirsManager.class);
        private final EntryLoggerAllocator allocator = mock(EntryLoggerAllocator.class);
        private final BufferedLogChannel active = mock(BufferedLogChannel.class);
        private final BufferedLogChannel replacement = mock(BufferedLogChannel.class);
        private final EntryLogManagerBase manager;

        private Fixture(boolean entryLogPerLedger) throws IOException {
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            DefaultEntryLogger.RecentEntryLogsStatus status = new DefaultEntryLogger.RecentEntryLogsStatus(1);
            manager = entryLogPerLedger
                    ? new EntryLogManagerForEntryLogPerLedger(conf, dirs, allocator, Collections.emptyList(),
                            status, NullStatsLogger.INSTANCE)
                    : new EntryLogManagerForSingleEntryLog(conf, dirs, allocator, Collections.emptyList(), status);
            when(active.getLogId()).thenReturn(1L);
            when(replacement.getLogId()).thenReturn(2L);
            when(active.getLogFile()).thenReturn(new File(directory, "1.log"));
            when(replacement.getLogFile()).thenReturn(new File(directory, "2.log"));
            status.createdEntryLog(1L);
            status.createdEntryLog(2L);
            manager.setCurrentLogForLedgerAndAddToRotate(LEDGER_ID, active);
            when(dirs.getWritableLedgerDirsForNewLog()).thenReturn(Collections.singletonList(directory));
            when(allocator.createNewLog(directory)).thenReturn(replacement);
        }
    }
}

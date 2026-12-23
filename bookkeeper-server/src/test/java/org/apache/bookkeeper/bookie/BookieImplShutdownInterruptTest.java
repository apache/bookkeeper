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

import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.File;
import java.lang.reflect.Field;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.apache.bookkeeper.proto.SimpleBookieServiceInfoProvider;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.util.DiskChecker;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Reproduces apache/bookkeeper#4993: when the thread running {@link BookieImpl#shutdown(int)} is
 * interrupted while {@link SyncThread#shutdown()} or {@link LedgerStorage#shutdown()} is waiting, the
 * remaining release steps (the journals, the ledger storage and the disk monitor) must still run and
 * the interrupt flag must be restored at the end.
 */
public class BookieImplShutdownInterruptTest {

    @Rule
    public TemporaryFolder tempDir = new TemporaryFolder();

    private LedgerStorage ledgerStorage;
    private Journal mockJournal;
    private LedgerDirsMonitor mockDirsMonitor;

    private BookieImpl newBookie(final boolean syncThreadInterrupted) throws Exception {
        File journalDir = tempDir.newFolder("journal");
        File ledgerDir = tempDir.newFolder("ledger");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath());
        conf.setLedgerDirNames(new String[] { ledgerDir.getPath() });

        ledgerStorage = mock(LedgerStorage.class);
        RegistrationManager registrationManager = mock(RegistrationManager.class);
        mockJournal = mock(Journal.class);
        mockDirsMonitor = mock(LedgerDirsMonitor.class);

        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager ledgerDirsManager =
                BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);

        BookieImpl bookie = new BookieImpl(conf, registrationManager, ledgerStorage, diskChecker,
                ledgerDirsManager, ledgerDirsManager, NullStatsLogger.INSTANCE,
                UnpooledByteBufAllocator.DEFAULT, new SimpleBookieServiceInfoProvider(conf));

        // Make the bookie report itself as running so shutdown() enters the release chain.
        bookie.stateManager.initState();

        // Swap in mocks so we can observe whether each release step actually runs.
        bookie.journals.clear();
        bookie.journals.add(mockJournal);
        bookie.dirsMonitor = mockDirsMonitor;

        // Replace the sync thread so that its shutdown() either is interrupted or does nothing.
        SyncThread syncThread = new SyncThread(conf, null, ledgerStorage, null, NullStatsLogger.INSTANCE) {
            @Override
            void shutdown() throws InterruptedException {
                if (syncThreadInterrupted) {
                    throw new InterruptedException("interrupted during SyncThread shutdown");
                }
            }
        };
        Field syncThreadField = BookieImpl.class.getDeclaredField("syncThread");
        syncThreadField.setAccessible(true);
        syncThreadField.set(bookie, syncThread);
        return bookie;
    }

    @Test
    public void testShutdownReleasesRemainingResourcesWhenSyncThreadInterrupted() throws Exception {
        BookieImpl bookie = newBookie(true);

        bookie.shutdown();

        // The interrupt flag must be remembered/restored ...
        boolean interruptRestored = Thread.interrupted();

        // ... and the remaining release steps must still run despite the interrupt.
        verify(mockJournal).shutdown();
        verify(ledgerStorage).shutdown();
        verify(mockDirsMonitor).shutdown();
        assertTrue("the interrupt flag should be restored at the end of shutdown()", interruptRestored);
    }

    @Test
    public void testShutdownReleasesRemainingResourcesWhenLedgerStorageInterrupted() throws Exception {
        BookieImpl bookie = newBookie(false);
        doThrow(new InterruptedException("interrupted during ledger storage shutdown"))
                .when(ledgerStorage).shutdown();

        bookie.shutdown();

        boolean interruptRestored = Thread.interrupted();

        verify(mockJournal).shutdown();
        verify(mockDirsMonitor).shutdown();
        assertTrue("the interrupt flag should be restored at the end of shutdown()", interruptRestored);
    }
}

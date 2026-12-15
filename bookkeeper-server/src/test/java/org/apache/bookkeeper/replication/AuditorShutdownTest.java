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
package org.apache.bookkeeper.replication;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.apache.bookkeeper.meta.LedgerUnderreplicationManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests that {@link Auditor#shutdown()} closes every resource even when one close fails or is interrupted.
 */
public class AuditorShutdownTest {

    private BookKeeper bkc;
    private BookKeeperAdmin admin;
    private LedgerManager ledgerManager;
    private LedgerUnderreplicationManager ledgerUnderreplicationManager;
    private Auditor auditor;

    @Before
    public void setup() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        bkc = mock(BookKeeper.class);
        admin = mock(BookKeeperAdmin.class);
        LedgerManagerFactory lmFactory = mock(LedgerManagerFactory.class);
        ledgerManager = mock(LedgerManager.class);
        ledgerUnderreplicationManager = mock(LedgerUnderreplicationManager.class);

        when(bkc.getLedgerManagerFactory()).thenReturn(lmFactory);
        when(lmFactory.newLedgerManager()).thenReturn(ledgerManager);
        when(lmFactory.newLedgerUnderreplicationManager()).thenReturn(ledgerUnderreplicationManager);
        when(ledgerUnderreplicationManager.initializeLostBookieRecoveryDelay(anyInt())).thenReturn(false);
        when(ledgerUnderreplicationManager.getLostBookieRecoveryDelay()).thenReturn(0);
        when(admin.getConf()).thenReturn(new ClientConfiguration(conf));

        auditor = new Auditor("auditor-shutdown-test", conf, bkc, true, admin, true,
                org.apache.bookkeeper.stats.NullStatsLogger.INSTANCE);
    }

    @After
    public void teardown() {
        Thread.interrupted();
    }

    @Test
    public void testCloseFailureDoesNotSkipRemainingCloses() throws Exception {
        doThrow(new BKException.BKUnexpectedConditionException()).when(admin).close();

        auditor.shutdown();

        verify(bkc).close();
        verify(ledgerManager).close();
        verify(ledgerUnderreplicationManager).close();
    }

    @Test
    public void testInterruptedCloseStillClosesRemainingResourcesAndRestoresFlag() throws Exception {
        doThrow(new InterruptedException("interrupted")).when(admin).close();

        auditor.shutdown();

        assertTrue(Thread.currentThread().isInterrupted());
        verify(bkc).close();
        verify(ledgerManager).close();
        verify(ledgerUnderreplicationManager).close();
    }

    @Test
    public void testInterruptedAwaitTerminationStillClosesRemainingResourcesAndRestoresFlag() throws Exception {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        when(executor.awaitTermination(30, TimeUnit.SECONDS))
                .thenThrow(new InterruptedException("interrupted"));

        Field executorField = Auditor.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        Object originalExecutor = executorField.get(auditor);
        executorField.set(auditor, executor);
        try {
            auditor.shutdown();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            executorField.set(auditor, originalExecutor);
        }

        verify(executor, times(2)).shutdownNow();
        verify(admin).close();
        verify(bkc).close();
        verify(ledgerManager).close();
        verify(ledgerUnderreplicationManager).close();
    }
}

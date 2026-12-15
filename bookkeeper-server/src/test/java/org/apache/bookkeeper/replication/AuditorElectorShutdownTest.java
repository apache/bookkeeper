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

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.meta.LedgerAuditorManager;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.junit.Test;

/**
 * Tests the shutdown of {@link AuditorElector} when the calling thread is
 * interrupted while waiting for the shutdown task.
 */
public class AuditorElectorShutdownTest {

    /**
     * An interrupt while shutdown() waits in submitShutdownTask().get(10, SECONDS)
     * must be handled like a timeout: the elector's executor is shut down, the
     * bookkeeper client is closed and the interrupt flag is restored, instead of
     * the InterruptedException propagating out of shutdown() and skipping all of
     * the release steps.
     */
    @Test
    public void testShutdownHandlesInterruptLikeTimeout() throws Exception {
        BookKeeper bkc = mock(BookKeeper.class);
        LedgerManagerFactory ledgerManagerFactory = mock(LedgerManagerFactory.class);
        LedgerAuditorManager ledgerAuditorManager = mock(LedgerAuditorManager.class);
        when(bkc.getLedgerManagerFactory()).thenReturn(ledgerManagerFactory);
        when(ledgerManagerFactory.newLedgerAuditorManager()).thenReturn(ledgerAuditorManager);

        // Keep the shutdown task busy, so shutdown() is still waiting in
        // submitShutdownTask().get(10, SECONDS) when the interrupt arrives.
        CountDownLatch releaseShutdownTask = new CountDownLatch(1);
        doAnswer(invocation -> {
            releaseShutdownTask.await(30, TimeUnit.SECONDS);
            return null;
        }).when(ledgerAuditorManager).close();

        AuditorElector elector = new AuditorElector("bookie-1:3181", new ServerConfiguration(), bkc, true);

        // The shutdown task only closes the ledger auditor manager while the
        // elector is running.
        Field runningField = AuditorElector.class.getDeclaredField("running");
        runningField.setAccessible(true);
        ((AtomicBoolean) runningField.get(elector)).set(true);

        Field executorField = AuditorElector.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        ExecutorService executor = (ExecutorService) executorField.get(elector);

        InterruptedException propagated = null;
        try {
            // Interrupt the thread before calling shutdown(): the issue requires
            // this to be handled like a timeout.
            Thread.currentThread().interrupt();
            elector.shutdown();
        } catch (InterruptedException e) {
            propagated = e;
        } finally {
            releaseShutdownTask.countDown();
        }

        try {
            assertNull("shutdown() propagated the InterruptedException instead of handling it"
                    + " like a timeout", propagated);
            verify(bkc).close();
            assertTrue("The elector's executor was not shut down", executor.isShutdown());
            assertTrue("The interrupt flag was not restored", Thread.interrupted());
        } finally {
            // Do not leak the interrupt flag or the elector's thread to other tests.
            Thread.interrupted();
            executor.shutdownNow();
        }
    }
}
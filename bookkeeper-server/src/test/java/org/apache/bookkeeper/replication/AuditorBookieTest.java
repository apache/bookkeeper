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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.meta.LedgerAuditorManager;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.apache.bookkeeper.meta.ZkLedgerAuditorManager;
import org.apache.bookkeeper.meta.zk.ZKMetadataDriverBase;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.apache.zookeeper.ZooKeeper;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This test verifies the auditor bookie scenarios which will be monitoring the
 * bookie failures.
 */
public class AuditorBookieTest extends BookKeeperClusterTestCase {
    // Depending on the taste, select the amount of logging
    // by decommenting one of the two lines below
    // private static final Logger LOG = Logger.getRootLogger();
    private static final Logger LOG = LoggerFactory
            .getLogger(AuditorBookieTest.class);
    private String electionPath;
    private HashMap<String, AuditorElector> auditorElectors = new HashMap<String, AuditorElector>();
    private List<ZooKeeper> zkClients = new LinkedList<ZooKeeper>();

    public AuditorBookieTest() {
        super(6);
    }

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        super.setUp();
        startAuditorElectors();

        electionPath = ZKMetadataDriverBase.resolveZkLedgersRootPath(baseConf)
            + "/underreplication/auditorelection";
    }

    @AfterEach
    @Override
    public void tearDown() throws Exception {
        stopAuditorElectors();
        for (ZooKeeper zk : zkClients) {
            zk.close();
        }
        zkClients.clear();
        super.tearDown();
    }

    /**
     * Test should ensure only one should act as Auditor. Starting/shutdown
     * other than auditor bookie shouldn't initiate re-election and multiple
     * auditors.
     */
    @Test
    public void testEnsureOnlySingleAuditor() throws Exception {
        BookieServer auditor = verifyAuditor();

        // shutdown bookie which is not an auditor
        int indexOf = indexOfServer(auditor);
        int bkIndexDownBookie;
        if (indexOf < lastBookieIndex()) {
            bkIndexDownBookie = indexOf + 1;
        } else {
            bkIndexDownBookie = indexOf - 1;
        }
        shutdownBookie(serverByIndex(bkIndexDownBookie));

        startNewBookie();
        startNewBookie();
        // grace period for the auditor re-election if any
        BookieServer newAuditor = waitForNewAuditor(auditor);
        assertSame(
                auditor,
                newAuditor,
                "Auditor re-election is not happened for auditor failure!");
    }

    /**
     * Test Auditor crashes should trigger re-election and another bookie should
     * take over the auditor ship.
     */
    @Test
    public void testSuccessiveAuditorCrashes() throws Exception {
        BookieServer auditor = verifyAuditor();
        shutdownBookie(auditor);

        BookieServer newAuditor1 = waitForNewAuditor(auditor);
        shutdownBookie(newAuditor1);
        BookieServer newAuditor2 = waitForNewAuditor(newAuditor1);
        assertNotSame(
                auditor,
                newAuditor2,
                "Auditor re-election is not happened for auditor failure!");
    }

    /**
     * Test restarting the entire bookie cluster. It shouldn't create multiple
     * bookie auditors.
     */
    @Test
    public void testBookieClusterRestart() throws Exception {
        BookieServer auditor = verifyAuditor();
        for (AuditorElector auditorElector : auditorElectors.values()) {
            assertTrue(auditorElector
                    .isRunning(),
                    "Auditor elector is not running!");
        }
        stopBKCluster();
        stopAuditorElectors();

        startBKCluster(zkUtil.getMetadataServiceUri());
        startAuditorElectors();
        BookieServer newAuditor = waitForNewAuditor(auditor);
        assertNotSame(
                auditor,
                newAuditor,
                "Auditor re-election is not happened for auditor failure!");
    }

    /**
     * Test the vote is deleting from the ZooKeeper during shutdown.
     */
    @Test
    public void testShutdown() throws Exception {
        BookieServer auditor = verifyAuditor();
        shutdownBookie(auditor);

        // waiting for new auditor
        BookieServer newAuditor = waitForNewAuditor(auditor);
        assertNotSame(
                auditor,
                newAuditor,
                "Auditor re-election is not happened for auditor failure!");

        List<String> children = zkc.getChildren(electionPath, false);
        for (String child : children) {
            byte[] data = zkc.getData(electionPath + '/' + child, false, null);
            String bookieIP = new String(data);
            String addr = auditor.getBookieId().toString();
            assertFalse(bookieIP
                    .contains(addr),
                    "AuditorElection cleanup fails");
        }
    }

    /**
     * Test that shutting down the elector of a bookie that is not the auditor
     * doesn't wait for its election, which only ends when the bookie becomes
     * the auditor.
     */
    @Test
    public void testShutdownFollowerElector() throws Exception {
        BookieServer auditor = verifyAuditor();
        String addr = addressByIndex(indexOfServer(auditor) == 0 ? 1 : 0).toString();
        AuditorElector follower = auditorElectors.get(addr);

        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            try {
                follower.shutdown();
            } catch (InterruptedException e) {
                throw new CompletionException(e);
            }
        });
        // well below the 10 seconds shutdown() gives the election before interrupting it
        shutdown.get(5, TimeUnit.SECONDS);

        assertFalse(hasVote(addr), "Vote of the stopped elector is still there");
        assertSame(auditor, verifyAuditor(), "Auditor changed");
    }

    /**
     * Test that closing the auditor manager of a candidate waiting for its turn
     * ends the wait, and the candidate doesn't become the auditor.
     */
    @Test
    public void testCloseReleasesWaitingCandidate() throws Exception {
        verifyAuditor();
        String candidate = "waiting-candidate";
        LedgerAuditorManager lam = bkc.getLedgerManagerFactory().newLedgerAuditorManager();
        CompletableFuture<Void> election = CompletableFuture.runAsync(() -> {
            try {
                lam.tryToBecomeAuditor(candidate, e -> {});
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        Awaitility.await().until(() -> hasVote(candidate));

        lam.close();
        try {
            election.get(5, TimeUnit.SECONDS);
            fail("A closed candidate became the auditor");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException, "Unexpected failure: " + e.getCause());
        }
        assertFalse(hasVote(candidate), "Vote of the closed candidate is still there");
    }

    /**
     * Test that a candidate whose auditor manager closes while it is elected
     * neither publishes itself as the auditor nor reports that it became the auditor.
     */
    @Test
    public void testCloseWhileCandidateIsElected() throws Exception {
        stopAuditorElectors();
        String candidate = "closing-candidate";
        // the candidate waits for the close once it listed the votes, its own first
        CountDownLatch listed = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        ZooKeeper zk = spy(zkc);
        doAnswer(invocation -> {
            Object votes = invocation.callRealMethod();
            listed.countDown();
            closed.await();
            return votes;
        }).when(zk).getChildren(electionPath, false);
        LedgerAuditorManager lam = new ZkLedgerAuditorManager(zk, baseConf, NullStatsLogger.INSTANCE);
        CompletableFuture<Void> election = CompletableFuture.runAsync(() -> {
            try {
                lam.tryToBecomeAuditor(candidate, e -> {});
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        assertTrue(listed.await(10, TimeUnit.SECONDS));

        lam.close();
        closed.countDown();
        try {
            election.get(5, TimeUnit.SECONDS);
            fail("A closed candidate became the auditor");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException, "Unexpected failure: " + e.getCause());
        }
        assertFalse(new String(zkc.getData(electionPath, false, null)).contains(candidate),
                "A closed candidate published itself as the auditor");
    }

    /**
     * Test that an interrupted shutdown of the auditor's elector still stops the
     * auditor and deletes the vote, then propagates the interruption.
     */
    @Test
    public void testInterruptedShutdownStopsAuditor() throws Exception {
        String addr = verifyAuditor().getBookieId().toString();
        AuditorElector elector = auditorElectors.get(addr);
        Awaitility.await().until(() -> elector.getAuditor() != null);
        Auditor auditor = elector.getAuditor();

        CompletableFuture<Throwable> shutdown = new CompletableFuture<>();
        new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                elector.shutdown();
                shutdown.complete(null);
            } catch (Throwable t) {
                shutdown.complete(t);
            }
        }).start();
        Throwable failure = shutdown.get(30, TimeUnit.SECONDS);
        assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);

        assertFalse(auditor.isRunning(), "Auditor still running");
        Awaitility.await().until(() -> !hasVote(addr));
    }

    /**
     * Test that an interrupted shutdown of the elector of a bookie that is not the auditor
     * still deletes its vote, which otherwise stays as long as the ZooKeeper session.
     */
    @Test
    public void testInterruptedShutdownDeletesFollowerVote() throws Exception {
        verifyAuditor();
        String candidate = "interrupted-follower";
        // with the test's client, whose ZooKeeper session outlives the elector
        AuditorElector follower = new AuditorElector(candidate, baseConf, bkc, false);
        follower.start();
        Awaitility.await().until(() -> hasVote(candidate));

        Throwable failure = shutdownInterrupted(follower);
        assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);
        assertFalse(hasVote(candidate), "Vote of the interrupted elector is still there");
    }

    /**
     * Test that an interrupted shutdown of the auditor's elector lets the auditor manager close
     * delete the vote, which is the only deletion once the election has ended.
     */
    @Test
    public void testInterruptedShutdownDeletesAuditorVote() throws Exception {
        stopAuditorElectors();
        String addr = addressByIndex(0).toString();
        // with the test's client, whose ZooKeeper session outlives the elector
        AuditorElector elector = new AuditorElector(addr, baseConf, bkc, false);
        elector.start();
        Awaitility.await().until(() -> elector.getAuditor() != null);

        Throwable failure = shutdownInterrupted(elector);
        assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);
        assertFalse(hasVote(addr), "Vote of the interrupted auditor elector is still there");
    }

    /**
     * Test that an interrupted shutdown lets the election end on its own once the auditor manager
     * closed: the election deletes its vote then, which an interrupt would skip.
     */
    @Test
    public void testInterruptedShutdownLetsElectionDeleteItsVote() throws Exception {
        LedgerAuditorManager lam = mock(LedgerAuditorManager.class);
        CountDownLatch electing = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        CompletableFuture<Boolean> voteDeleted = new CompletableFuture<>();
        // a bookie that is not the auditor: the close ends its election, which then deletes its vote
        doAnswer(invocation -> {
            electing.countDown();
            closed.await();
            try {
                Thread.sleep(100); // deleting the vote
                voteDeleted.complete(true);
            } catch (InterruptedException e) {
                voteDeleted.complete(false);
                throw e;
            }
            throw new IllegalStateException("Auditor manager closed, give up to become auditor");
        }).when(lam).tryToBecomeAuditor(any(), any());
        doAnswer(invocation -> {
            closed.countDown();
            return null;
        }).when(lam).close();
        LedgerManagerFactory lmf = mock(LedgerManagerFactory.class);
        when(lmf.newLedgerAuditorManager()).thenReturn(lam);
        BookKeeper client = mock(BookKeeper.class);
        when(client.getLedgerManagerFactory()).thenReturn(lmf);
        AuditorElector elector = new AuditorElector("closing-follower", baseConf, client, false);
        elector.start();
        assertTrue(electing.await(10, TimeUnit.SECONDS));

        Throwable failure = shutdownInterrupted(elector);
        assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);
        assertTrue(voteDeleted.get(5, TimeUnit.SECONDS),
                "The shutdown interrupted the election before it deleted its vote");
    }

    /**
     * Test that interrupting a shutdown that waits for the auditor manager to close
     * interrupts the close too.
     */
    @Test
    public void testInterruptedShutdownInterruptsManagerClose() throws Exception {
        LedgerAuditorManager lam = mock(LedgerAuditorManager.class);
        // a bookie that is not the auditor: its election waits until the shutdown interrupts it
        doAnswer(invocation -> {
            new CountDownLatch(1).await();
            return null;
        }).when(lam).tryToBecomeAuditor(any(), any());
        // the close waits like for an unreachable ZooKeeper, until it is interrupted
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch releaseClose = new CountDownLatch(1);
        CompletableFuture<Void> closeInterrupted = new CompletableFuture<>();
        doAnswer(invocation -> {
            closing.countDown();
            try {
                releaseClose.await();
            } catch (InterruptedException e) {
                closeInterrupted.complete(null);
                throw e;
            }
            return null;
        }).when(lam).close();
        LedgerManagerFactory lmf = mock(LedgerManagerFactory.class);
        when(lmf.newLedgerAuditorManager()).thenReturn(lam);
        BookKeeper client = mock(BookKeeper.class);
        when(client.getLedgerManagerFactory()).thenReturn(lmf);
        AuditorElector elector = new AuditorElector("blocked-close", baseConf, client, false);
        elector.start();

        CompletableFuture<Throwable> shutdown = new CompletableFuture<>();
        Thread shutdownThread = new Thread(() -> {
            try {
                elector.shutdown();
                shutdown.complete(null);
            } catch (Throwable t) {
                shutdown.complete(t);
            }
        });
        try {
            shutdownThread.start();
            assertTrue(closing.await(10, TimeUnit.SECONDS));
            shutdownThread.interrupt();

            Throwable failure = shutdown.get(5, TimeUnit.SECONDS);
            assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);
            // well below the 10 seconds after which shutdown() interrupts the close anyway
            closeInterrupted.get(5, TimeUnit.SECONDS);
        } finally {
            releaseClose.countDown();
        }
    }

    /**
     * Test that an interrupt that arrives while an interrupted shutdown gives the auditor manager
     * close and the election a second to end is held back until the elector closed its client, and
     * restored then: with the interrupt flag set, closing the client would stop at its first wait.
     */
    @Test
    public void testSecondInterruptIsDeferredUntilClientClosed() throws Exception {
        LedgerAuditorManager lam = mock(LedgerAuditorManager.class);
        CountDownLatch electing = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        CompletableFuture<Boolean> electionInterrupted = new CompletableFuture<>();
        // a bookie that is not the auditor: the close ends its election
        doAnswer(invocation -> {
            electing.countDown();
            try {
                closed.await();
            } catch (InterruptedException e) {
                electionInterrupted.complete(true);
                throw e;
            }
            electionInterrupted.complete(false);
            throw new IllegalStateException("Auditor manager closed, give up to become auditor");
        }).when(lam).tryToBecomeAuditor(any(), any());
        // the close waits until the test has interrupted the shutdown a second time
        CountDownLatch releaseClose = new CountDownLatch(1);
        doAnswer(invocation -> {
            Uninterruptibles.awaitUninterruptibly(releaseClose);
            closed.countDown();
            return null;
        }).when(lam).close();
        LedgerManagerFactory lmf = mock(LedgerManagerFactory.class);
        when(lmf.newLedgerAuditorManager()).thenReturn(lam);
        BookKeeper client = mock(BookKeeper.class);
        when(client.getLedgerManagerFactory()).thenReturn(lmf);
        CompletableFuture<Boolean> interruptedAtClientClose = new CompletableFuture<>();
        doAnswer(invocation -> {
            interruptedAtClientClose.complete(Thread.currentThread().isInterrupted());
            return null;
        }).when(client).close();
        // the elector owns the client, so its shutdown closes it
        AuditorElector elector = new AuditorElector("interrupted-twice", baseConf, client, true);
        elector.start();
        assertTrue(electing.await(10, TimeUnit.SECONDS));

        CountDownLatch interruptedOnce = new CountDownLatch(1);
        CompletableFuture<Throwable> shutdown = new CompletableFuture<>();
        CompletableFuture<Boolean> interruptedAfterShutdown = new CompletableFuture<>();
        Thread shutdownThread = new Thread(() -> {
            Thread.currentThread().interrupt();
            interruptedOnce.countDown();
            try {
                elector.shutdown();
                shutdown.complete(null);
            } catch (Throwable t) {
                shutdown.complete(t);
            }
            interruptedAfterShutdown.complete(Thread.interrupted());
        });
        try {
            shutdownThread.start();
            assertTrue(interruptedOnce.await(10, TimeUnit.SECONDS));
            // the flag clears when the shutdown throws for the first interrupt, then it gives the
            // close and the election their second to end
            Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS)
                    .until(() -> !shutdownThread.isInterrupted());
            shutdownThread.interrupt();
        } finally {
            releaseClose.countDown();
        }

        Throwable failure = shutdown.get(30, TimeUnit.SECONDS);
        assertTrue(failure instanceof InterruptedException, "Unexpected result: " + failure);
        assertFalse(electionInterrupted.get(5, TimeUnit.SECONDS),
                "The second interrupt came after the shutdown stopped waiting for the election");
        assertFalse(interruptedAtClientClose.get(5, TimeUnit.SECONDS),
                "The client was closed with the interrupt flag set");
        assertTrue(interruptedAfterShutdown.get(5, TimeUnit.SECONDS), "The second interrupt was lost");
    }

    /**
     * Test restart of the previous Auditor bookie shouldn't initiate
     * re-election and should create new vote after restarting.
     */
    @Test
    public void testRestartAuditorBookieAfterCrashing() throws Exception {
        BookieServer auditor = verifyAuditor();

        String addr = auditor.getBookieId().toString();

        // restarting Bookie with same configurations.
        ServerConfiguration serverConfiguration = shutdownBookie(auditor);

        auditorElectors.remove(addr);
        startBookie(serverConfiguration);
        // starting corresponding auditor elector

        if (LOG.isDebugEnabled()) {
            LOG.debug("Performing Auditor Election:" + addr);
        }
        startAuditorElector(addr);

        // waiting for new auditor to come
        BookieServer newAuditor = waitForNewAuditor(auditor);
        assertNotSame(
                auditor,
                newAuditor,
                "Auditor re-election is not happened for auditor failure!");
        assertFalse(auditor
                .getBookieId().equals(newAuditor.getBookieId()),
                "No relection after old auditor rejoins");
    }

    private void startAuditorElector(String addr) throws Exception {
        AuditorElector auditorElector = new AuditorElector(addr,
                                                           baseConf);
        auditorElectors.put(addr, auditorElector);
        auditorElector.start();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Starting Auditor Elector");
        }
    }

    private void startAuditorElectors() throws Exception {
        for (BookieId addr : bookieAddresses()) {
            startAuditorElector(addr.toString());
        }
    }

    private void stopAuditorElectors() throws Exception {
        for (AuditorElector auditorElector : auditorElectors.values()) {
            auditorElector.shutdown();
            if (LOG.isDebugEnabled()) {
                LOG.debug("Stopping Auditor Elector!");
            }
        }
    }

    private BookieServer verifyAuditor() throws Exception {
        List<BookieServer> auditors = getAuditorBookie();
        assertEquals(1,
                auditors
                .size(),
                "Multiple Bookies acting as Auditor!");
        if (LOG.isDebugEnabled()) {
            LOG.debug("Bookie running as Auditor:" + auditors.get(0));
        }
        return auditors.get(0);
    }

    private List<BookieServer> getAuditorBookie() throws Exception {
        List<BookieServer> auditors = new LinkedList<BookieServer>();
        byte[] data = zkc.getData(electionPath, false, null);
        assertNotNull(data, "Auditor election failed");
        for (int i = 0; i < bookieCount(); i++) {
            BookieServer bks = serverByIndex(i);
            if (new String(data).contains(bks.getBookieId() + "")) {
                auditors.add(bks);
            }
        }
        return auditors;
    }

    private boolean hasVote(String bookieId) throws Exception {
        for (String child : zkc.getChildren(electionPath, false)) {
            byte[] data = zkc.getData(electionPath + '/' + child, false, null);
            if (new String(data).contains(bookieId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Shut the elector down from an interrupted thread and return what the shutdown threw.
     */
    private static Throwable shutdownInterrupted(AuditorElector elector) throws Exception {
        CompletableFuture<Throwable> shutdown = new CompletableFuture<>();
        new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                elector.shutdown();
                shutdown.complete(null);
            } catch (Throwable t) {
                shutdown.complete(t);
            }
        }).start();
        return shutdown.get(30, TimeUnit.SECONDS);
    }

    private ServerConfiguration shutdownBookie(BookieServer bkServer) throws Exception {
        int index = indexOfServer(bkServer);
        String addr = addressByIndex(index).toString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Shutting down bookie:" + addr);
        }

        // shutdown bookie which is an auditor
        ServerConfiguration conf = killBookie(index);

        // stopping corresponding auditor elector
        auditorElectors.get(addr).shutdown();
        return conf;
    }

    private BookieServer waitForNewAuditor(BookieServer auditor)
            throws Exception {
        BookieServer newAuditor = null;
        int retryCount = 8;
        while (retryCount > 0) {
            try {
                List<BookieServer> auditors = getAuditorBookie();
                if (auditors.size() > 0) {
                    newAuditor = auditors.get(0);
                    if (auditor != newAuditor) {
                        break;
                    }
                }
            } catch (Exception ignore) {
            }
            Thread.sleep(500);
            retryCount--;
        }
        assertNotNull(
                newAuditor,
                "New Auditor is not reelected after auditor crashes");
        verifyAuditor();
        return newAuditor;
    }
}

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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.bookie.BookieJournalTest.writeV5Journal;
import static org.apache.bookkeeper.meta.MetadataDrivers.runFunctionWithRegistrationManager;
import static org.apache.bookkeeper.util.BookKeeperConstants.AVAILABLE_NODE;
import static org.apache.bookkeeper.util.BookKeeperConstants.BOOKIE_STATUS_FILENAME;
import static org.apache.bookkeeper.util.TestUtils.countNumOfFiles;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.BindException;
import java.net.InetAddress;
import java.net.URL;
import java.net.URLConnection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.bookkeeper.bookie.BookieException.DiskPartitionDuplicationException;
import org.apache.bookkeeper.bookie.BookieException.MetadataStoreException;
import org.apache.bookkeeper.bookie.Journal.LastLogMark;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.client.BookKeeperClientStats;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.component.ComponentStarter;
import org.apache.bookkeeper.common.component.Lifecycle;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.util.JsonUtil;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.BookieServiceInfo;
import org.apache.bookkeeper.discover.BookieServiceInfo.Endpoint;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.apache.bookkeeper.http.HttpRouter;
import org.apache.bookkeeper.http.HttpServer;
import org.apache.bookkeeper.http.HttpServerLoader;
import org.apache.bookkeeper.http.service.HttpServiceRequest;
import org.apache.bookkeeper.http.service.HttpServiceResponse;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerManagerFactory;
import org.apache.bookkeeper.meta.MetadataBookieDriver;
import org.apache.bookkeeper.meta.exceptions.MetadataException;
import org.apache.bookkeeper.meta.zk.ZKMetadataBookieDriver;
import org.apache.bookkeeper.meta.zk.ZKMetadataDriverBase;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.proto.BookieServiceInfoFormat;
import org.apache.bookkeeper.replication.AutoRecoveryMain;
import org.apache.bookkeeper.replication.ReplicationStats;
import org.apache.bookkeeper.server.Main;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.server.http.service.BookieStateReadOnlyService;
import org.apache.bookkeeper.server.service.AutoRecoveryService;
import org.apache.bookkeeper.server.service.BookieService;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stats.prometheus.PrometheusMetricsProvider;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.LoggerOutput;
import org.apache.bookkeeper.util.PortManager;
import org.apache.bookkeeper.versioning.Version;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.bookkeeper.zookeeper.ZooKeeperClient;
import org.apache.commons.io.FileUtils;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.LoggingEvent;

/**
 * Testing bookie initialization cases.
 */
public class BookieInitializationTest extends BookKeeperClusterTestCase {
    private static final Logger LOG = LoggerFactory
            .getLogger(BookieInitializationTest.class);

    private static ObjectMapper om = new ObjectMapper();

    @RegisterExtension
    public LoggerOutput loggerOutput = new LoggerOutput();

    public BookieInitializationTest() {
        super(0);
    }

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        String ledgersPath = "/ledgers" + testName;
        super.setUp(ledgersPath);
        zkUtil.createBKEnsemble(ledgersPath);
    }

    @AfterEach
    @Override
    public void tearDown() throws Exception {
        super.tearDown();
    }

    @Test
    public void testOneJournalReplayForBookieRestartInReadOnlyMode() throws Exception {
        testJournalReplayForBookieRestartInReadOnlyMode(1);
    }

    @Test
    public void testMultipleJournalReplayForBookieRestartInReadOnlyMode() throws Exception {
        testJournalReplayForBookieRestartInReadOnlyMode(4);
    }

    /**
     * Tests that journal replay works correctly when bookie crashes and starts up in RO mode.
     */
    private void testJournalReplayForBookieRestartInReadOnlyMode(int numOfJournalDirs) throws Exception {
        File tmpLedgerDir = tmpDirs.createNew("DiskCheck", "test");
        File tmpJournalDir = tmpDirs.createNew("DiskCheck", "test");

        String[] journalDirs = new String[numOfJournalDirs];
        for (int i = 0; i < numOfJournalDirs; i++) {
            journalDirs[i] = tmpJournalDir.getAbsolutePath() + "/journal-" + i;
        }

        final ServerConfiguration conf = newServerConfiguration()
                .setJournalDirsName(journalDirs)
                .setLedgerDirNames(new String[] { tmpLedgerDir.getPath() })
                .setDiskCheckInterval(1000)
                .setLedgerStorageClass(SortedLedgerStorage.class.getName())
                .setAutoRecoveryDaemonEnabled(false)
                .setZkTimeout(5000);

        // The restarted read-only bookies below share a single metadata driver and
        // registration manager, i.e. a single ZooKeeper session: the ephemeral
        // registration znode left behind by the previous instance is then owned by
        // the same session, so re-registering succeeds without waiting for the
        // previous session to expire. (Each restarted bookie adds a registration
        // listener to the shared manager and there is no remove API; the listeners
        // only fire on a session expiry, which does not happen within this test.)
        ClientConfiguration clientConf = new ClientConfiguration();
        clientConf.setMetadataServiceUri(metadataServiceUri);
        try (MetadataBookieDriver metadataDriver =
                     BookieResources.createMetadataDriver(conf, NullStatsLogger.INSTANCE);
             RegistrationManager registrationManager = metadataDriver.createRegistrationManager()) {

            BookieServer server = new MockBookieServer(conf);
            server.start();

            List<LastLogMark> lastLogMarkList = new ArrayList<>(journalDirs.length);

            for (int i = 0; i < journalDirs.length; i++) {
                Journal journal = ((BookieImpl) server.getBookie()).journals.get(i);
                // LastLogMark should be (0, 0) at the bookie clean start
                journal.getLastLogMark().readLog();
                lastLogMarkList.add(journal.getLastLogMark().markLog());
                assertEquals(0, lastLogMarkList.get(i).getCurMark().compare(new LogMark(0, 0)));
            }

            // Created only after the bookie registered, so the client sees the
            // writable bookie in its initial read of the available list instead
            // of racing the registration watch.
            try (BookKeeper bkClient = new BookKeeper(clientConf)) {
                // Create multiple ledgers for adding entries to multiple journals
                for (int i = 0; i < journalDirs.length; i++) {
                    LedgerHandle lh = bkClient.createLedger(1, 1, 1, DigestType.CRC32, "passwd".getBytes());
                    long entryId = -1;
                    // Ensure that we have non-zero number of entries
                    long numOfEntries = new Random().nextInt(10) + 3;
                    for (int j = 0; j < numOfEntries; j++) {
                        entryId = lh.addEntry("data".getBytes());
                    }
                    assertEquals(entryId, (numOfEntries - 1));
                    lh.close();
                }
            }

            for (int i = 0; i < journalDirs.length; i++) {
                Journal journal = ((BookieImpl) server.getBookie()).journals.get(i);
                // In-memory LastLogMark should be updated with every write to journal
                assertTrue(journal.getLastLogMark().getCurMark().compare(lastLogMarkList.get(i).getCurMark()) > 0);
                lastLogMarkList.set(i, journal.getLastLogMark().markLog());
            }

            // Kill Bookie abruptly before entries are flushed to disk
            server.shutdown();

            conf.setDiskUsageThreshold(0.001f)
                    .setDiskUsageWarnThreshold(0.0f).setReadOnlyModeEnabled(true).setIsForceGCAllowWhenNoSpace(true)
                    .setMinUsableSizeForIndexFileCreation(5 * 1024);
            server = new BookieServer(
                    conf,
                    TestBookieImpl.buildReadOnly(new TestBookieImpl.ResourceBuilder(conf)
                            .withMetadataDriver(metadataDriver)
                            .withRegistrationManager(registrationManager)
                            .build()),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());

            for (int i = 0; i < journalDirs.length; i++) {
                Journal journal = ((BookieImpl) server.getBookie()).journals.get(i);
                // LastLogMark should be (0, 0) before bookie restart since bookie crashed before persisting lastMark
                assertEquals(0, journal.getLastLogMark().getCurMark().compare(new LogMark(0, 0)));
            }

            int numOfRestarts = 3;
            // Restart server multiple times to ensure that logs are never replayed and new files are not generated
            for (int i = 0; i < numOfRestarts; i++) {

                int txnBefore = countNumOfFiles(conf.getJournalDirs(), "txn");
                int logBefore = countNumOfFiles(conf.getLedgerDirs(), "log");
                int idxBefore = countNumOfFiles(conf.getLedgerDirs(), "idx");

                server.start();

                for (int j = 0; j < journalDirs.length; j++) {
                    Journal journal = ((BookieImpl) server.getBookie()).journals.get(j);
                    assertTrue(journal.getLastLogMark().getCurMark()
                            .compare(lastLogMarkList.get(j).getCurMark()) > 0);
                    lastLogMarkList.set(j, journal.getLastLogMark().markLog());
                }

                server.shutdown();

                // Every bookie restart initiates a new journal file
                // Journals should not be replayed everytime since lastMark gets updated everytime
                // New EntryLog files should not be generated.
                assertEquals(journalDirs.length, (countNumOfFiles(conf.getJournalDirs(), "txn") - txnBefore));

                // First restart should replay journal and generate new log/index files
                // Subsequent runs should not generate new files (but can delete older ones)
                if (i == 0) {
                    assertTrue((countNumOfFiles(conf.getLedgerDirs(), "log") - logBefore) > 0);
                    assertTrue((countNumOfFiles(conf.getLedgerDirs(), "idx") - idxBefore) > 0);
                } else {
                    assertTrue((countNumOfFiles(conf.getLedgerDirs(), "log") - logBefore) <= 0);
                    assertTrue((countNumOfFiles(conf.getLedgerDirs(), "idx") - idxBefore) <= 0);
                }

                server = new BookieServer(
                        conf,
                        TestBookieImpl.buildReadOnly(new TestBookieImpl.ResourceBuilder(conf)
                                .withMetadataDriver(metadataDriver)
                                .withRegistrationManager(registrationManager)
                                .build()),
                        NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                        new MockUncleanShutdownDetection());
            }
        }
    }

    /**
     * Verify the bookie server exit code. On ZooKeeper exception, should return
     * exit code ZK_REG_FAIL = 4
     */
    @Test
    public void testExitCodeZK_REG_FAIL() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setMetadataServiceUri(metadataServiceUri);


        // simulating ZooKeeper exception by assigning a closed zk client to bk
        MetadataBookieDriver metadataDriver = spy(BookieResources.createMetadataDriver(conf, NullStatsLogger.INSTANCE));
        RegistrationManager rm = spy(metadataDriver.createRegistrationManager());
        doThrow(new MetadataStoreException("mocked exception"))
            .when(rm)
            .registerBookie(any(BookieId.class), anyBoolean(), any(BookieServiceInfo.class));
        doReturn(rm)
            .when(metadataDriver).createRegistrationManager();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf)
            .withMetadataDriver(metadataDriver)
            .withRegistrationManager(rm).build();
        BookieServer bkServer = new BookieServer(conf, new TestBookieImpl(resources),
                                                 NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                                                 new MockUncleanShutdownDetection());

        try {
            assertThatThrownBy(bkServer::start)
                .isInstanceOf(IOException.class);
            assertEquals(ExitCode.ZK_REG_FAIL, bkServer.getExitCode(),
                         "Failed to return ExitCode.ZK_REG_FAIL");
        } finally {
            bkServer.shutdown();
        }
    }

    /**
     * Verify that the exit code of a completed clean shutdown is preserved:
     * a late shutdown trigger, such as the one a critical thread fires while
     * the bookie is already shutting down, must not overwrite it.
     */
    @Test
    public void testExitCodeNotOverwrittenAfterLateShutdownTrigger() throws Exception {
        final ServerConfiguration conf = newServerConfiguration();

        BookieServer server = new BookieServer(conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        server.start();
        assertThat(server.getBookie().isRunning()).isTrue();

        // clean shutdown
        server.shutdown();
        assertThat(server.getExitCode()).isEqualTo(ExitCode.OK);

        // a late shutdown trigger, as the journal thread would fire while the
        // bookie is shutting down, must not rewrite the clean exit code
        ((BookieImpl) server.getBookie()).shutdown(ExitCode.BOOKIE_EXCEPTION);
        assertThat(server.getBookie().getExitCode()).isEqualTo(ExitCode.OK);
        assertThat(server.getExitCode()).isEqualTo(ExitCode.OK);
    }

    /**
     * Verify that an unchecked exception escaping bookie.start() (instead of
     * the bookie handling the failure via shutdown(exitCode)) still leaves a
     * non-OK exit code on the server, so the process does not exit with OK.
     */
    @Test
    public void testExitCodeWhenBookieStartThrowsUncheckedException() throws Exception {
        final ServerConfiguration conf = newServerConfiguration();

        Bookie bookie = mock(Bookie.class);
        doThrow(new RuntimeException("mocked bookie start failure"))
            .when(bookie).start();

        BookieServer server = new BookieServer(conf, bookie,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());

        assertThatThrownBy(server::start)
            .isInstanceOf(RuntimeException.class)
            .hasMessage("mocked bookie start failure");
        assertThat(server.getExitCode()).isEqualTo(ExitCode.BOOKIE_EXCEPTION);
        server.shutdown();
    }

    /**
     * Verify that a failure occurring after the bookie itself has started, e.g.
     * the unclean shutdown detection failing to register the startup, still
     * leaves a non-OK exit code on the server and shuts the already running
     * bookie down.
     */
    @Test
    public void testExitCodeWhenStartupFailsAfterBookieStarted() throws Exception {
        final ServerConfiguration conf = newServerConfiguration();

        UncleanShutdownDetection uncleanShutdownDetection = mock(UncleanShutdownDetection.class);
        doThrow(new IOException("mocked registerStartUp failure"))
            .when(uncleanShutdownDetection).registerStartUp();

        BookieServer server = new BookieServer(conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                uncleanShutdownDetection);
        try {
            assertThatThrownBy(server::start)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("mocked registerStartUp failure");
            assertThat(server.getExitCode()).isEqualTo(ExitCode.BOOKIE_EXCEPTION);
            assertThat(server.getBookie().isRunning())
                .as("Bookie should be shut down on a failed startup")
                .isFalse();
        } finally {
            server.shutdown();
        }
    }

    /**
     * Verify that a shutdown triggered while the bookie is still starting is not
     * undone by the rest of the startup. A ZooKeeper session expiry during journal
     * replay shuts the bookie down before initState() marks it as running; start()
     * then resumes, marks it as running and fails to register because the state
     * manager is already stopped. That second shutdown must still release the
     * bookie instead of being ignored as a repeated one, otherwise the server
     * starts serving with a bookie that can never be shut down again.
     */
    @Test
    public void testShutdownTriggeredDuringStartupStillStopsBookie() throws Exception {
        final ServerConfiguration conf = newServerConfiguration();

        MetadataBookieDriver metadataDriver =
                BookieResources.createMetadataDriver(conf, NullStatsLogger.INSTANCE);
        try {
            // every registration fails, as it would while the metadata store is unavailable
            RegistrationManager rm = spy(metadataDriver.createRegistrationManager());
            doThrow(new MetadataStoreException("mocked exception"))
                .when(rm).registerBookie(any(BookieId.class), anyBoolean(), any(BookieServiceInfo.class));
            AtomicReference<RegistrationManager.RegistrationListener> registrationListener = new AtomicReference<>();
            doAnswer(invocation -> {
                registrationListener.set(invocation.getArgument(0));
                return null;
            }).when(rm).addRegistrationListener(any());

            LedgerManagerFactory lmFactory = metadataDriver.getLedgerManagerFactory();
            LedgerManager ledgerManager = lmFactory.newLedgerManager();
            DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
            LedgerDirsManager ledgerDirsManager =
                    BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
            LedgerDirsManager indexDirsManager = BookieResources.createIndexDirsManager(
                    conf, diskChecker, NullStatsLogger.INSTANCE, ledgerDirsManager);
            LedgerStorage storage = BookieResources.createLedgerStorage(
                    conf, ledgerManager, ledgerDirsManager, indexDirsManager,
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT);

            // LedgerStorage#start is the last step of Bookie#start before initState():
            // hold the starting thread there, so that the shutdown trigger below
            // arrives before the bookie is marked as running.
            CountDownLatch startReachedStorage = new CountDownLatch(1);
            CountDownLatch resumeStorage = new CountDownLatch(1);
            LedgerStorage blockingStorage = mock(LedgerStorage.class, delegatesTo(storage));
            doAnswer(invocation -> {
                startReachedStorage.countDown();
                resumeStorage.await();
                storage.start();
                return null;
            }).when(blockingStorage).start();

            BookieServer server = new BookieServer(conf,
                    new TestBookieImpl(new TestBookieImpl.Resources(conf, metadataDriver, rm, lmFactory,
                            ledgerManager, blockingStorage, diskChecker, ledgerDirsManager, indexDirsManager)),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            Bookie bookie = server.getBookie();

            AtomicReference<Throwable> startFailure = new AtomicReference<>();
            Thread starter = new Thread(() -> {
                try {
                    server.start();
                } catch (Throwable t) {
                    startFailure.set(t);
                }
            }, "bookie-starter-during-shutdown");
            starter.start();
            try {
                assertThat(startReachedStorage.await(30, TimeUnit.SECONDS)).isTrue();

                // the session expiry is signaled while the bookie is still starting:
                // re-registering fails and triggers the bookie shutdown
                registrationListener.get().onRegistrationExpired();
                Awaitility.await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertThat(bookie.getExitCode()).isEqualTo(ExitCode.ZK_REG_FAIL));
            } finally {
                // let start() resume: it marks the bookie as running and fails to register
                resumeStorage.countDown();
                try {
                    starter.join(TimeUnit.MINUTES.toMillis(1));
                } finally {
                    server.shutdown();
                }
            }

            assertThat(startFailure.get())
                    .as("the bookie must not finish starting after a shutdown was triggered")
                    .isInstanceOf(IOException.class);
            assertThat(bookie.isRunning()).isFalse();
            assertThat(server.isRunning()).isFalse();
            assertThat(server.getExitCode()).isEqualTo(ExitCode.ZK_REG_FAIL);
        } finally {
            metadataDriver.close();
        }
    }

    @Test
    public void testBookieRegistrationWithSameZooKeeperClient() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri)
            .setListeningInterface(null);

        BookieId bookieId = BookieImpl.getBookieId(conf);
        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);
        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf, rm)) {
            manager.registerBookie(true).get();
            assertTrue(
                rm.isBookieRegistered(bookieId),
                "Bookie registration node doesn't exists!");

            // test register bookie again if the registration node is created by itself.
            manager.registerBookie(true).get();
            assertTrue(
                rm.isBookieRegistered(bookieId),
                "Bookie registration node doesn't exists!");
        }
    }

    /**
     * Verify the bookie reg. Restarting bookie server will wait for the session
     * timeout when previous reg node exists in zk. On zNode delete event,
     * should continue startup
     */
    @Test
    public void testBookieRegistration() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri)
            .setListeningInterface(null);

        String bookieId = BookieImpl.getBookieAddress(conf).toString();
        final String bkRegPath = ZKMetadataDriverBase.resolveZkLedgersRootPath(conf)
            + "/" + AVAILABLE_NODE + "/" + bookieId;
        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);
        metadataDriver.initialize(conf, NullStatsLogger.INSTANCE);

        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf, rm)) {
            manager.registerBookie(true).get();
        }
        Stat bkRegNode1 = zkc.exists(bkRegPath, false);
        assertNotNull(bkRegNode1, "Bookie registration has been failed");

        // simulating bookie restart, on restart bookie will create new
        // zkclient and doing the registration.
        try (MetadataBookieDriver newDriver = new ZKMetadataBookieDriver()) {
            newDriver.initialize(conf, NullStatsLogger.INSTANCE);

            try (ZooKeeperClient newZk = createNewZKClient()) {
                // deleting the znode, so that the bookie registration should
                // continue successfully on NodeDeleted event
                new Thread(() -> {
                    try {
                        Thread.sleep(conf.getZkTimeout() / 3);
                        zkc.delete(bkRegPath, -1);
                    } catch (Exception e) {
                        // Not handling, since the testRegisterBookie will fail
                        LOG.error("Failed to delete the znode :" + bkRegPath, e);
                    }
                }).start();

                try (RegistrationManager newRm = newDriver.createRegistrationManager();
                     StateManager newMgr = new BookieStateManager(conf, newRm)) {
                    newMgr.registerBookie(true).get();
                } catch (IOException e) {
                    Throwable t = e.getCause();
                    if (t instanceof KeeperException) {
                        KeeperException ke = (KeeperException) t;
                        assertTrue(ke.code() != KeeperException.Code.NODEEXISTS,
                                "ErrorCode:" + ke.code()
                                + ", Registration node exists");
                    }
                    throw e;
                }

                // verify ephemeral owner of the bkReg znode
                Stat bkRegNode2 = newZk.exists(bkRegPath, false);
                assertNotNull(bkRegNode2, "Bookie registration has been failed");
                assertTrue(bkRegNode1
                    .getEphemeralOwner() != bkRegNode2.getEphemeralOwner(),
                    "Bookie is referring to old registration znode:"
                    + bkRegNode1 + ", New ZNode:" + bkRegNode2);
            }
        }
    }

    @Test
    @Timeout(20)
    public void testBookieRegistrationWithFQDNHostNameAsBookieID() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setMetadataServiceUri(metadataServiceUri)
            .setUseHostNameAsBookieID(true)
            .setListeningInterface(null);

        final BookieId bookieId =
                BookieId.parse(InetAddress.getLocalHost().getCanonicalHostName() + ":" + conf.getBookiePort());

        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);

        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf, rm)) {
            manager.registerBookie(true).get();
            assertTrue(rm.isBookieRegistered(bookieId),
                "Bookie registration node doesn't exists!");
        }
    }

    @Test
    @Timeout(20)
    public void testBookieRegistrationWithShortHostNameAsBookieID() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setMetadataServiceUri(metadataServiceUri)
            .setUseHostNameAsBookieID(true)
            .setUseShortHostName(true)
            .setListeningInterface(null);

        final BookieId bookieId = BookieId.parse(InetAddress.getLocalHost().getCanonicalHostName().split("\\.", 2)[0]
            + ":" + conf.getBookiePort());
        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);

        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf, rm)) {
            manager.registerBookie(true).get();
            assertTrue(rm.isBookieRegistered(bookieId),
                "Bookie registration node doesn't exists!");
        }
    }

    /**
     * Verify the bookie registration, it should throw
     * KeeperException.NodeExistsException if the znode still exists even after
     * the zk session timeout.
     */
    @Test
    public void testRegNodeExistsAfterSessionTimeOut() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setMetadataServiceUri(metadataServiceUri)
            .setListeningInterface(null);

        BookieId bookieId = BookieId.parse(InetAddress.getLocalHost().getHostAddress() + ":"
                + conf.getBookiePort());
        String bkRegPath = ZKMetadataDriverBase.resolveZkLedgersRootPath(conf) + "/" + AVAILABLE_NODE + "/" + bookieId;

        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);

        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf, rm)) {
            manager.registerBookie(true).get();
            assertTrue(rm.isBookieRegistered(bookieId),
                "Bookie registration node doesn't exists!");
        }
        Stat bkRegNode1 = zkc.exists(bkRegPath, false);
        assertNotNull(bkRegNode1,
            "Bookie registration has been failed");

        // simulating bookie restart, on restart bookie will create new
        // zkclient and doing the registration.
        try (MetadataBookieDriver newDriver = new ZKMetadataBookieDriver()) {
            newDriver.initialize(conf, NullStatsLogger.INSTANCE);

            try (RegistrationManager newRm = newDriver.createRegistrationManager();
                 StateManager newMgr = new BookieStateManager(conf, newRm)) {
                newMgr.registerBookie(true).get();
                fail("Should throw NodeExistsException as the znode is not getting expired");
            } catch (ExecutionException ee) {
                Throwable e = ee.getCause(); // IOException
                Throwable t1 = e.getCause(); // BookieException.MetadataStoreException
                Throwable t2 = t1.getCause(); // IOException
                Throwable t3 = t2.getCause(); // KeeperException.NodeExistsException

                if (t3 instanceof KeeperException) {
                    KeeperException ke = (KeeperException) t3;
                    assertTrue(ke.code() == KeeperException.Code.NODEEXISTS,
                            "ErrorCode:" + ke.code()
                            + ", Registration node doesn't exists");

                    // verify ephemeral owner of the bkReg znode
                    Stat bkRegNode2 = zkc.exists(bkRegPath, false);
                    assertNotNull(bkRegNode2,
                        "Bookie registration has been failed");
                    assertTrue(
                        bkRegNode1.getEphemeralOwner() == bkRegNode2
                            .getEphemeralOwner(),
                        "Bookie wrongly registered. Old registration znode:"
                            + bkRegNode1 + ", New znode:" + bkRegNode2);
                    return;
                }
                throw ee;
            }
        }
    }

    @Test
    @Timeout(20)
    public void testBookieRegistrationBookieServiceInfo() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setMetadataServiceUri(metadataServiceUri)
            .setUseHostNameAsBookieID(true)
            .setUseShortHostName(true)
            .setListeningInterface(null);

        final BookieId bookieId = BookieId.parse(InetAddress.getLocalHost().getCanonicalHostName().split("\\.", 2)[0]
                + ":" + conf.getBookiePort());
        String bkRegPath = ZKMetadataDriverBase.resolveZkLedgersRootPath(conf) + "/" + AVAILABLE_NODE + "/" + bookieId;

        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);

        Endpoint endpoint = new Endpoint("test", 1281, "localhost", "bookie-rpc",
                Collections.emptyList(), Collections.emptyList());
        BookieServiceInfo bsi = new BookieServiceInfo(Collections.emptyMap(), Arrays.asList(endpoint));
        Supplier<BookieServiceInfo> supplier = () -> bsi;

        DiskChecker diskChecker = new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold());
        LedgerDirsManager ledgerDirsManager = new LedgerDirsManager(
                conf, conf.getLedgerDirs(), diskChecker);
        try (RegistrationManager rm = metadataDriver.createRegistrationManager();
             StateManager manager = new BookieStateManager(conf,
                NullStatsLogger.INSTANCE,
                rm, ledgerDirsManager, supplier)) {
            manager.registerBookie(true).get();
            assertTrue(rm.isBookieRegistered(bookieId),
                    "Bookie registration node doesn't exists!");
        }
        Stat bkRegNode = zkc.exists(bkRegPath, false);
        assertNotNull(bkRegNode, "Bookie registration has been failed");

        byte[] bkRegNodeData = zkc.getData(bkRegPath, null, null);
        assertFalse(bkRegNodeData == null || bkRegNodeData.length == 0, "Bookie service info not written");

        BookieServiceInfoFormat serializedBookieServiceInfo = new BookieServiceInfoFormat();
        serializedBookieServiceInfo.parseFrom(bkRegNodeData);
        BookieServiceInfoFormat.Endpoint serializedEndpoint = serializedBookieServiceInfo.getEndpointAt(0);
        assertNotNull(serializedEndpoint, "Serialized Bookie endpoint not found");

        assertEquals(endpoint.getId(), serializedEndpoint.getId());
        assertEquals(endpoint.getHost(), serializedEndpoint.getHost());
        assertEquals(endpoint.getPort(), serializedEndpoint.getPort());
    }

    /**
     * Verify user cannot start if user is in permittedStartupUsers conf list BKException BKUnauthorizedAccessException
     * if cannot start.
     */
    @Test
    public void testUserNotPermittedToStart() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        conf.setMetadataServiceUri(null)
            .setBookiePort(port)
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() });
        String userString = "larry, curly,moe,,";
        conf.setPermittedStartupUsers(userString);
        BookieServer bs1 = null;

        boolean sawException = false;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());

            fail("Bookkeeper should not have started since current user isn't in permittedStartupUsers");
        } catch (BookieException.BookieUnauthorizedAccessException buae) {
            sawException = true;
        } finally {
            if (bs1 != null && bs1.isRunning()) {
                bs1.shutdown();
            }
        }
        assertTrue(sawException, "Should have thrown exception");
    }

    /**
     * Verify user cannot start if user is in permittedStartupUsers conf list BKException BKUnauthorizedAccessException
     * if cannot start.
     */
    @Test
    public void testUserPermittedToStart() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        conf.setMetadataServiceUri(null)
            .setBookiePort(port)
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() });

        BookieServer bs1 = null;

        // Multiple commas
        String userString = "larry,,,curly ," + System.getProperty("user.name") + " ,moe";
        conf.setPermittedStartupUsers(userString);
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            bs1.start();
        } catch (BookieException.BookieUnauthorizedAccessException buae) {
            fail("Bookkeeper should have started since current user is in permittedStartupUsers");
        } finally {
            if (bs1 != null && bs1.isRunning()) {
                bs1.shutdown();
            }
        }

        // Comma at end
        userString = "larry ,curly, moe," + System.getProperty("user.name") + ",";
        conf.setPermittedStartupUsers(userString);
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            bs1.start();
        } catch (BookieException.BookieUnauthorizedAccessException buae) {
            fail("Bookkeeper should have started since current user is in permittedStartupUsers");
        } finally {
            if (bs1 != null && bs1.isRunning()) {
                bs1.shutdown();
            }
        }
    }

    /**
     * Verify user can start if user is not in permittedStartupUsers but it is empty BKException
     * BKUnauthorizedAccessException if cannot start.
     */
    @Test
    public void testUserPermittedToStartWithMissingProperty() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        LOG.info("{}", conf);

        int port = PortManager.nextFreePort();
        conf.setMetadataServiceUri(null)
            .setBookiePort(port)
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() });
        BookieServer bs1 = null;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            bs1.start();
        } catch (BookieException.BookieUnauthorizedAccessException buae) {
            fail("Bookkeeper should have started since permittedStartupUser is not specified");
        } finally {
            if (bs1 != null && bs1.isRunning()) {
                bs1.shutdown();
            }
        }
    }

    /**
     * Verify duplicate bookie server startup. Should throw
     * java.net.BindException if already BK server is running
     */
    @Test
    public void testDuplicateBookieServerStartup() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        conf.setBookiePort(port)
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setMetadataServiceUri(metadataServiceUri);
        BookieServer bs1 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bs1.start();
        BookieServer bs2 = null;
        // starting bk server with same conf
        try {
            bs2 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            bs2.start();
            fail("Should throw BindException, as the bk server is already running!");
        } catch (BindException e) {
            // Ok
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("bind"),
                    "BKServer allowed duplicate Startups!");
        } finally {
            bs1.shutdown();
            if (bs2 != null) {
                bs2.shutdown();
            }
        }
    }

    @Test
    public void testBookieServiceExceptionHandler() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "exception-handler");
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        conf.setBookiePort(port)
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setMetadataServiceUri(metadataServiceUri);

        BookieConfiguration bkConf = new BookieConfiguration(conf);
        BookieService service = new BookieService(
                bkConf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, BookieResources.createAllocator(conf),
                new MockUncleanShutdownDetection());
        CompletableFuture<Void> startFuture = ComponentStarter.startComponent(service);

        // shutdown the bookie service
        service.getServer().getBookie().shutdown();

        // the bookie service lifecycle component should be shutdown.
        startFuture.get();
    }

    /**
     * Mock InterleavedLedgerStorage class where addEntry is mocked to throw
     * OutOfMemoryError.
     */
    public static class MockInterleavedLedgerStorage extends InterleavedLedgerStorage {
        AtomicInteger atomicInt = new AtomicInteger(0);

        @Override
        public long addEntry(ByteBuf entry) throws IOException {
            if (atomicInt.incrementAndGet() == 10) {
                throw new OutOfMemoryError("Some Injected Exception");
            }
            return super.addEntry(entry);
        }
    }

    @Test
    public void testBookieStartException() throws Exception {
        File journalDir = tmpDirs.createNew("bookie", "journal");
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        File ledgerDir = tmpDirs.createNew("bookie", "ledger");
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));

        /*
         * add few entries to journal file.
         */
        int numOfEntries = 100;
        writeV5Journal(BookieImpl.getCurrentDirectory(journalDir), numOfEntries,
                "testV5Journal".getBytes());

        /*
         * This Bookie is configured to use MockInterleavedLedgerStorage.
         * MockInterleavedLedgerStorage throws an Error for addEntry request.
         * This is to simulate Bookie/BookieServer/BookieService 'start' failure
         * because of 'Bookie.readJournal' failure.
         */
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        conf.setBookiePort(port).setJournalDirName(journalDir.getPath())
                .setLedgerDirNames(new String[] { ledgerDir.getPath() }).setMetadataServiceUri(metadataServiceUri)
                .setLedgerStorageClass(MockInterleavedLedgerStorage.class.getName());

        BookieConfiguration bkConf = new BookieConfiguration(conf);
        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);
        try (RegistrationManager rm = metadataDriver.createRegistrationManager()) {
            /*
             * create cookie and write it to JournalDir/LedgerDir.
             */
            String instanceId = rm.getClusterInstanceId();
            Cookie.Builder cookieBuilder = Cookie.generateCookie(conf).setInstanceId(instanceId);
            Cookie cookie = cookieBuilder.build();
            cookie.writeToDirectory(new File(journalDir, "current"));
            cookie.writeToDirectory(new File(ledgerDir, "current"));
            Versioned<byte[]> newCookie = new Versioned<>(
                    cookie.toString().getBytes(UTF_8), Version.NEW
            );
            rm.writeCookie(BookieImpl.getBookieId(conf), newCookie);
        }

        /*
         * Create LifecycleComponent for BookieServer and start it.
         */
        LifecycleComponent server = Main.buildBookieServer(bkConf);

        /*
         * Since Bookie/BookieServer/BookieService is expected to fail, it would
         * cause bookie-server component's exceptionHandler to get triggered.
         * This exceptionHandler makes sure all of the components get closed,
         * and ComponentStarter waits for that shutdown before propagating the
         * failure.
         */
        assertThatThrownBy(() -> ComponentStarter.startComponent(server))
                .isInstanceOf(OutOfMemoryError.class);

        /*
         * make sure that Component's exceptionHandler is called by checking if
         * the error message of ExceptionHandler is logged. This Log message is
         * defined in anonymous exceptionHandler class defined in
         * ComponentStarter.startComponent method.
         */
        loggerOutput.expect((List<LoggingEvent> logEvents) -> {
            assertThat(logEvents)
                    .anySatisfy(event -> assertThat(event.getMessage())
                            .contains("Triggered exceptionHandler of Component"));
        });
    }

    /**
     * Test that if the journal reads an entry with negative length, it shuts down
     * the bookie normally. An admin should look to see what has
     * happened in this case.
     */
    @Test
    public void testNegativeLengthEntryBookieShutdown() throws Exception {
        File journalDir = tmpDirs.createNew("bookie", "journal");
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(journalDir));

        File ledgerDir = tmpDirs.createNew("bookie", "ledger");
        BookieImpl.checkDirectoryStructure(BookieImpl.getCurrentDirectory(ledgerDir));

        writeV5Journal(BookieImpl.getCurrentDirectory(journalDir), 5,
                "testV5Journal".getBytes(), true);

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(journalDir.getPath())
                .setLedgerDirNames(new String[] { ledgerDir.getPath() })
                .setMetadataServiceUri(null);

        Bookie b = null;
        try {
            b = new TestBookieImpl(conf);
            b.start();
            assertFalse(b.isRunning(),
                    "Bookie should shutdown normally after catching IOException"
                    + " due to corrupt entry with negative length");
        } finally {
            if (b != null) {
                b.shutdown();
            }
        }
    }

    @Test
    public void testAutoRecoveryServiceExceptionHandler() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri);

        BookieConfiguration bkConf = new BookieConfiguration(conf);
        AutoRecoveryService service = new AutoRecoveryService(bkConf, NullStatsLogger.INSTANCE);
        CompletableFuture<Void> startFuture = ComponentStarter.startComponent(service);

        // shutdown the AutoRecovery service
        service.getAutoRecoveryServer().shutdown();

        // the AutoRecovery lifecycle component should be shutdown.
        startFuture.get();
    }

    /**
     * Verify bookie server starts up on ephemeral ports.
     */
    @Test
    public void testBookieServerStartupOnEphemeralPorts() throws Exception {
        File tmpDir1 = tmpDirs.createNew("bookie", "test1");
        File tmpDir2 = tmpDirs.createNew("bookie", "test2");

        ServerConfiguration conf1 = TestBKConfiguration.newServerConfiguration();
        conf1.setBookiePort(0)
            .setJournalDirName(tmpDir1.getPath())
            .setLedgerDirNames(
                new String[] { tmpDir1.getPath() })
            .setMetadataServiceUri(null);
        assertEquals(0, conf1.getBookiePort());
        BookieServer bs1 = new BookieServer(
                conf1, new TestBookieImpl(conf1),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bs1.start();
        assertFalse(0 == conf1.getBookiePort());

        // starting bk server with same conf
        ServerConfiguration conf2 = TestBKConfiguration.newServerConfiguration();
        conf2.setBookiePort(0)
            .setJournalDirName(tmpDir2.getPath())
            .setLedgerDirNames(
                new String[] { tmpDir2.getPath() })
            .setMetadataServiceUri(null);
        BookieServer bs2 = new BookieServer(
                conf2, new TestBookieImpl(conf2),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());

        bs2.start();
        assertFalse(0 == conf2.getBookiePort());

        // these two bookies are listening on different ports eventually
        assertFalse(conf1.getBookiePort() == conf2.getBookiePort());
    }

    /**
     * Verify bookie start behaviour when ZK Server is not running.
     */
    @Test
    public void testStartBookieWithoutZKServer() throws Exception {
        zkUtil.killCluster();

        File tmpDir = tmpDirs.createNew("bookie", "test");

        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setJournalDirName(tmpDir.getPath())
                .setLedgerDirNames(new String[] { tmpDir.getPath() });
        conf.setMetadataServiceUri(zkUtil.getMetadataServiceUri()).setZkTimeout(5000);

        try {
            new TestBookieImpl(conf);
            fail("Should throw ConnectionLossException as ZKServer is not running!");
        } catch (BookieException.MetadataStoreException e) {
            // expected behaviour
        }
    }

    /**
     * Verify that if I try to start a bookie without zk initialized, it won't
     * prevent me from starting the bookie when zk is initialized.
     */
    @Test
    public void testStartBookieWithoutZKInitialized() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");
        final String zkRoot = "/ledgers2";

        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setMetadataServiceUri(zkUtil.getMetadataServiceUri(zkRoot))
            .setZkTimeout(5000);
        try {
            new TestBookieImpl(conf);
            fail("Should throw NoNodeException");
        } catch (Exception e) {
            // shouldn't be able to start
        }
        ServerConfiguration adminConf = new ServerConfiguration();
        adminConf.setMetadataServiceUri(zkUtil.getMetadataServiceUri(zkRoot));
        BookKeeperAdmin.format(adminConf, false, false);

        Bookie b = new TestBookieImpl(conf);
        b.shutdown();
    }

    /**
     * Check disk full. Expected to fail on start.
     */
    @Test
    public void testWithDiskFullReadOnlyDisabledOrForceGCAllowDisabled() throws Exception {
        File tmpDir = tmpDirs.createNew("DiskCheck", "test");
        long usableSpace = tmpDir.getUsableSpace();
        long totalSpace = tmpDir.getTotalSpace();
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setLedgerStorageClass(InterleavedLedgerStorage.class.getName())
                .setJournalDirName(tmpDir.getPath())
                .setLedgerDirNames(new String[] { tmpDir.getPath() })
                .setDiskCheckInterval(1000)
                .setDiskUsageThreshold((1.0f - ((float) usableSpace / (float) totalSpace)) * 0.999f)
                .setDiskUsageWarnThreshold(0.0f)
                .setMetadataServiceUri(metadataServiceUri)
                .setZkTimeout(5000);

        // if isForceGCAllowWhenNoSpace or readOnlyModeEnabled is not set and Bookie is
        // started when Disk is full, then it will fail to start with NoWritableLedgerDirException

        conf.setMinUsableSizeForEntryLogCreation(Long.MAX_VALUE)
            .setReadOnlyModeEnabled(false);
        try {
            new TestBookieImpl(conf);
            fail("NoWritableLedgerDirException expected");
        } catch (NoWritableLedgerDirException e) {
            // expected
        }

        conf.setMinUsableSizeForEntryLogCreation(Long.MIN_VALUE)
            .setReadOnlyModeEnabled(false);
        try {
            new TestBookieImpl(conf);
            fail("NoWritableLedgerDirException expected");
        } catch (NoWritableLedgerDirException e) {
            // expected
        }

        conf.setMinUsableSizeForEntryLogCreation(Long.MAX_VALUE)
            .setReadOnlyModeEnabled(true);
        Bookie bookie = null;
        try {
            // bookie is okay to start up when readonly mode is enabled because entry log file creation
            // is deferred.
            bookie = new TestBookieImpl(conf);
        } catch (NoWritableLedgerDirException e) {
            fail("NoWritableLedgerDirException unexpected");
        } finally {
            if (null != bookie) {
                bookie.shutdown();
            }
        }
    }

    /**
     * Check disk full. Expected to start as read-only.
     */
    @Test
    public void testWithDiskFullReadOnlyEnabledAndForceGCAllowAllowed() throws Exception {
        File tmpDir = tmpDirs.createNew("DiskCheck", "test");
        long usableSpace = tmpDir.getUsableSpace();
        long totalSpace = tmpDir.getTotalSpace();
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setJournalDirName(tmpDir.getPath())
                .setLedgerDirNames(new String[] { tmpDir.getPath() })
                .setDiskCheckInterval(1000)
                .setDiskUsageThreshold((1.0f - ((float) usableSpace / (float) totalSpace)) * 0.999f)
                .setDiskUsageWarnThreshold(0.0f)
                .setMetadataServiceUri(metadataServiceUri)
                .setZkTimeout(5000);

        // if isForceGCAllowWhenNoSpace and readOnlyModeEnabled are set, then Bookie should
        // start with readonlymode when Disk is full (assuming there is no need for creation of index file
        // while replaying the journal)
        conf.setReadOnlyModeEnabled(true)
            .setIsForceGCAllowWhenNoSpace(true);
        final Bookie bk = new TestBookieImpl(conf);
        bk.start();
        Thread.sleep((conf.getDiskCheckInterval() * 2) + 100);

        assertTrue(bk.isReadOnly());
        bk.shutdown();
    }

    @Test
    public void testStartUpRegisteredWithUncleanShutdownDetection() throws Exception {
        MockUncleanShutdownDetection uncleanShutdownDetection = new MockUncleanShutdownDetection();
        final ServerConfiguration conf = newServerConfiguration();
        BookieServer server = new MockBookieServer(conf, uncleanShutdownDetection);
        server.start();
        assertTrue(uncleanShutdownDetection.getStartRegistered());
        server.shutdown();
    }

    @Test
    public void testShutdownRegisteredWithUncleanShutdownDetection() throws Exception {
        MockUncleanShutdownDetection uncleanShutdownDetection = new MockUncleanShutdownDetection();
        final ServerConfiguration conf = newServerConfiguration();
        BookieServer server = new MockBookieServer(conf, uncleanShutdownDetection);
        server.start();
        server.shutdown();
        assertTrue(uncleanShutdownDetection.getShutdownRegistered());
    }

    class MockBookieServer extends BookieServer {
        ServerConfiguration conf;

        public MockBookieServer(ServerConfiguration conf) throws Exception {
            super(conf,
                  new MockBookieWithNoopShutdown(conf),
                  NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                  new MockUncleanShutdownDetection());
            this.conf = conf;
        }

        public MockBookieServer(ServerConfiguration conf,
                                MockUncleanShutdownDetection uncleanShutdownDetection) throws Exception {
            super(conf,
                    new MockBookieWithNoopShutdown(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    uncleanShutdownDetection);
            this.conf = conf;
        }
    }

    class MockBookieWithNoopShutdown extends TestBookieImpl {
        public MockBookieWithNoopShutdown(ServerConfiguration conf) throws Exception {
            super(conf);
        }

        // making Bookie Shutdown no-op. Ideally for this testcase we need to
        // kill bookie abruptly to simulate the scenario where bookie is killed
        // without execution of shutdownhook (and corresponding shutdown logic).
        // Since there is no easy way to simulate abrupt kill of Bookie we are
        // injecting noop Bookie Shutdown
        @Override
        synchronized int shutdown(int exitCode) {
            return exitCode;
        }
    }

    @Test
    public void testWithDiskFullAndAbilityToCreateNewIndexFile() throws Exception {
        File tmpDir = tmpDirs.createNew("DiskCheck", "test");

        final ServerConfiguration conf = newServerConfiguration()
            .setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setDiskCheckInterval(1000)
            .setLedgerStorageClass(SortedLedgerStorage.class.getName())
            .setAutoRecoveryDaemonEnabled(false)
            .setZkTimeout(5000);

        BookieServer server = new MockBookieServer(conf);
        server.start();
        ClientConfiguration clientConf = new ClientConfiguration();
        clientConf.setMetadataServiceUri(metadataServiceUri);
        BookKeeper bkClient = new BookKeeper(clientConf);
        LedgerHandle lh = bkClient.createLedger(1, 1, 1, DigestType.CRC32, "passwd".getBytes());
        long entryId = -1;
        long numOfEntries = 5;
        for (int i = 0; i < numOfEntries; i++) {
            entryId = lh.addEntry("data".getBytes());
        }
        assertTrue(entryId == (numOfEntries - 1), "EntryId of the recently added entry should be 0");
        // We want to simulate the scenario where Bookie is killed abruptly, so
        // SortedLedgerStorage's EntryMemTable and IndexInMemoryPageManager are
        // not flushed and hence when bookie is restarted it will replay the
        // journal. Since there is no easy way to kill the Bookie abruptly, we
        // are injecting no-op shutdown.
        server.shutdown();

        conf.setDiskUsageThreshold(0.001f)
                .setDiskUsageWarnThreshold(0.0f).setReadOnlyModeEnabled(true).setIsForceGCAllowWhenNoSpace(true)
                .setMinUsableSizeForIndexFileCreation(Long.MAX_VALUE);
        server = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());

        // Now we are trying to start the Bookie, which tries to replay the
        // Journal. While replaying the Journal it tries to create the IndexFile
        // for the ledger (whose entries are not flushed). but since we set
        // minUsableSizeForIndexFileCreation to very high value, it wouldn't. be
        // able to find any index dir when all discs are full
        assertThatThrownBy(server::start)
            .isInstanceOf(IOException.class);
        assertFalse(server.getBookie().isRunning(), "Bookie should be Shutdown");
        server.shutdown();

        // Here we are setting MinUsableSizeForIndexFileCreation to very low
        // value. So if index dirs are full then it will consider the dirs which
        // have atleast MinUsableSizeForIndexFileCreation usable space for the
        // creation of new Index file.
        conf.setMinUsableSizeForIndexFileCreation(1 * 1024);
        server = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());

        server.start();
        Thread.sleep((conf.getDiskCheckInterval() * 2) + 1000);
        assertTrue(server.getBookie().isRunning(), "Bookie should be up and running");
        assertTrue(server.getBookie().isReadOnly());
        server.shutdown();
        bkClient.close();
    }

    /**
     * Check disk error for file. Expected to throw DiskErrorException.
     */
    @Test
    public void testWithDiskError() throws Exception {
        File parent = tmpDirs.createNew("DiskCheck", "test");
        File child = File.createTempFile("DiskCheck", "test", parent);
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setJournalDirName(child.getPath())
                .setLedgerDirNames(new String[] { child.getPath() });
        conf.setMetadataServiceUri(metadataServiceUri)
            .setZkTimeout(5000);
        try {
            // LedgerDirsManager#init() is used in Bookie instantiation.
            // Simulating disk errors by directly calling #init
            LedgerDirsManager ldm = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                    new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()));
            LedgerDirsMonitor ledgerMonitor = new LedgerDirsMonitor(conf,
                    new DiskChecker(conf.getDiskUsageThreshold(), conf.getDiskUsageWarnThreshold()),
                    Collections.singletonList(ldm));
            ledgerMonitor.init();
            fail("should throw exception");
        } catch (Exception e) {
            // expected
        }
    }

    /**
     * if ALLOW_MULTIPLEDIRS_UNDER_SAME_DISKPARTITION is disabled then Bookie initialization
     * will fail if there are multiple ledger/index/journal dirs are in same partition/filesystem.
     */
    @Test
    public void testAllowDiskPartitionDuplicationDisabled() throws Exception {
        File tmpDir1 = tmpDirs.createNew("bookie", "test");
        File tmpDir2 = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = PortManager.nextFreePort();
        // multiple ledgerdirs in same diskpartition
        conf.setMetadataServiceUri(metadataServiceUri)
            .setZkTimeout(5000)
            .setBookiePort(port)
            .setJournalDirName(tmpDir1.getPath())
            .setLedgerDirNames(new String[] { tmpDir1.getPath(), tmpDir2.getPath() })
            .setIndexDirName(new String[] { tmpDir1.getPath() })
            .setAllowMultipleDirsUnderSameDiskPartition(false);
        BookieServer bs1 = null;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            fail("Bookkeeper should not have started since AllowMultipleDirsUnderSameDiskPartition is not enabled");
        } catch (DiskPartitionDuplicationException dpde) {
            // Expected
        } finally {
            if (bs1 != null) {
                bs1.shutdown();
            }
        }

        tmpDir1 = tmpDirs.createNew("bookie", "test");
        tmpDir2 = tmpDirs.createNew("bookie", "test");
        port = PortManager.nextFreePort();
        // multiple indexdirs in same diskpartition
        conf.setMetadataServiceUri(metadataServiceUri)
            .setZkTimeout(5000)
            .setBookiePort(port)
            .setJournalDirName(tmpDir1.getPath())
            .setLedgerDirNames(new String[] { tmpDir1.getPath() })
            .setIndexDirName(new String[] { tmpDir1.getPath(), tmpDir2.getPath() })
            .setAllowMultipleDirsUnderSameDiskPartition(false);
        bs1 = null;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            fail("Bookkeeper should not have started since AllowMultipleDirsUnderSameDiskPartition is not enabled");
        } catch (DiskPartitionDuplicationException dpde) {
            // Expected
        } finally {
            if (bs1 != null) {
                bs1.shutdown();
            }
        }

        tmpDir1 = tmpDirs.createNew("bookie", "test");
        tmpDir2 = tmpDirs.createNew("bookie", "test");
        port = PortManager.nextFreePort();
        // multiple journaldirs in same diskpartition
        conf.setMetadataServiceUri(metadataServiceUri)
            .setZkTimeout(5000)
            .setBookiePort(port)
            .setJournalDirsName(new String[] { tmpDir1.getPath(), tmpDir2.getPath() })
            .setLedgerDirNames(new String[] { tmpDir1.getPath() })
            .setIndexDirName(new String[] { tmpDir1.getPath()})
            .setAllowMultipleDirsUnderSameDiskPartition(false);
        bs1 = null;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            fail("Bookkeeper should not have started since AllowMultipleDirsUnderSameDiskPartition is not enabled");
        } catch (DiskPartitionDuplicationException dpde) {
            // Expected
        } finally {
            if (bs1 != null) {
                bs1.shutdown();
            }
        }
    }

    /**
     * if ALLOW_MULTIPLEDIRS_UNDER_SAME_DISKPARTITION is enabled then Bookie initialization
     * should succeed even if there are multiple ledger/index/journal dirs in the same diskpartition/filesystem.
     */
    @Test
    public void testAllowDiskPartitionDuplicationAllowed() throws Exception {
        File tmpDir1 = tmpDirs.createNew("bookie", "test");
        File tmpDir2 = tmpDirs.createNew("bookie", "test");
        File tmpDir3 = tmpDirs.createNew("bookie", "test");
        File tmpDir4 = tmpDirs.createNew("bookie", "test");
        File tmpDir5 = tmpDirs.createNew("bookie", "test");
        File tmpDir6 = tmpDirs.createNew("bookie", "test");

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        int port = 12555;
        conf.setMetadataServiceUri(metadataServiceUri)
            .setZkTimeout(5000)
            .setBookiePort(port)
            .setJournalDirsName(new String[] { tmpDir1.getPath(), tmpDir2.getPath() })
            .setLedgerDirNames(new String[] { tmpDir3.getPath(), tmpDir4.getPath() })
            .setIndexDirName(new String[] { tmpDir5.getPath(), tmpDir6.getPath() });
        conf.setAllowMultipleDirsUnderSameDiskPartition(true);
        BookieServer bs1 = null;
        try {
            bs1 = new BookieServer(
                    conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());

        } catch (DiskPartitionDuplicationException dpde) {
            fail("Bookkeeper should have started since AllowMultipleDirsUnderSameDiskPartition is enabled");
        } finally {
            if (bs1 != null) {
                bs1.shutdown();
            }
        }
    }

    private ZooKeeperClient createNewZKClient() throws Exception {
        // create a zookeeper client
        if (LOG.isDebugEnabled()) {
            LOG.debug("Instantiate ZK Client");
        }
        return ZooKeeperClient.newBuilder()
                .connectString(zkUtil.getZooKeeperConnectString())
                .build();
    }

    /**
     * Check bookie status should be able to persist on disk and retrieve when restart the bookie.
     */
    @Test
    @Timeout(10)
    public void testPersistBookieStatus() throws Exception {
        // enable persistent bookie status
        File tmpDir = tmpDirs.createNew("bookie", "test");
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setReadOnlyModeEnabled(true)
            .setPersistBookieStatusEnabled(true)
            .setMetadataServiceUri(metadataServiceUri);
        BookieServer bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        Bookie bookie = bookieServer.getBookie();
        assertFalse(bookie.isReadOnly());
        // transition to readonly mode, bookie status should be persisted in ledger disks
        bookie.getStateManager().transitionToReadOnlyMode().get();
        assertTrue(bookie.isReadOnly());

        // restart bookie should start in read only mode
        bookieServer.shutdown();
        bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        bookie = bookieServer.getBookie();
        assertTrue(bookie.isReadOnly());
        // transition to writable mode
        bookie.getStateManager().transitionToWritableMode().get();
        // restart bookie should start in writable mode
        bookieServer.shutdown();
        bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        bookie = bookieServer.getBookie();
        assertFalse(bookie.isReadOnly());
        bookieServer.shutdown();
    }

    /**
     * Check when we start a ReadOnlyBookie, we should ignore bookie status.
     */
    @Test
    @Timeout(10)
    public void testReadOnlyBookieShouldIgnoreBookieStatus() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(tmpDir.getPath())
            .setLedgerDirNames(new String[] { tmpDir.getPath() })
            .setReadOnlyModeEnabled(true)
            .setPersistBookieStatusEnabled(true)
            .setMetadataServiceUri(metadataServiceUri);
        // start new bookie
        BookieServer bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        Bookie bookie = bookieServer.getBookie();
        // persist bookie status
        bookie.getStateManager().transitionToReadOnlyMode().get();
        bookie.getStateManager().transitionToWritableMode().get();
        assertFalse(bookie.isReadOnly());
        bookieServer.shutdown();
        // start read only bookie
        final ServerConfiguration readOnlyConf = TestBKConfiguration.newServerConfiguration();
        readOnlyConf.loadConf(conf);
        readOnlyConf.setForceReadOnlyBookie(true);

        bookieServer = new BookieServer(
                readOnlyConf,
                TestBookieImpl.buildReadOnly(readOnlyConf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());

        bookieServer.start();
        bookie = bookieServer.getBookie();
        assertTrue(bookie.isReadOnly());
        // transition to writable should fail
        bookie.getStateManager().transitionToWritableMode().get();
        assertTrue(bookie.isReadOnly());
        bookieServer.shutdown();
    }

    /**
     * Check that if there's multiple bookie status copies, as long as not all of them are corrupted,
     * the bookie status should be retrievable.
     */
    @Test
    @Timeout(10)
    public void testRetrieveBookieStatusWhenStatusFileIsCorrupted() throws Exception {
        File[] tmpLedgerDirs = new File[3];
        String[] filePath = new String[tmpLedgerDirs.length];
        for (int i = 0; i < tmpLedgerDirs.length; i++) {
            tmpLedgerDirs[i] = tmpDirs.createNew("bookie", "test" + i);
            filePath[i] = tmpLedgerDirs[i].getPath();
        }
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(filePath[0])
            .setLedgerDirNames(filePath)
            .setReadOnlyModeEnabled(true)
            .setPersistBookieStatusEnabled(true)
            .setMetadataServiceUri(metadataServiceUri);
        // start a new bookie
        BookieServer bookieServer1 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer1.start();
        // transition in to read only and persist the status on disk
        Bookie bookie1 = (BookieImpl) bookieServer1.getBookie();
        assertFalse(bookie1.isReadOnly());
        bookie1.getStateManager().transitionToReadOnlyMode().get();
        assertTrue(bookie1.isReadOnly());
        // corrupt status file
        List<File> ledgerDirs = ((BookieImpl) bookie1).getLedgerDirsManager().getAllLedgerDirs();
        corruptFile(new File(ledgerDirs.get(0), BOOKIE_STATUS_FILENAME));
        corruptFile(new File(ledgerDirs.get(1), BOOKIE_STATUS_FILENAME));
        // restart the bookie should be in read only mode
        bookieServer1.shutdown();
        BookieServer bookieServer2 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer2.start();
        BookieImpl bookie2 = (BookieImpl) bookieServer2.getBookie();
        assertTrue(bookie2.isReadOnly());
        // After a disk check, the bookie should switch to writable mode because the disk usage is fine.
        bookie2.dirsMonitor.check();
        Awaitility.await().untilAsserted(() -> {
            assertFalse(bookie2.isReadOnly());
        });
        bookieServer2.shutdown();
    }


    private void setBookieToReadOnly(Bookie bookie, boolean readOnly) throws Exception {
        BookieStateReadOnlyService.ReadOnlyState state = new BookieStateReadOnlyService.ReadOnlyState();
        state.setReadOnly(readOnly);
        HttpServiceRequest request = new HttpServiceRequest(JsonUtil.toJson(state), HttpServer.Method.PUT, null);
        BookieStateReadOnlyService service = new BookieStateReadOnlyService(bookie);
        HttpServiceResponse response1 = service.handle(request);
        assertEquals(HttpServer.StatusCode.OK.getValue(), response1.getStatusCode());
    }

    /**
     * Verify: once the state is manually modified to read-only by Admin API, it should not be changed to writable
     * by the monitor task.
     * But it can be changed to read-only by monitor task if it was manually set to writable by Admin API.
     */
    @Test
    @Timeout(30)
    public void testRetrieveBookieStatusAdminModifiedWhenStatusFileIsCorrupted() throws Exception {
        File[] tmpLedgerDirs = new File[3];
        String[] filePath = new String[tmpLedgerDirs.length];
        for (int i = 0; i < tmpLedgerDirs.length; i++) {
            tmpLedgerDirs[i] = tmpDirs.createNew("bookie", "test" + i);
            filePath[i] = tmpLedgerDirs[i].getPath();
        }
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(filePath[0])
            .setLedgerDirNames(filePath)
            .setReadOnlyModeEnabled(true)
            .setPersistBookieStatusEnabled(true)
            .setMetadataServiceUri(metadataServiceUri);
        // start a new bookie
        BookieServer bookieServer1 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer1.start();
        // transition in to read only and persist the status on disk
        Bookie bookie1 = (BookieImpl) bookieServer1.getBookie();
        assertFalse(bookie1.isReadOnly());
        setBookieToReadOnly(bookie1, true);
        assertTrue(bookie1.isReadOnly());
        // corrupt status file
        List<File> ledgerDirs = ((BookieImpl) bookie1).getLedgerDirsManager().getAllLedgerDirs();
        corruptFile(new File(ledgerDirs.get(0), BOOKIE_STATUS_FILENAME));
        corruptFile(new File(ledgerDirs.get(1), BOOKIE_STATUS_FILENAME));
        // restart the bookie should be in read only mode
        bookieServer1.shutdown();
        BookieServer bookieServer2 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer2.start();
        BookieImpl bookie2 = (BookieImpl) bookieServer2.getBookie();
        assertTrue(bookie2.isReadOnly());
        // After a disk check, the bookie should not switch to writable mode because the state was set to read-only
        // by admin api manually.
        bookie2.dirsMonitor.check();
        Thread.sleep(2000);
        Awaitility.await().untilAsserted(() -> {
            assertTrue(bookie2.isReadOnly());
        });
        // We can use Admin Api to change the state back to writable.
        setBookieToReadOnly(bookie2, false);
        assertFalse(bookie2.isReadOnly());
        // The state can be changed to read-only by monitor task if it was manually set to writable by Admin API.
        bookie2.getStateManager().transitionToReadOnlyMode().get();
        assertTrue(bookie2.isReadOnly());
        bookieServer2.shutdown();
    }

    /**
     * Verify: the newest version can read the old version payload of persisted bookie status.
     * old payload: "1,READ_ONLY,1752809349613"
     * new payload: "1,READ_ONLY,1752809349613,false"
     */
    @Test
    @Timeout(30)
    public void testPersistBookieStatusCompatibility() throws Exception {
        File[] tmpLedgerDirs = new File[1];
        String[] filePath = new String[1];
        tmpLedgerDirs[0] = tmpDirs.createNew("bookie", "test");
        filePath[0] = tmpLedgerDirs[0].getPath();
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(filePath[0])
                .setLedgerDirNames(filePath)
                .setReadOnlyModeEnabled(true)
                .setPersistBookieStatusEnabled(true)
                .setMetadataServiceUri(metadataServiceUri);
        // start a new bookie
        BookieServer bookieServer1 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer1.start();
        Bookie bookie1 = (BookieImpl) bookieServer1.getBookie();
        // restart the bookie should be in read only mode
        bookieServer1.shutdown();
        // Rewrite file to the old version payload.
        List<File> ledgerDirs = ((BookieImpl) bookie1).getLedgerDirsManager().getAllLedgerDirs();
        FileUtils.writeStringToFile(new File(ledgerDirs.get(0), BOOKIE_STATUS_FILENAME),
                "1,READ_ONLY,1752809349613");
        BookieServer bookieServer2 = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer2.start();
        BookieImpl bookie2 = (BookieImpl) bookieServer2.getBookie();
        assertTrue(bookie2.isReadOnly());
        // After a disk check, the bookie should not switch to writable mode because the state was set to read-only
        // by admin api manually(the default value of previous version is true).
        bookie2.dirsMonitor.check();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(bookie2.isReadOnly());
        });
        bookieServer2.shutdown();
    }

    /**
     * Check if the bookie would read the latest status if the status files are not consistent.
     * @throws Exception
     */
    @Test
    @Timeout(10)
    public void testReadLatestBookieStatus() throws Exception {
        File[] tmpLedgerDirs = new File[3];
        String[] filePath = new String[tmpLedgerDirs.length];
        for (int i = 0; i < tmpLedgerDirs.length; i++) {
            tmpLedgerDirs[i] = tmpDirs.createNew("bookie", "test" + i);
            filePath[i] = tmpLedgerDirs[i].getPath();
        }
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setJournalDirName(filePath[0])
            .setLedgerDirNames(filePath)
            .setReadOnlyModeEnabled(true)
            .setPersistBookieStatusEnabled(true)
            .setMetadataServiceUri(metadataServiceUri);
        // start a new bookie
        BookieServer bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        // transition in to read only and persist the status on disk
        Bookie bookie = (BookieImpl) bookieServer.getBookie();
        assertFalse(bookie.isReadOnly());
        bookie.getStateManager().transitionToReadOnlyMode().get();
        assertTrue(bookie.isReadOnly());
        // Manually update a status file, so it becomes the latest
        Thread.sleep(1);
        BookieStatus status = new BookieStatus();
        List<File> dirs = new ArrayList<File>();
        dirs.add(((BookieImpl) bookie).getLedgerDirsManager().getAllLedgerDirs().get(0));
        status.writeToDirectories(dirs);
        // restart the bookie should start in writable state
        bookieServer.shutdown();
        bookieServer = new BookieServer(
                conf, new TestBookieImpl(conf),
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                new MockUncleanShutdownDetection());
        bookieServer.start();
        bookie = bookieServer.getBookie();
        assertFalse(bookie.isReadOnly());
        bookieServer.shutdown();
    }

    private void corruptFile(File file) throws IOException {
        FileOutputStream fos = new FileOutputStream(file);
        BufferedWriter bw = null;
        try {
            bw = new BufferedWriter(new OutputStreamWriter(fos, UTF_8));
            byte[] bytes = new byte[64];
            new Random().nextBytes(bytes);
            bw.write(new String(bytes));
        } finally {
            if (bw != null) {
                bw.close();
            }
            fos.close();
        }
    }

    @Test
    public void testIOVertexHTTPServerEndpointForBookieWithPrometheusProvider() throws Exception {
        File tmpDir = tmpDirs.createNew("bookie", "test");

        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setJournalDirName(tmpDir.getPath()).setLedgerDirNames(new String[] { tmpDir.getPath() })
                .setBookiePort(PortManager.nextFreePort()).setMetadataServiceUri(metadataServiceUri)
                .setListeningInterface(null);

        /*
         * enable io.vertx http server
         */
        int nextFreePort = PortManager.nextFreePort();
        conf.setStatsProviderClass(PrometheusMetricsProvider.class);
        conf.setHttpServerEnabled(true);
        conf.setProperty(HttpServerLoader.HTTP_SERVER_CLASS, "org.apache.bookkeeper.http.vertx.VertxHttpServer");
        conf.setHttpServerPort(nextFreePort);

        // 1. building the component stack:
        LifecycleComponent server = Main.buildBookieServer(new BookieConfiguration(conf));
        // 2. start the server
        CompletableFuture<Void> stackComponentFuture = ComponentStarter.startComponent(server);
        while (server.lifecycleState() != Lifecycle.State.STARTED) {
            Thread.sleep(100);
        }

        // Now, hit the rest endpoint for metrics
        URL url = new URL("http://localhost:" + nextFreePort + HttpRouter.METRICS);
        URLConnection urlc = url.openConnection();
        BufferedReader in = new BufferedReader(new InputStreamReader(urlc.getInputStream()));
        String inputLine;
        StringBuilder metricsStringBuilder = new StringBuilder();
        while ((inputLine = in.readLine()) != null) {
            metricsStringBuilder.append(inputLine);
        }
        in.close();
        String metrics = metricsStringBuilder.toString();
        // do primitive checks if metrics string contains some stats
        assertTrue(metrics.contains(BookKeeperServerStats.BOOKIE_ADD_ENTRY), "Metrics should contain basic counters");

        // Now, hit the rest endpoint for configs
        url = new URL("http://localhost:" + nextFreePort + HttpRouter.SERVER_CONFIG);
        @SuppressWarnings("unchecked")
        Map<String, Object> configMap = om.readValue(url, Map.class);
        if (configMap.isEmpty() || !configMap.containsKey("bookiePort")) {
            fail("Failed to map configurations to valid JSON entries.");
        }
        stackComponentFuture.cancel(true);
    }

    @Test
    public void testIOVertexHTTPServerEndpointForARWithPrometheusProvider() throws Exception {
        final ServerConfiguration conf = TestBKConfiguration.newServerConfiguration()
                .setMetadataServiceUri(metadataServiceUri).setListeningInterface(null);

        /*
         * enable io.vertx http server
         */
        int nextFreePort = PortManager.nextFreePort();
        conf.setStatsProviderClass(PrometheusMetricsProvider.class);
        conf.setHttpServerEnabled(true);
        conf.setProperty(HttpServerLoader.HTTP_SERVER_CLASS, "org.apache.bookkeeper.http.vertx.VertxHttpServer");
        conf.setHttpServerPort(nextFreePort);

        // 1. building the component stack:
        LifecycleComponent server = AutoRecoveryMain.buildAutoRecoveryServer(new BookieConfiguration(conf));
        // 2. start the server
        CompletableFuture<Void> stackComponentFuture = ComponentStarter.startComponent(server);
        while (server.lifecycleState() != Lifecycle.State.STARTED) {
            Thread.sleep(100);
        }

        // Now, hit the rest endpoint for metrics
        URL url = new URL("http://localhost:" + nextFreePort + HttpRouter.METRICS);
        URLConnection urlc = url.openConnection();
        BufferedReader in = new BufferedReader(new InputStreamReader(urlc.getInputStream()));
        String inputLine;
        StringBuilder metricsStringBuilder = new StringBuilder();
        while ((inputLine = in.readLine()) != null) {
            metricsStringBuilder.append(inputLine);
        }
        in.close();
        String metrics = metricsStringBuilder.toString();
        // do primitive checks if metrics string contains some stats
        assertTrue(metrics.contains(ReplicationStats.NUM_FULL_OR_PARTIAL_LEDGERS_REPLICATED),
                "Metrics should contain basic counters");
        assertTrue(metrics.contains(BookKeeperClientStats.CREATE_OP),
                "Metrics should contain basic counters from BookKeeper client");

        // Now, hit the rest endpoint for configs
        url = new URL("http://localhost:" + nextFreePort + HttpRouter.SERVER_CONFIG);
        @SuppressWarnings("unchecked")
        Map<String, Object> configMap = om.readValue(url, Map.class);
        if (configMap.isEmpty() || !configMap.containsKey("metadataServiceUri")) {
            fail("Failed to map configurations to valid JSON entries.");
        }
        stackComponentFuture.cancel(true);
    }

    /**
     * Test that verifies if a bookie can't come up without its cookie in metadata store.
     * @throws Exception
     */
    @Test
    public void testBookieConnectAfterCookieDelete() throws BookieException.UpgradeException {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(zkUtil.getMetadataServiceUri());

        try {
            runFunctionWithRegistrationManager(conf, rm -> {
                try {
                    bookieConnectAfterCookieDeleteWorker(conf, rm);
                } catch (Exception e) {
                    fail("Test failed to run: " + e.getMessage());
                }
                return null;
            });
        } catch (MetadataException | ExecutionException e) {
            throw new BookieException.UpgradeException(e);
        }
    }

    private void bookieConnectAfterCookieDeleteWorker(ServerConfiguration conf, RegistrationManager rm)
            throws Exception {

        File tmpLedgerDir = tmpDirs.createNew("BootupTest", "test");
        File tmpJournalDir = tmpDirs.createNew("BootupTest", "test");
        Integer numOfJournalDirs = 2;

        String[] journalDirs = new String[numOfJournalDirs];
        for (int i = 0; i < numOfJournalDirs; i++) {
            journalDirs[i] = tmpJournalDir.getAbsolutePath() + "/journal-" + i;
        }

        conf.setJournalDirsName(journalDirs);
        conf.setLedgerDirNames(new String[] { tmpLedgerDir.getPath() });

        LifecycleComponent server = Main.buildBookieServer(new BookieConfiguration(conf));
        server.start();

        final BookieId bookieAddress = BookieImpl.getBookieId(conf);

        // Read cookie from registration manager
        Versioned<Cookie> rmCookie = Cookie.readFromRegistrationManager(rm, bookieAddress);

        // Shutdown bookie
        server.stop();

        // Remove cookie from registration manager
        rmCookie.getValue().deleteFromRegistrationManager(rm, conf, rmCookie.getVersion());

        try {
            Main.buildBookieServer(new BookieConfiguration(conf));
            fail("Bookie should not have been buildable. Cookie no present in metadata store.");
        } catch (Exception e) {
            LOG.info("As expected Bookie fails to be built without a cookie in metadata store.");
        }
    }

    @Test
    public void testInvalidServiceMetadataURI() throws Exception {
       testInvalidServiceMetadataURICase("zk+null:///ledgers"); // no hostname
       testInvalidServiceMetadataURICase("zk+null://ledgers");
       testInvalidServiceMetadataURICase("zk+null:ledgers");
        {
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            conf.setMetadataServiceUri("//ledgers");
            try {
                new BookieServer(conf, new TestBookieImpl(conf),
                        NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                        new MockUncleanShutdownDetection());
                fail("Bookie metadata initialization must fail with metadata service uri: //ledgers");
            } catch (NullPointerException e) {
                assertTrue(e.getMessage().contains("Invalid metadata service uri : //ledgers"));
            }
        }

        {
            ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
            conf.setMetadataServiceUri("");
            try {
                new BookieServer(conf, new TestBookieImpl(conf),
                        NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                        new MockUncleanShutdownDetection());
                fail("Bookie metadata initialization must fail with empty metadata service uri");
            } catch (NullPointerException e) {
                assertTrue(e.getMessage().contains("Invalid metadata service uri :"));
            }
        }
    }

    private void testInvalidServiceMetadataURICase(String uri) throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(uri);
        try {
            new BookieServer(conf, new TestBookieImpl(conf),
                    NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT,
                    new MockUncleanShutdownDetection());
            fail("Bookie metadata initialization must fail with an invalid metadata service uri: " + uri);
        } catch (MetadataStoreException e) {
            // ok
        }
    }

    @Test
    public void testBookieIdSetting() throws Exception {
        String customBookieId = "customId";
        // If BookieID is set, it takes precedence over network info.
        final ServerConfiguration conf = newServerConfiguration().setBookieId(customBookieId);
        BookieServer server = new MockBookieServer(conf);
        server.start();
        assertEquals(customBookieId, server.getBookieId().toString());
        server.shutdown();
    }

    @Test
    public void testBookieIdChange() throws Exception {
        // By default, network info is set as Bookie Id and it is stored in the Cookie.
        final ServerConfiguration conf = newServerConfiguration();
        LifecycleComponent server = Main.buildBookieServer(new BookieConfiguration(conf));
        server.start();
        server.stop();

        // If BookieID is set, it takes precedence over network info. Because of that, the new Bookie start
        // should fail with an InvalidCookieException, as now the custom BookieID takes precedence.
        String customBookieId = "customId";
        conf.setBookieId(customBookieId);
        try {
            Main.buildBookieServer(new BookieConfiguration(conf));
        } catch (BookieException.InvalidCookieException e) {
            // This is the expected case, as the customBookieId prevails over the default one.
        } catch (Exception e) {
            // Unexpected exception, failing.
            fail();
        }
    }
}

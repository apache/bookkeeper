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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.bookie.storage.ldb.FailOnFlushDbLedgerStorage;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.apache.bookkeeper.meta.MetadataBookieDriver;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.proto.checksum.DigestManager;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.apache.bookkeeper.util.ByteBufList;
import org.apache.bookkeeper.util.PortManager;
import org.awaitility.Awaitility;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BookieImplTest extends BookKeeperClusterTestCase {
    private static final Logger log = LoggerFactory.getLogger(BookieImplTest.class);

    private static final int bookiePort = PortManager.nextFreePort();

    private static final int ADD = 0;
    private static final int RECOVERY_ADD = 1;

    public BookieImplTest() {
        super(0);
    }

    @Test
    public void testWriteLac() throws Exception {
        final String metadataServiceUri = zkUtil.getMetadataServiceUri();
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri);

        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);
        RegistrationManager rm = metadataDriver.createRegistrationManager();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf)
                .withMetadataDriver(metadataDriver).withRegistrationManager(rm).build();
        BookieImpl b = new TestBookieImpl(resources);
        b.start();

        final BookieImpl spyBookie = spy(b);

        final long ledgerId = 10;
        final long lac = 23;

        DigestManager digestManager = DigestManager.instantiate(ledgerId, "".getBytes(StandardCharsets.UTF_8),
                BookKeeper.DigestType.toProtoDigestType(BookKeeper.DigestType.CRC32), UnpooledByteBufAllocator.DEFAULT,
                baseClientConf.getUseV2WireProtocol());

        final ByteBufList toSend = digestManager.computeDigestAndPackageForSendingLac(lac);
        ByteBuffer body = ByteBuffer.wrap(toSend.array(), toSend.arrayOffset(), toSend.readableBytes())
                .asReadOnlyBuffer();

        final ByteBuf lacToAdd = Unpooled.wrappedBuffer(body);
        final byte[] masterKey = "masterKey".getBytes(StandardCharsets.UTF_8);

        final ByteBuf explicitLACEntry = b.createExplicitLACEntry(ledgerId, lacToAdd);
        lacToAdd.resetReaderIndex();

        doReturn(explicitLACEntry)
                .when(spyBookie)
                .createExplicitLACEntry(eq(ledgerId), eq(lacToAdd));

        AtomicBoolean complete = new AtomicBoolean(false);
        final BookkeeperInternalCallbacks.WriteCallback writeCallback =
                new BookkeeperInternalCallbacks.WriteCallback() {
                    @Override
                    public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                        complete.set(true);
                    }
                };

        spyBookie.setExplicitLac(lacToAdd, writeCallback, null, masterKey);

        Awaitility.await().untilAsserted(() -> assertTrue(complete.get()));

        assertEquals(0, lacToAdd.refCnt());
        assertEquals(0, explicitLACEntry.refCnt());

        b.shutdown();

    }

    @Test
    public void testAddEntry() throws Exception {
        mockAddEntryReleased(ADD);
    }

    @Test
    public void testRecoveryAddEntry() throws Exception {
        mockAddEntryReleased(RECOVERY_ADD);
    }

    @Test
    public void testBackgroundEntryLogFlushFailureShutsDownBookie() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        conf.setLedgerStorageClass(FailOnFlushDbLedgerStorage.class.getName());
        conf.setJournalWriteData(false);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 1);
        conf.setProperty("dbStorage_maxThrottleTimeMs", 1000);
        FailOnFlushDbLedgerStorage.resetFailure();

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        BookieImpl bookie = new TestBookieImpl(resources) {
            @Override
            int shutdown(int exitCode) {
                if (exitCode == ExitCode.BOOKIE_EXCEPTION) {
                    FailOnFlushDbLedgerStorage.resetFailure();
                }
                int result = super.shutdown(exitCode);
                if (exitCode == ExitCode.BOOKIE_EXCEPTION) {
                    shutdownLatch.countDown();
                }
                return result;
            }
        };

        try {
            bookie.start();
            FailOnFlushDbLedgerStorage.injectFailureOnNextFlush();
            writeUntilCacheFlushIsTriggered(bookie, 10L, "masterKey".getBytes(StandardCharsets.UTF_8));

            assertTrue("Entry log flush failure should shut down the bookie",
                    shutdownLatch.await(10, TimeUnit.SECONDS));
        } finally {
            FailOnFlushDbLedgerStorage.resetFailure();
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testStartupEntryLogFlushFailureStopsBookieBeforeRunning() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        conf.setLedgerStorageClass(FailOnFlushDbLedgerStorage.class.getName());
        conf.setJournalWriteData(false);
        FailOnFlushDbLedgerStorage.resetFailure();

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        BookieImpl bookie = new TestBookieImpl(resources) {
            @Override
            int shutdown(int exitCode) {
                if (exitCode == ExitCode.BOOKIE_EXCEPTION) {
                    FailOnFlushDbLedgerStorage.resetFailure();
                }
                int result = super.shutdown(exitCode);
                if (exitCode == ExitCode.BOOKIE_EXCEPTION) {
                    shutdownLatch.countDown();
                }
                return result;
            }
        };

        try {
            FailOnFlushDbLedgerStorage.injectFailureOnNextFlush();
            bookie.start();

            assertTrue("Startup entry log flush failure should shut down the bookie",
                    shutdownLatch.await(10, TimeUnit.SECONDS));
            assertFalse("Bookie should not keep running after startup entry log flush failure", bookie.isRunning());
        } finally {
            FailOnFlushDbLedgerStorage.resetFailure();
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testFatalErrorDuringStartupDefersShutdown() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        CountDownLatch shutdownEntered = new CountDownLatch(1);
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        AtomicInteger shutdownExitCode = new AtomicInteger(ExitCode.OK);
        BookieImpl bookie = new TestBookieImpl(resources) {
            @Override
            int shutdown(int exitCode) {
                shutdownEntered.countDown();
                shutdownExitCode.set(exitCode);
                int result = super.shutdown(exitCode);
                shutdownLatch.countDown();
                return result;
            }
        };

        try {
            Field startupInProgress = BookieImpl.class.getDeclaredField("startupInProgress");
            startupInProgress.setAccessible(true);
            ((AtomicBoolean) startupInProgress.get(bookie)).set(true);

            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            // A later trigger must not overwrite the first requested exit code.
            bookie.triggerBookieShutdown(ExitCode.OK);
            assertFalse("shutdown must not run while startup is in progress",
                    shutdownEntered.await(200, TimeUnit.MILLISECONDS));

            // start() observes the deferred request and hands it off from its finally block.
            bookie.start();
            assertTrue("deferred shutdown should run when startup completes",
                    shutdownLatch.await(10, TimeUnit.SECONDS));
            assertEquals(ExitCode.BOOKIE_EXCEPTION, shutdownExitCode.get());
        } finally {
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testDeferredShutdownDoesNotBlockStart() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        CountDownLatch shutdownEntered = new CountDownLatch(1);
        CountDownLatch releaseShutdown = new CountDownLatch(1);
        CountDownLatch shutdownDone = new CountDownLatch(1);
        AtomicInteger shutdownExitCode = new AtomicInteger(ExitCode.OK);
        BookieImpl bookie = new TestBookieImpl(resources) {
            @Override
            int shutdown(int exitCode) {
                shutdownExitCode.set(exitCode);
                shutdownEntered.countDown();
                try {
                    releaseShutdown.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                int result = super.shutdown(exitCode);
                shutdownDone.countDown();
                return result;
            }
        };
        Thread startThread = new Thread(bookie::start, "bookie-start");

        try {
            Field startupInProgress = BookieImpl.class.getDeclaredField("startupInProgress");
            startupInProgress.setAccessible(true);
            ((AtomicBoolean) startupInProgress.get(bookie)).set(true);

            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            startThread.start();

            assertTrue("deferred shutdown should begin after startup",
                    shutdownEntered.await(10, TimeUnit.SECONDS));
            startThread.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse("start() must not block on the deferred shutdown", startThread.isAlive());
            assertFalse("bookie must not report running while shutdown is in progress", bookie.isRunning());
            assertEquals("bookie must expose the deferred exit code",
                    ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());

            releaseShutdown.countDown();
            assertTrue("shutdown should complete after release",
                    shutdownDone.await(10, TimeUnit.SECONDS));
            assertEquals(ExitCode.BOOKIE_EXCEPTION, shutdownExitCode.get());
        } finally {
            releaseShutdown.countDown();
            startThread.join(TimeUnit.SECONDS.toMillis(10));
            shutdownDone.await(10, TimeUnit.SECONDS);
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testDeferredRequestMarksRunningBookieUnavailable() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        TestBookieImpl bookie = new TestBookieImpl(resources);
        Field startupInProgress = BookieImpl.class.getDeclaredField("startupInProgress");
        startupInProgress.setAccessible(true);
        AtomicBoolean inProgress = (AtomicBoolean) startupInProgress.get(bookie);

        try {
            bookie.start();
            assertTrue("bookie should be running after start", bookie.isRunning());

            // Simulate a trigger that lands while startup is still winding down. The request is
            // deferred, so the state manager has not been closed yet.
            inProgress.set(true);
            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);

            assertFalse("a pending shutdown request must make the bookie unavailable",
                    bookie.isRunning());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
        } finally {
            inProgress.set(false);
            bookie.shutdown(ExitCode.BOOKIE_EXCEPTION);
        }
    }

    @Test
    public void testFatalErrorDuringRealStartupDefersShutdown() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf).build();
        CountDownLatch replayStarted = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CountDownLatch shutdownEntered = new CountDownLatch(1);
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        AtomicInteger shutdownExitCode = new AtomicInteger(ExitCode.OK);
        BookieImpl bookie = new TestBookieImpl(resources) {
            @Override
            void readJournal() throws IOException, BookieException {
                replayStarted.countDown();
                try {
                    releaseReplay.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }

            @Override
            int shutdown(int exitCode) {
                shutdownEntered.countDown();
                shutdownExitCode.set(exitCode);
                int result = super.shutdown(exitCode);
                shutdownLatch.countDown();
                return result;
            }
        };
        Thread startThread = new Thread(bookie::start, "bookie-start");

        try {
            startThread.start();
            assertTrue("journal replay should start", replayStarted.await(10, TimeUnit.SECONDS));

            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            assertFalse("shutdown must not enter while startup is still running",
                    shutdownEntered.await(200, TimeUnit.MILLISECONDS));

            releaseReplay.countDown();
            assertTrue("deferred shutdown should run after startup aborts",
                    shutdownLatch.await(10, TimeUnit.SECONDS));
            startThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse("start thread did not finish", startThread.isAlive());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, shutdownExitCode.get());
        } finally {
            releaseReplay.countDown();
            startThread.join(TimeUnit.SECONDS.toMillis(10));
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    public void mockAddEntryReleased(int flag) throws Exception {
        final String metadataServiceUri = zkUtil.getMetadataServiceUri();
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri);

        MetadataBookieDriver metadataDriver = BookieResources.createMetadataDriver(
                conf, NullStatsLogger.INSTANCE);
        RegistrationManager rm = metadataDriver.createRegistrationManager();
        TestBookieImpl.Resources resources = new TestBookieImpl.ResourceBuilder(conf)
                .withMetadataDriver(metadataDriver).withRegistrationManager(rm).build();
        BookieImpl b = new TestBookieImpl(resources);
        b.start();

        final BookieImpl spyBookie = spy(b);

        final long ledgerId = 10;

        final byte[] masterKey = "masterKey".getBytes(StandardCharsets.UTF_8);

        final ByteBuf masterKeyEntry = b.createMasterKeyEntry(ledgerId, masterKey);

        doReturn(masterKeyEntry)
                .when(spyBookie)
                .createMasterKeyEntry(eq(ledgerId), eq(masterKey));

        final ByteBuf entry = generateEntry(ledgerId, 0);

        AtomicBoolean complete = new AtomicBoolean(false);
        final BookkeeperInternalCallbacks.WriteCallback writeCallback =
                new BookkeeperInternalCallbacks.WriteCallback() {
                    @Override
                    public void writeComplete(int rc, long ledgerId, long entryId, BookieId addr, Object ctx) {
                        complete.set(true);
                    }
                };

        switch (flag) {
            case ADD:
                spyBookie.addEntry(entry, false, writeCallback, null, masterKey);
                break;
            case RECOVERY_ADD:
                spyBookie.recoveryAddEntry(entry, writeCallback, null, masterKey);
                break;
            default:
                throw new IllegalArgumentException("Only support ADD and RECOVERY_ADD flag.");
        }

        Awaitility.await().untilAsserted(() -> assertTrue(complete.get()));

        assertEquals(0, entry.refCnt());
        assertEquals(0, masterKeyEntry.refCnt());

        b.shutdown();

    }

    private ByteBuf generateEntry(long ledger, long entry) {
        byte[] data = ("ledger-" + ledger + "-" + entry).getBytes();
        ByteBuf bb = Unpooled.buffer(8 + 8 + data.length);
        bb.writeLong(ledger);
        bb.writeLong(entry);
        bb.writeBytes(data);
        return bb;
    }

    private void writeUntilCacheFlushIsTriggered(BookieImpl bookie, long ledgerId, byte[] masterKey)
            throws Exception {
        for (int i = 0; i < 20; i++) {
            if (!bookie.isRunning()) {
                // The injected flush failure may already have requested shutdown; writing into
                // a storage that is closing would race the write-cache release.
                return;
            }
            try {
                bookie.addEntry(generateLargeEntry(ledgerId, i), false,
                        (rc, lid, eid, addr, ctx) -> { }, null, masterKey);
            } catch (BookieException.OperationRejectedException e) {
                return;
            }
        }
    }

    private ByteBuf generateLargeEntry(long ledger, long entry) {
        ByteBuf bb = Unpooled.buffer(100 * 1024 + 3 * Long.BYTES);
        bb.writeLong(ledger);
        bb.writeLong(entry);
        bb.writeLong(entry - 1);
        bb.writeZero(100 * 1024);
        return bb;
    }

}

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.bookie.storage.ldb.FailOnFlushDbLedgerStorage;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.discover.BookieServiceInfo;
import org.apache.bookkeeper.discover.RegistrationManager;
import org.apache.bookkeeper.meta.MetadataBookieDriver;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.proto.checksum.DigestManager;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.apache.bookkeeper.util.ByteBufList;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.bookkeeper.util.PortManager;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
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

            assertTrue(shutdownLatch.await(10, TimeUnit.SECONDS),
                    "Entry log flush failure should shut down the bookie");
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

            assertTrue(shutdownLatch.await(10, TimeUnit.SECONDS),
                    "Startup entry log flush failure should shut down the bookie");
            assertFalse(bookie.isRunning(), "Bookie should not keep running after startup entry log flush failure");
        } finally {
            FailOnFlushDbLedgerStorage.resetFailure();
            if (bookie.isRunning()) {
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testFatalErrorDuringConstructionCleansUpWithoutStart() throws Exception {
        assertFatalErrorDuringConstructionDefersShutdown(false, false);
    }

    @Test
    public void testFatalErrorDuringFailedConstructionCleansUpInitializedResources() throws Exception {
        assertFatalErrorDuringConstructionDefersShutdown(true, false);
    }

    @Test
    public void testExplicitShutdownPreservesFatalErrorDuringConstruction() throws Exception {
        assertFatalErrorDuringConstructionDefersShutdown(false, true);
    }

    private void assertFatalErrorDuringConstructionDefersShutdown(boolean failConstruction,
                                                                 boolean explicitShutdownFirst) throws Exception {
        ServerConfiguration conf = spy(newServerConfiguration());
        conf.setReadOnlyModeEnabled(true);
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        dirs.addToFilledDirs(dirs.getAllLedgerDirs().get(0));

        RegistrationManager registrationManager = mock(RegistrationManager.class);
        doThrow(new BookieException.BookieUnauthorizedAccessException()).when(registrationManager)
                .registerBookie(any(), eq(true), any());
        LedgerStorage storage = mock(LedgerStorage.class);
        CountDownLatch storageShutdown = new CountDownLatch(1);
        doAnswer(invocation -> {
            storageShutdown.countDown();
            return null;
        }).when(storage).shutdown();

        CountDownLatch journalConstructionEntered = new CountDownLatch(1);
        CountDownLatch releaseJournalConstruction = new CountDownLatch(1);
        CountDownLatch fatalRequested = new CountDownLatch(1);
        AtomicBoolean journalConstructionBlocked = new AtomicBoolean();
        RuntimeException expectedFailure = new IllegalStateException("Journal construction failed");
        doAnswer(invocation -> {
            if (journalConstructionBlocked.compareAndSet(false, true)) {
                journalConstructionEntered.countDown();
                assertTrue(releaseJournalConstruction.await(10, TimeUnit.SECONDS),
                        "journal construction should be released");
                if (failConstruction) {
                    throw expectedFailure;
                }
            }
            return invocation.callRealMethod();
        }).when(conf).getJournalQueueSize();

        AtomicReference<BookieImpl> constructingBookie = new AtomicReference<>();
        AtomicReference<BookieImpl> constructedBookie = new AtomicReference<>();
        AtomicReference<Throwable> constructionFailure = new AtomicReference<>();
        AtomicBoolean shutdownHookCalled = new AtomicBoolean();
        Thread constructorThread = new Thread(() -> {
            try {
                constructedBookie.set(new BookieImpl(conf, registrationManager, storage, diskChecker, dirs, dirs,
                        NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY) {
                    @Override
                    void triggerBookieShutdown(int exitCode) {
                        super.triggerBookieShutdown(exitCode);
                        constructingBookie.set(this);
                        fatalRequested.countDown();
                    }

                    @Override
                    int shutdown(int exitCode) {
                        shutdownHookCalled.set(true);
                        return super.shutdown(exitCode);
                    }
                });
            } catch (Throwable error) {
                constructionFailure.set(error);
            }
        }, "bookie-constructor");

        try {
            constructorThread.start();
            assertTrue(journalConstructionEntered.await(10, TimeUnit.SECONDS),
                    "Journal construction should block before SyncThread is assigned");
            assertTrue(fatalRequested.await(10, TimeUnit.SECONDS),
                    "read-only registration failure should request shutdown during construction");
            verify(registrationManager).registerBookie(any(), eq(true), any());
            BookieImpl bookie = constructingBookie.get();
            assertNotNull(bookie);
            Field shutdownThreadStarted = BookieImpl.class.getDeclaredField("shutdownThreadStarted");
            shutdownThreadStarted.setAccessible(true);
            assertFalse(((AtomicBoolean) shutdownThreadStarted.get(bookie)).get(),
                    "construction must defer launching cleanup");
            Field shutdownStarted = BookieImpl.class.getDeclaredField("shutdownStarted");
            shutdownStarted.setAccessible(true);
            assertFalse(((AtomicBoolean) shutdownStarted.get(bookie)).get(),
                    "construction must not consume the cleanup guard");
            verify(storage, never()).shutdown();

            if (explicitShutdownFirst) {
                // Keep deferred cleanup outside doShutdown while the constructing thread returns.
                // Reentrant acquisition lets this caller deterministically win the cleanup guard.
                bookie.lock.lock();
            }
            releaseJournalConstruction.countDown();
            constructorThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(constructorThread.isAlive(), "constructor thread should finish");
            if (!explicitShutdownFirst) {
                assertTrue(storageShutdown.await(10, TimeUnit.SECONDS),
                        "deferred cleanup must run even when the caller never starts the bookie");
            }
            assertFalse(shutdownHookCalled.get(), "constructor cleanup must not call the overridable shutdown hook");
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.shutdown());
            assertTrue(shutdownHookCalled.get(), "explicit shutdown should still call the shutdown hook");
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            if (explicitShutdownFirst) {
                bookie.lock.unlock();
            }
            assertTrue(storageShutdown.await(10, TimeUnit.SECONDS), "ledger storage must be cleaned up");
            verify(storage).shutdown();
            verify(storage, never()).start();

            if (failConstruction) {
                assertSame(expectedFailure, constructionFailure.get());
                assertNull(constructedBookie.get());
            } else {
                assertNull(constructionFailure.get());
                assertSame(bookie, constructedBookie.get());
                bookie.start();
                verify(storage, never()).start();
            }
        } finally {
            releaseJournalConstruction.countDown();
            constructorThread.join(TimeUnit.SECONDS.toMillis(10));
            BookieImpl bookie = constructingBookie.get();
            if (bookie != null) {
                if (bookie.lock.isHeldByCurrentThread()) {
                    bookie.lock.unlock();
                }
                bookie.shutdown();
            }
        }
    }

    @Test
    public void testExplicitShutdownBeforeStartCleansUpOnce() throws Exception {
        ServerConfiguration conf = newServerConfiguration();
        DiskChecker diskChecker = BookieResources.createDiskChecker(conf);
        LedgerDirsManager dirs = BookieResources.createLedgerDirsManager(conf, diskChecker, NullStatsLogger.INSTANCE);
        LedgerStorage storage = mock(LedgerStorage.class);
        BookieImpl bookie = new BookieImpl(conf, null, storage, diskChecker, dirs, dirs,
                NullStatsLogger.INSTANCE, UnpooledByteBufAllocator.DEFAULT, () -> BookieServiceInfo.EMPTY);

        assertEquals(ExitCode.OK, bookie.shutdown());
        assertEquals(ExitCode.OK, bookie.shutdown());
        verify(storage).shutdown();
        verify(storage, never()).start();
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
            assertFalse(shutdownEntered.await(200, TimeUnit.MILLISECONDS),
                    "shutdown must not run while startup is in progress");

            // start() observes the deferred request and hands it off from its finally block.
            bookie.start();
            assertTrue(shutdownLatch.await(10, TimeUnit.SECONDS),
                    "deferred shutdown should run when startup completes");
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

            assertTrue(shutdownEntered.await(10, TimeUnit.SECONDS), "deferred shutdown should begin after startup");
            startThread.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse(startThread.isAlive(), "start() must not block on the deferred shutdown");
            assertFalse(bookie.isRunning(), "bookie must not report running while shutdown is in progress");
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode(), "bookie must expose the deferred exit code");

            releaseShutdown.countDown();
            assertTrue(shutdownDone.await(10, TimeUnit.SECONDS), "shutdown should complete after release");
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
            assertTrue(bookie.isRunning(), "bookie should be running after start");

            // Simulate a trigger that lands while startup is still winding down. The request is
            // deferred, so the state manager has not been closed yet.
            inProgress.set(true);
            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);

            assertFalse(bookie.isRunning(), "a pending shutdown request must make the bookie unavailable");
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
            assertTrue(replayStarted.await(10, TimeUnit.SECONDS), "journal replay should start");

            bookie.triggerBookieShutdown(ExitCode.BOOKIE_EXCEPTION);
            assertFalse(shutdownEntered.await(200, TimeUnit.MILLISECONDS),
                    "shutdown must not enter while startup is still running");

            releaseReplay.countDown();
            assertTrue(shutdownLatch.await(10, TimeUnit.SECONDS), "deferred shutdown should run after startup aborts");
            startThread.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(startThread.isAlive(), "start thread did not finish");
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
            } catch (BookieException.OperationRejectedException | EntryLogWriteException e) {
                return;
            } catch (IOException e) {
                // Shutdown may become visible between the running check and addEntry.
                assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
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

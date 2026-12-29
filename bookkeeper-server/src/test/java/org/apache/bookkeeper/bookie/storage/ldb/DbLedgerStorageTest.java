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
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.util.ReferenceCountUtil;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.bookie.Bookie.NoEntryException;
import org.apache.bookkeeper.bookie.BookieException;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.BufferedChannel;
import org.apache.bookkeeper.bookie.BufferedChannelBase;
import org.apache.bookkeeper.bookie.CheckpointSource;
import org.apache.bookkeeper.bookie.CheckpointSourceList;
import org.apache.bookkeeper.bookie.DefaultEntryLogger;
import org.apache.bookkeeper.bookie.EntryLocation;
import org.apache.bookkeeper.bookie.Journal;
import org.apache.bookkeeper.bookie.LedgerDirsManager;
import org.apache.bookkeeper.bookie.LedgerDirsManager.LedgerDirsListener;
import org.apache.bookkeeper.bookie.LedgerDirsManager.NoWritableLedgerDirException;
import org.apache.bookkeeper.bookie.LedgerStorage;
import org.apache.bookkeeper.bookie.LogMark;
import org.apache.bookkeeper.bookie.TestBookieImpl;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.proto.BookieProtocol;
import org.apache.bookkeeper.util.DiskChecker;
import org.apache.commons.io.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unit test for {@link DbLedgerStorage}.
 */
public class DbLedgerStorageTest {
    private static final Logger log = LoggerFactory.getLogger(DbLedgerStorageTest.class);
    protected DbLedgerStorage storage;
    protected File tmpDir;
    protected LedgerDirsManager ledgerDirsManager;
    protected ServerConfiguration conf;

    @BeforeEach
    public void setup() throws Exception {
        tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        File curDir = BookieImpl.getCurrentDirectory(tmpDir);
        BookieImpl.checkDirectoryStructure(curDir);

        int gcWaitTime = 1000;
        conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(gcWaitTime);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { tmpDir.toString() });
        BookieImpl bookie = new TestBookieImpl(conf);

        ledgerDirsManager = bookie.getLedgerDirsManager();
        storage = (DbLedgerStorage) bookie.getLedgerStorage();

        storage.getLedgerStorageList().forEach(singleDirectoryDbLedgerStorage -> {
            assertTrue(singleDirectoryDbLedgerStorage.getEntryLogger() instanceof DefaultEntryLogger);
        });
    }

    @AfterEach
    public void teardown() throws Exception {
        storage.shutdown();
        tmpDir.delete();
    }

    @Test
    public void simple() throws Exception {
        assertEquals(false, storage.ledgerExists(3));
        try {
            storage.isFenced(3);
            fail("should have failed");
        } catch (Bookie.NoLedgerException nle) {
            // OK
        }
        assertEquals(false, storage.ledgerExists(3));
        try {
            storage.setFenced(3);
            fail("should have failed");
        } catch (Bookie.NoLedgerException nle) {
            // OK
        }
        storage.setMasterKey(3, "key".getBytes());
        try {
            storage.setMasterKey(3, "other-key".getBytes());
            fail("should have failed");
        } catch (IOException ioe) {
            assertTrue(ioe.getCause() instanceof BookieException.BookieIllegalOpException);
        }
        // setting the same key is NOOP
        storage.setMasterKey(3, "key".getBytes());
        assertEquals(true, storage.ledgerExists(3));
        assertEquals(true, storage.setFenced(3));
        assertEquals(true, storage.isFenced(3));
        assertEquals(false, storage.setFenced(3));

        storage.setMasterKey(4, "key".getBytes());
        assertEquals(false, storage.isFenced(4));
        assertEquals(true, storage.ledgerExists(4));

        assertEquals("key", new String(storage.readMasterKey(4)));

        assertEquals(Lists.newArrayList(4L, 3L), Lists.newArrayList(storage.getActiveLedgersInRange(0, 100)));
        assertEquals(Lists.newArrayList(4L, 3L), Lists.newArrayList(storage.getActiveLedgersInRange(3, 100)));
        assertEquals(Lists.newArrayList(3L), Lists.newArrayList(storage.getActiveLedgersInRange(0, 4)));

        // Add / read entries
        ByteBuf entry = Unpooled.buffer(1024);
        entry.writeLong(4); // ledger id
        entry.writeLong(1); // entry id
        entry.writeLong(0); // lac
        entry.writeBytes("entry-1".getBytes());

        assertEquals(false, ((DbLedgerStorage) storage).isFlushRequired());

        assertEquals(1, storage.addEntry(entry));

        assertEquals(true, ((DbLedgerStorage) storage).isFlushRequired());

        // Read from write cache
        assertTrue(storage.entryExists(4, 1));
        ByteBuf res = storage.getEntry(4, 1);
        assertByteBufEqualsAndRelease(entry, res);

        storage.flush();

        assertEquals(false, ((DbLedgerStorage) storage).isFlushRequired());

        // Read from db
        assertTrue(storage.entryExists(4, 1));
        res = storage.getEntry(4, 1);
        assertByteBufEqualsAndRelease(entry, res);

        try {
            storage.getEntry(4, 2);
            fail("Should have thrown exception");
        } catch (NoEntryException e) {
            // ok
        }

        ByteBuf entry2 = Unpooled.buffer(1024);
        entry2.writeLong(4); // ledger id
        entry2.writeLong(2); // entry id
        entry2.writeLong(1); // lac
        entry2.writeBytes("entry-2".getBytes());

        storage.addEntry(entry2);

        // Read last entry in ledger
        res = storage.getEntry(4, BookieProtocol.LAST_ADD_CONFIRMED);
        assertByteBufEqualsAndRelease(entry2, res);

        // Read last add confirmed in ledger
        assertEquals(1L, storage.getLastAddConfirmed(4));

        ByteBuf entry3 = Unpooled.buffer(1024);
        entry3.writeLong(4); // ledger id
        entry3.writeLong(3); // entry id
        entry3.writeLong(2); // lac
        entry3.writeBytes("entry-3".getBytes());
        storage.addEntry(entry3);

        ByteBuf entry4 = Unpooled.buffer(1024);
        entry4.writeLong(4); // ledger id
        entry4.writeLong(4); // entry id
        entry4.writeLong(3); // lac
        entry4.writeBytes("entry-4".getBytes());
        storage.addEntry(entry4);

        res = storage.getEntry(4, 4);
        assertByteBufEqualsAndRelease(entry4, res);

        assertEquals(3, storage.getLastAddConfirmed(4));

        // Delete
        assertEquals(true, storage.ledgerExists(4));
        storage.deleteLedger(4);
        assertEquals(false, storage.ledgerExists(4));

        // remove entries for ledger 4 from cache
        storage.flush();

        try {
            storage.getEntry(4, 4);
            fail("Should have thrown exception since the ledger was deleted");
        } catch (Bookie.NoLedgerException e) {
            // ok
        }
    }

    @Test
    public void testBookieCompaction() throws Exception {
        storage.setMasterKey(4, "key".getBytes());

        ByteBuf entry3 = Unpooled.buffer(1024);
        entry3.writeLong(4); // ledger id
        entry3.writeLong(3); // entry id
        entry3.writeBytes("entry-3".getBytes());
        storage.addEntry(entry3);


        // Simulate bookie compaction
        SingleDirectoryDbLedgerStorage singleDirStorage = ((DbLedgerStorage) storage).getLedgerStorageList().get(0);
        EntryLogger entryLogger = singleDirStorage.getEntryLogger();
        // Rewrite entry-3
        ByteBuf newEntry3 = Unpooled.buffer(1024);
        newEntry3.writeLong(4); // ledger id
        newEntry3.writeLong(3); // entry id
        newEntry3.writeBytes("new-entry-3".getBytes());
        long location = entryLogger.addEntry(4L, newEntry3);
        newEntry3.resetReaderIndex();

        storage.flush();
        List<EntryLocation> locations = Lists.newArrayList(new EntryLocation(4, 3, location));
        singleDirStorage.updateEntriesLocations(locations);

        ByteBuf res = storage.getEntry(4, 3);
        System.out.println("res:       " + ByteBufUtil.hexDump(res));
        System.out.println("newEntry3: " + ByteBufUtil.hexDump(newEntry3));
        assertByteBufEqualsAndRelease(newEntry3, res);
    }

    @Test
    public void testPerLedgerEvictionFailurePropagatesToDbFatalErrorListener() throws Exception {
        File perLedgerDir = File.createTempFile("bkTestPerLedger", ".dir");
        perLedgerDir.delete();
        perLedgerDir.mkdir();
        File curDir = BookieImpl.getCurrentDirectory(perLedgerDir);
        BookieImpl.checkDirectoryStructure(curDir);

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { perLedgerDir.toString() });
        conf.setEntryLogFilePreAllocationEnabled(false);
        conf.setEntryLogPerLedgerEnabled(true);
        conf.setEntrylogMapAccessExpiryTimeInSeconds(1);

        BookieImpl bookie = new TestBookieImpl(conf);
        DbLedgerStorage storage = (DbLedgerStorage) bookie.getLedgerStorage();
        CountDownLatch fatalLatch = new CountDownLatch(1);
        storage.setFatalErrorListener(new LedgerDirsListener() {
            @Override
            public void fatalError() {
                fatalLatch.countDown();
            }
        });

        try {
            SingleDirectoryDbLedgerStorage singleDirStorage = storage.getLedgerStorageList().get(0);
            DefaultEntryLogger entryLogger = (DefaultEntryLogger) singleDirStorage.getEntryLogger();
            long ledgerId = 4L;
            ByteBuf entry = Unpooled.buffer(1024);
            try {
                entry.writeLong(ledgerId);
                entry.writeLong(1L);
                entry.writeBytes("entry-1".getBytes());
                entryLogger.addEntry(ledgerId, entry);
            } finally {
                ReferenceCountUtil.release(entry);
            }

            Object entryLogManager = getEntryLogManager(entryLogger);
            BufferedChannel currentLogChannel = (BufferedChannel) invoke(entryLogManager,
                    "getCurrentLogForLedger", new Class<?>[] { long.class }, ledgerId);
            closeUnderlyingFileChannel(currentLogChannel);

            Thread.sleep(TimeUnit.SECONDS.toMillis(2));
            invoke(entryLogManager, "doEntryLogMapCleanup", new Class<?>[] { });

            assertTrue(fatalLatch.await(10, TimeUnit.SECONDS),
                    "Per-ledger eviction failure should propagate through DbLedgerStorage fatal listener");
        } finally {
            bookie.shutdown();
            FileUtils.deleteDirectory(perLedgerDir);
        }
    }

    @Test
    public void doubleDirectory() throws Exception {
        int gcWaitTime = 1000;
        File firstDir = new File(tmpDir, "dir1");
        File secondDir = new File(tmpDir, "dir2");
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(gcWaitTime);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { firstDir.getCanonicalPath(), secondDir.getCanonicalPath() });

        // Should not fail
        Bookie bookie = new TestBookieImpl(conf);
        assertEquals(2, ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().size());

        bookie.shutdown();
    }

    private Object getEntryLogManager(DefaultEntryLogger entryLogger) throws Exception {
        Method method = DefaultEntryLogger.class.getDeclaredMethod("getEntryLogManager");
        method.setAccessible(true);
        return method.invoke(entryLogger);
    }

    private void closeUnderlyingFileChannel(BufferedChannel channel) throws Exception {
        Field fileChannelField = BufferedChannelBase.class.getDeclaredField("fileChannel");
        fileChannelField.setAccessible(true);
        ((FileChannel) fileChannelField.get(channel)).close();
    }

    private Object invoke(Object target, String methodName, Class<?>[] parameterTypes, Object... args)
            throws Exception {
        Method method = target.getClass().getDeclaredMethod(methodName, parameterTypes);
        method.setAccessible(true);
        return method.invoke(target, args);
    }

    @Test
    public void testRewritingEntries() throws Exception {
        storage.setMasterKey(1, "key".getBytes());

        try {
            storage.getEntry(1, -1);
            fail("Should throw exception");
        } catch (Bookie.NoEntryException e) {
            // ok
        }

        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(1); // entry id
        entry1.writeBytes("entry-1".getBytes());

        storage.addEntry(entry1);
        storage.flush();

        ByteBuf newEntry1 = Unpooled.buffer(1024);
        newEntry1.writeLong(1); // ledger id
        newEntry1.writeLong(1); // entry id
        newEntry1.writeBytes("new-entry-1".getBytes());

        storage.addEntry(newEntry1);
        storage.flush();

        ByteBuf response = storage.getEntry(1, 1);
        assertByteBufEqualsAndRelease(newEntry1, response);
    }

    @Test
    public void testEntriesOutOfOrder() throws Exception {
        storage.setMasterKey(1, "key".getBytes());

        ByteBuf entry2 = Unpooled.buffer(1024);
        entry2.writeLong(1); // ledger id
        entry2.writeLong(2); // entry id
        entry2.writeBytes("entry-2".getBytes());

        storage.addEntry(entry2);

        try {
            storage.getEntry(1, 1);
            fail("Entry doesn't exist");
        } catch (NoEntryException e) {
            // Ok, entry doesn't exist
        }

        ByteBuf res = storage.getEntry(1, 2);
        assertByteBufEqualsAndRelease(entry2, res);

        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(1); // entry id
        entry1.writeBytes("entry-1".getBytes());

        storage.addEntry(entry1);

        res = storage.getEntry(1, 1);
        assertByteBufEqualsAndRelease(entry1, res);

        res = storage.getEntry(1, 2);
        assertByteBufEqualsAndRelease(entry2, res);

        storage.flush();

        res = storage.getEntry(1, 1);
        assertByteBufEqualsAndRelease(entry1, res);

        res = storage.getEntry(1, 2);
        assertByteBufEqualsAndRelease(entry2, res);
    }

    @Test
    public void testEntriesOutOfOrderWithFlush() throws Exception {
        storage.setMasterKey(1, "key".getBytes());

        ByteBuf entry2 = Unpooled.buffer(1024);
        entry2.writeLong(1); // ledger id
        entry2.writeLong(2); // entry id
        entry2.writeBytes("entry-2".getBytes());

        storage.addEntry(entry2);

        try {
            storage.getEntry(1, 1);
            fail("Entry doesn't exist");
        } catch (NoEntryException e) {
            // Ok, entry doesn't exist
        }

        ByteBuf res = storage.getEntry(1, 2);
        assertEquals(entry2, res);
        ReferenceCountUtil.release(res);

        storage.flush();

        try {
            storage.getEntry(1, 1);
            fail("Entry doesn't exist");
        } catch (NoEntryException e) {
            // Ok, entry doesn't exist
        }

        res = storage.getEntry(1, 2);
        assertEquals(entry2, res);
        ReferenceCountUtil.release(res);

        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(1); // entry id
        entry1.writeBytes("entry-1".getBytes());

        storage.addEntry(entry1);

        res = storage.getEntry(1, 1);
        assertEquals(entry1, res);
        ReferenceCountUtil.release(res);

        res = storage.getEntry(1, 2);
        assertEquals(entry2, res);
        ReferenceCountUtil.release(res);

        storage.flush();

        res = storage.getEntry(1, 1);
        assertEquals(entry1, res);
        ReferenceCountUtil.release(res);

        res = storage.getEntry(1, 2);
        assertEquals(entry2, res);
        ReferenceCountUtil.release(res);
    }

    @Test
    public void testAddEntriesAfterDelete() throws Exception {
        storage.setMasterKey(1, "key".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(0); // entry id
        entry0.writeBytes("entry-0".getBytes());

        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(1); // entry id
        entry1.writeBytes("entry-1".getBytes());

        storage.addEntry(entry0);
        storage.addEntry(entry1);

        storage.flush();

        storage.deleteLedger(1);

        storage.setMasterKey(1, "key".getBytes());

        entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(0); // entry id
        entry0.writeBytes("entry-0".getBytes());

        entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(1); // entry id
        entry1.writeBytes("entry-1".getBytes());

        storage.addEntry(entry0);
        storage.addEntry(entry1);

        assertByteBufEqualsAndRelease(entry0, storage.getEntry(1, 0));
        assertByteBufEqualsAndRelease(entry1, storage.getEntry(1, 1));

        storage.flush();
    }

    @Test
    public void testLimboStateSucceedsWhenInLimboButHasEntry() throws Exception {
        storage.setMasterKey(1, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(0); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);
        storage.flush();
        storage.setLimboState(1);

        ByteBuf result = null;
        try {
            result = storage.getEntry(1, 0);
        } catch (BookieException.DataUnknownException e) {
            fail("Should have been able to read entry");
        } finally {
            ReferenceCountUtil.release(result);
        }
    }

    @Test
    public void testLimboStateThrowsInLimboWhenNoEntry() throws Exception {
        storage.setMasterKey(1, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(1); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);
        storage.flush();
        storage.setLimboState(1);

        ByteBuf result = null;
        try {
            result = storage.getEntry(1, 1);
        } catch (NoEntryException nee) {
            fail("Shouldn't have seen NoEntryException");
        } catch (BookieException.DataUnknownException e) {
            // expected
        } finally {
            ReferenceCountUtil.release(result);
        }

        storage.shutdown();
        Bookie restartedBookie = new TestBookieImpl(conf);
        DbLedgerStorage restartedStorage = (DbLedgerStorage) restartedBookie.getLedgerStorage();
        try {
            result = null;
            try {
                result = restartedStorage.getEntry(1, 1);
            } catch (NoEntryException nee) {
                fail("Shouldn't have seen NoEntryException");
            } catch (BookieException.DataUnknownException e) {
                // expected
            } finally {
                ReferenceCountUtil.release(result);
            }
        } finally {
            restartedStorage.shutdown();
        }

        storage = (DbLedgerStorage) new TestBookieImpl(conf).getLedgerStorage();
    }

    @Test
    public void testLimboStateThrowsNoEntryExceptionWhenLimboCleared() throws Exception {
        storage.setMasterKey(1, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(1); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);
        storage.flush();
        storage.setLimboState(1);

        ByteBuf result = null;
        try {
            result = storage.getEntry(1, 1);
        } catch (NoEntryException nee) {
            fail("Shouldn't have seen NoEntryException");
        } catch (BookieException.DataUnknownException e) {
            // expected
        } finally {
            ReferenceCountUtil.release(result);
        }

        storage.clearLimboState(1);
        result = null;
        try {
            result = storage.getEntry(1, 1);
        } catch (NoEntryException nee) {
            // expected
        } catch (BookieException.DataUnknownException e) {
            fail("Should have seen NoEntryException");
        } finally {
            ReferenceCountUtil.release(result);
        }
    }

    @Test
    public void testLimboStateSucceedsWhenFenced() throws Exception {
        storage.setMasterKey(1, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(1); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);
        storage.flush();
        storage.setFenced(1);
        storage.setLimboState(1);

        try {
            storage.isFenced(1);
        } catch (IOException ioe) {
            fail("Should have been able to get isFenced response");
        }
    }

    @Test
    public void testLimboStateThrowsInLimboWhenNotFenced() throws Exception {
        storage.setMasterKey(1, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(1); // ledger id
        entry0.writeLong(1); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);
        storage.flush();
        storage.setLimboState(1);

        try {
            storage.isFenced(1);
            fail("Shouldn't have been able to get isFenced response");
        } catch (BookieException.DataUnknownException e) {
            // expected
        }
    }

    @Test
    public void testHasEntry() throws Exception {
        long ledgerId = 0xbeefee;
        storage.setMasterKey(ledgerId, "foobar".getBytes());

        ByteBuf entry0 = Unpooled.buffer(1024);
        entry0.writeLong(ledgerId); // ledger id
        entry0.writeLong(0); // entry id
        entry0.writeBytes("entry-0".getBytes());

        storage.addEntry(entry0);

        // should come from write cache
        assertTrue(storage.entryExists(ledgerId, 0));
        assertFalse(storage.entryExists(ledgerId, 1));

        storage.flush();

        // should come from storage
        assertTrue(storage.entryExists(ledgerId, 0));
        assertFalse(storage.entryExists(ledgerId, 1));

        // pull entry into readcache
        ReferenceCountUtil.release(storage.getEntry(ledgerId, 0));

        // should come from read cache
        assertTrue(storage.entryExists(ledgerId, 0));
        assertFalse(storage.entryExists(ledgerId, 1));
    }

    @Test
    public void testStorageStateFlags() throws Exception {
        assertTrue(storage.getStorageStateFlags().isEmpty());

        storage.setStorageStateFlag(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK);
        assertTrue(storage.getStorageStateFlags()
                   .contains(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK));

        storage.shutdown();
        Bookie restartedBookie1 = new TestBookieImpl(conf);
        DbLedgerStorage restartedStorage1 = (DbLedgerStorage) restartedBookie1.getLedgerStorage();
        try {
            assertTrue(restartedStorage1.getStorageStateFlags()
                   .contains(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK));
            restartedStorage1.clearStorageStateFlag(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK);

            assertFalse(restartedStorage1.getStorageStateFlags()
                   .contains(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK));

        } finally {
            restartedStorage1.shutdown();
        }

        Bookie restartedBookie2 = new TestBookieImpl(conf);
        DbLedgerStorage restartedStorage2 = (DbLedgerStorage) restartedBookie2.getLedgerStorage();
        try {
            assertFalse(restartedStorage2.getStorageStateFlags()
                   .contains(LedgerStorage.StorageState.NEEDS_INTEGRITY_CHECK));
        } finally {
            restartedStorage2.shutdown();
        }

        storage = (DbLedgerStorage) new TestBookieImpl(conf).getLedgerStorage();
    }

    @Test
    public void testMultiLedgerDirectoryCheckpoint() throws Exception {
        int gcWaitTime = 1000;
        File firstDir = new File(tmpDir, "dir1");
        File secondDir = new File(tmpDir, "dir2");
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(gcWaitTime);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { firstDir.getCanonicalPath(), secondDir.getCanonicalPath() });

        BookieImpl bookie = new TestBookieImpl(conf);
        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(2); // entry id
        entry1.writeBytes("entry-1".getBytes());

        bookie.getLedgerStorage().addEntry(entry1);
        // write one entry to first ledger directory and flush with logMark(1, 2),
        // only the first ledger directory should have lastMark
        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(1, 2);
        ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(0).flush();

        File firstDirMark = new File(firstDir + "/current", "lastMark");
        File secondDirMark = new File(secondDir + "/current", "lastMark");

        // LedgerStorage flush won't trigger lastMark update due to two ledger directories configured
        try {
            readLogMark(firstDirMark);
            readLogMark(secondDirMark);
            fail();
        } catch (Exception e) {
            //
        }

        // write the second entry to second leger directory and flush with log(4, 5),
        // the fist ledger directory's lastMark is (1, 2) and the second ledger directory's lastMark is (4, 5);
        ByteBuf entry2 = Unpooled.buffer(1024);
        entry2.writeLong(2); // ledger id
        entry2.writeLong(1); // entry id
        entry2.writeBytes("entry-2".getBytes());

        bookie.getLedgerStorage().addEntry(entry2);
        // write one entry to first ledger directory and flush with logMark(1, 2),
        // only the first ledger directory should have lastMark
        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(4, 5);
        ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(1).flush();

        // LedgerStorage flush won't trigger lastMark update due to two ledger directories configured
        try {
            readLogMark(firstDirMark);
            readLogMark(secondDirMark);
            fail();
        } catch (Exception e) {
            //
        }

        // The dbLedgerStorage flush also won't trigger lastMark update due to two ledger directories configured.
        bookie.getLedgerStorage().flush();
        try {
            readLogMark(firstDirMark);
            readLogMark(secondDirMark);
            fail();
        } catch (Exception e) {
            //
        }

        // trigger checkpoint simulate SyncThread do checkpoint.
        CheckpointSource checkpointSource = new CheckpointSourceList(bookie.getJournals());
        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(7, 8);
        CheckpointSource.Checkpoint checkpoint = checkpointSource.newCheckpoint();
        checkpointSource.checkpointComplete(checkpoint, false);

        try {
            LogMark firstLogMark = readLogMark(firstDirMark);
            LogMark secondLogMark = readLogMark(secondDirMark);
            assertEquals(7, firstLogMark.getLogFileId());
            assertEquals(8, firstLogMark.getLogFileOffset());
            assertEquals(7, secondLogMark.getLogFileId());
            assertEquals(8, secondLogMark.getLogFileOffset());
        } catch (Exception e) {
            fail();
        }

        // test replay journal lastMark, to make sure we get the right LastMark position
        bookie.getJournals().get(0).getLastLogMark().readLog();
        LogMark logMark = bookie.getJournals().get(0).getLastLogMark().getCurMark();
        assertEquals(7, logMark.getLogFileId());
        assertEquals(8, logMark.getLogFileOffset());
    }

    private LogMark readLogMark(File file) throws IOException {
        byte[] buff = new byte[16];
        ByteBuffer bb = ByteBuffer.wrap(buff);
        LogMark mark = new LogMark();
        try (FileInputStream fis = new FileInputStream(file)) {
            int bytesRead = fis.read(buff);
            if (bytesRead != 16) {
                throw new IOException("Couldn't read enough bytes from lastMark."
                    + " Wanted " + 16 + ", got " + bytesRead);
            }
        }
        bb.clear();
        mark.readLogMark(bb);

        return mark;
    }

    private static void assertByteBufEqualsAndRelease(ByteBuf expected, ByteBuf actual) {
        try {
            assertEquals(expected, actual);
        } finally {
            ReferenceCountUtil.release(actual);
        }
    }

    @Test
    public void testSingleLedgerDirectoryCheckpoint() throws Exception {
        int gcWaitTime = 1000;
        File ledgerDir = new File(tmpDir, "dir");
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(gcWaitTime);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { ledgerDir.getCanonicalPath() });

        BookieImpl bookie = new TestBookieImpl(conf);
        ByteBuf entry1 = Unpooled.buffer(1024);
        entry1.writeLong(1); // ledger id
        entry1.writeLong(2); // entry id
        entry1.writeBytes("entry-1".getBytes());
        bookie.getLedgerStorage().addEntry(entry1);

        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(1, 2);
        ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(0).flush();

        File ledgerDirMark = new File(ledgerDir + "/current", "lastMark");
        try {
            LogMark logMark = readLogMark(ledgerDirMark);
            assertEquals(1, logMark.getLogFileId());
            assertEquals(2, logMark.getLogFileOffset());
        } catch (Exception e) {
            fail();
        }

        ByteBuf entry2 = Unpooled.buffer(1024);
        entry2.writeLong(2); // ledger id
        entry2.writeLong(1); // entry id
        entry2.writeBytes("entry-2".getBytes());

        bookie.getLedgerStorage().addEntry(entry2);
        // write one entry to first ledger directory and flush with logMark(1, 2),
        // only the first ledger directory should have lastMark
        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(4, 5);

        bookie.getLedgerStorage().flush();
        try {
            LogMark logMark = readLogMark(ledgerDirMark);
            assertEquals(4, logMark.getLogFileId());
            assertEquals(5, logMark.getLogFileOffset());
        } catch (Exception e) {
            fail();
        }

        CheckpointSource checkpointSource = new CheckpointSourceList(bookie.getJournals());
        bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(7, 8);
        CheckpointSource.Checkpoint checkpoint = checkpointSource.newCheckpoint();
        checkpointSource.checkpointComplete(checkpoint, false);

        try {
            LogMark firstLogMark = readLogMark(ledgerDirMark);
            assertEquals(7, firstLogMark.getLogFileId());
            assertEquals(8, firstLogMark.getLogFileOffset());
        } catch (Exception e) {
            fail();
        }

        // test replay journal lastMark, to make sure we get the right LastMark position
        bookie.getJournals().get(0).getLastLogMark().readLog();
        LogMark logMark = bookie.getJournals().get(0).getLastLogMark().getCurMark();
        assertEquals(7, logMark.getLogFileId());
        assertEquals(8, logMark.getLogFileOffset());
    }

    @Test
    public void testSingleLedgerDirectoryCheckpointTriggerRemovePendingDeletedLedgers()
            throws Exception {
        int gcWaitTime = 1000;
        File ledgerDir = new File(tmpDir, "dir");
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(gcWaitTime);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { ledgerDir.getCanonicalPath() });

        BookieImpl bookie = new TestBookieImpl(conf);
        ByteBuf entry1 = null;
        ByteBuf entry2 = null;
        try {
            entry1 = Unpooled.buffer(1024);
            entry1.writeLong(1); // ledger id
            entry1.writeLong(2); // entry id
            entry1.writeBytes("entry-1".getBytes());
            bookie.getLedgerStorage().addEntry(entry1);

            bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(1, 2);
            ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(0).flush();

            File ledgerDirMark = new File(ledgerDir + "/current", "lastMark");
            try {
                LogMark logMark = readLogMark(ledgerDirMark);
                assertEquals(1, logMark.getLogFileId());
                assertEquals(2, logMark.getLogFileOffset());
            } catch (Exception e) {
                fail();
            }

            entry2 = Unpooled.buffer(1024);
            entry2.writeLong(2); // ledger id
            entry2.writeLong(1); // entry id
            entry2.writeBytes("entry-2".getBytes());

            bookie.getLedgerStorage().addEntry(entry2);
            // write one entry to first ledger directory and flush with logMark(1, 2),
            // only the first ledger directory should have lastMark
            bookie.getJournals().get(0).getLastLogMark().getCurMark().setLogMark(4, 5);

            SingleDirectoryDbLedgerStorage storage1 =
                    ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(0);
            Field field = SingleDirectoryDbLedgerStorage.class.getDeclaredField("ledgerIndex");
            field.setAccessible(true);
            LedgerMetadataIndex ledgerMetadataIndex = (LedgerMetadataIndex) field.get(storage1);
            Field field1 = LedgerMetadataIndex.class.getDeclaredField("pendingDeletedLedgers");
            field1.setAccessible(true);
            Set<Long> pendingDeletedLedgers = (Set<Long>) field1.get(ledgerMetadataIndex);

            assertEquals(0, pendingDeletedLedgers.size());
            pendingDeletedLedgers.add(2L);
            bookie.getLedgerStorage().flush();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(0, pendingDeletedLedgers.size()));
        } finally {
            try {
                bookie.shutdown();
            } finally {
                ReferenceCountUtil.release(entry1);
                ReferenceCountUtil.release(entry2);
            }
        }
    }

    @Test
    public void testCheckpointCompleteSkipsStaleCheckpointAfterNewerCheckpoint() throws Exception {
        File baseDir = new File(tmpDir, "journalStaleCheckpointTest");
        File ledgerDir = new File(baseDir, "ledger");
        File journalBaseDir = new File(baseDir, "journal");
        File journalDir = BookieImpl.getCurrentDirectory(journalBaseDir);
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { ledgerDir.getCanonicalPath() });
        conf.setJournalDirName(journalBaseDir.getCanonicalPath());
        conf.setMaxBackupJournals(0);

        BookieImpl.checkDirectoryStructure(journalDir);
        LedgerDirsManager dirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(0.95f, 0.90f));
        Journal journal = new Journal(0, journalDir, conf, dirsManager);
        File ledgerDirMark = new File(BookieImpl.getCurrentDirectory(ledgerDir), "lastMark");
        createJournalFiles(journalDir, 3, 10);

        CheckpointSource checkpointSource = new CheckpointSourceList(Lists.newArrayList(journal));

        journal.getLastLogMark().getCurMark().setLogMark(7, 100);
        CheckpointSource.Checkpoint staleCheckpoint = checkpointSource.newCheckpoint();

        journal.getLastLogMark().getCurMark().setLogMark(9, 300);
        CheckpointSource.Checkpoint newerCheckpoint = checkpointSource.newCheckpoint();

        checkpointSource.checkpointComplete(newerCheckpoint, true);
        checkpointSource.checkpointComplete(staleCheckpoint, true);

        LogMark markAfterStaleCheckpoint = readLogMark(ledgerDirMark);
        assertEquals(9, markAfterStaleCheckpoint.getLogFileId(),
                "lastMark must stay at newer checkpoint");
        assertEquals(300, markAfterStaleCheckpoint.getLogFileOffset());

        for (long id = 3; id <= 8; id++) {
            File journalFile = new File(journalDir, Long.toHexString(id) + ".txn");
            assertFalse(journalFile.exists(), "Journal " + id + " should have been garbage collected");
        }
        for (long id = 9; id <= 10; id++) {
            File journalFile = new File(journalDir, Long.toHexString(id) + ".txn");
            assertTrue(journalFile.exists(), "Journal " + id + " should still exist");
        }
    }

    @Test
    public void testCheckpointCompleteUsesReloadedLastMarkAsPersistedMark() throws Exception {
        File baseDir = new File(tmpDir, "journalReloadedLastMarkTest");
        File ledgerDir = new File(baseDir, "ledger");
        File journalBaseDir = new File(baseDir, "journal");
        File journalDir = BookieImpl.getCurrentDirectory(journalBaseDir);
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { ledgerDir.getCanonicalPath() });
        conf.setJournalDirName(journalBaseDir.getCanonicalPath());
        conf.setMaxBackupJournals(0);

        BookieImpl.checkDirectoryStructure(journalDir);
        LedgerDirsManager dirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(0.95f, 0.90f));
        File ledgerDirMark = new File(BookieImpl.getCurrentDirectory(ledgerDir), "lastMark");
        writeLogMark(ledgerDirMark, 9, 300);
        createJournalFiles(journalDir, 7, 10);

        Journal journal = new Journal(0, journalDir, conf, dirsManager);
        CheckpointSource checkpointSource = new CheckpointSourceList(Lists.newArrayList(journal));

        journal.getLastLogMark().getCurMark().setLogMark(7, 100);
        CheckpointSource.Checkpoint staleCheckpoint = checkpointSource.newCheckpoint();
        checkpointSource.checkpointComplete(staleCheckpoint, true);

        LogMark markAfterStaleCheckpoint = readLogMark(ledgerDirMark);
        assertEquals(9, markAfterStaleCheckpoint.getLogFileId(),
                "Reloaded lastMark must seed the monotonic guard");
        assertEquals(300, markAfterStaleCheckpoint.getLogFileOffset());
    }

    @Test
    public void testConcurrentCheckpointCompleteLastMarkRegression() throws Exception {
        File baseDir = new File(tmpDir, "journalMissingTest");
        File ledgerDir = new File(baseDir, "ledger");
        File journalBaseDir = new File(baseDir, "journal");
        File journalDir = BookieImpl.getCurrentDirectory(journalBaseDir);
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 4);
        conf.setProperty(DbLedgerStorage.READ_AHEAD_CACHE_MAX_SIZE_MB, 4);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { ledgerDir.getCanonicalPath() });
        conf.setJournalDirName(journalBaseDir.getCanonicalPath());
        conf.setMaxBackupJournals(0);

        BookieImpl.checkDirectoryStructure(journalDir);
        LedgerDirsManager dirsManager = new LedgerDirsManager(conf, conf.getLedgerDirs(),
                new DiskChecker(0.95f, 0.90f));
        CountDownLatch stalePersistStarted = new CountDownLatch(1);
        CountDownLatch releaseStalePersist = new CountDownLatch(1);
        CountDownLatch newerPersisted = new CountDownLatch(1);
        BlockingJournal journal = new BlockingJournal(0, journalDir, conf, dirsManager,
                stalePersistStarted, releaseStalePersist, newerPersisted);
        File ledgerDirMark = new File(BookieImpl.getCurrentDirectory(ledgerDir), "lastMark");
        createJournalFiles(journalDir, 3, 10);

        CheckpointSource checkpointSource = new CheckpointSourceList(Lists.newArrayList(journal));

        journal.getLastLogMark().getCurMark().setLogMark(7, 100);
        CheckpointSource.Checkpoint staleCheckpoint = checkpointSource.newCheckpoint();

        journal.getLastLogMark().getCurMark().setLogMark(9, 300);
        CheckpointSource.Checkpoint newerCheckpoint = checkpointSource.newCheckpoint();

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> staleFuture = executor.submit(() -> {
                checkpointSource.checkpointComplete(staleCheckpoint, true);
                return null;
            });
            assertTrue(stalePersistStarted.await(10, TimeUnit.SECONDS),
                    "Stale checkpoint should reach lastMark persistence");

            Future<?> newerFuture = executor.submit(() -> {
                checkpointSource.checkpointComplete(newerCheckpoint, true);
                return null;
            });
            releaseStalePersist.countDown();

            newerFuture.get(10, TimeUnit.SECONDS);
            staleFuture.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        LogMark markAfterFlush = readLogMark(ledgerDirMark);
        assertEquals(9, markAfterFlush.getLogFileId(),
                "lastMark must not regress after concurrent checkpoints");
        assertEquals(300, markAfterFlush.getLogFileOffset());

        for (long id = 3; id <= 8; id++) {
            File journalFile = new File(journalDir, Long.toHexString(id) + ".txn");
            assertFalse(journalFile.exists(), "Journal " + id + " should have been garbage collected");
        }
        for (long id = 9; id <= 10; id++) {
            File journalFile = new File(journalDir, Long.toHexString(id) + ".txn");
            assertTrue(journalFile.exists(), "Journal " + id + " should still exist");
        }

        journal.getLastLogMark().getCurMark().setLogMark(0, 0);
        journal.getLastLogMark().readLog();
        LogMark restartMark = journal.getLastLogMark().getCurMark();
        assertEquals(9, restartMark.getLogFileId(), "Reloaded lastMark should be 9");
        assertEquals(300, restartMark.getLogFileOffset(),
                "Reloaded lastMark offset should be restored from disk");

        File markedJournal = new File(journalDir,
                Long.toHexString(restartMark.getLogFileId()) + ".txn");
        assertTrue(markedJournal.exists(),
                "Journal file " + restartMark.getLogFileId() + " must exist for recovery");

        List<Long> replayLogs = Journal.listJournalIds(journalDir,
                journalId -> journalId >= restartMark.getLogFileId());
        assertTrue(replayLogs.size() > 0 && replayLogs.get(0) == restartMark.getLogFileId(),
                "Replay journal list must contain the marked journal");
    }

    private static void createJournalFiles(File journalDir, long startId, long endId) throws IOException {
        for (long id = startId; id <= endId; id++) {
            File journalFile = new File(journalDir, Long.toHexString(id) + ".txn");
            assertTrue(journalFile.createNewFile(), "Failed to create journal file " + id);
        }
    }

    private static void writeLogMark(File file, long logFileId, long logFileOffset) throws IOException {
        byte[] buff = new byte[16];
        ByteBuffer bb = ByteBuffer.wrap(buff);
        LogMark mark = new LogMark(logFileId, logFileOffset);
        mark.writeLogMark(bb);
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(buff);
            fos.getChannel().force(true);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String message) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS), message);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(message, e);
        }
    }

    private static final class BlockingJournal extends Journal {
        private static final long STALE_LOG_ID = 7;
        private static final long NEWER_LOG_ID = 9;

        private final CountDownLatch stalePersistStarted;
        private final CountDownLatch releaseStalePersist;
        private final CountDownLatch newerPersisted;

        BlockingJournal(int journalIndex, File journalDirectory, ServerConfiguration conf,
                        LedgerDirsManager ledgerDirsManager, CountDownLatch stalePersistStarted,
                        CountDownLatch releaseStalePersist, CountDownLatch newerPersisted) {
            super(journalIndex, journalDirectory, conf, ledgerDirsManager);
            this.stalePersistStarted = stalePersistStarted;
            this.releaseStalePersist = releaseStalePersist;
            this.newerPersisted = newerPersisted;
        }

        @Override
        protected void persistLastLogMark(LastLogMark mark) throws NoWritableLedgerDirException {
            long logFileId = mark.getCurMark().getLogFileId();
            if (logFileId == STALE_LOG_ID) {
                stalePersistStarted.countDown();
                awaitLatch(releaseStalePersist, "Timed out waiting to release stale checkpoint");
                if (!isCheckpointCompleteLockHeldByCurrentThread()) {
                    awaitLatch(newerPersisted, "Timed out waiting for newer checkpoint to persist");
                }
            }
            super.persistLastLogMark(mark);
            if (logFileId == NEWER_LOG_ID) {
                newerPersisted.countDown();
            }
        }
    }
}

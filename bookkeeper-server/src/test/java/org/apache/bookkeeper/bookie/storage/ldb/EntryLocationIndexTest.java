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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.TestStatsProvider;
import org.junit.Test;

/**
 * Unit test for {@link EntryLocationIndex}.
 */
public class EntryLocationIndexTest {

    private final ServerConfiguration serverConfiguration = new ServerConfiguration();

    @Test
    public void deleteLedgerTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, 0, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);
        idx.addLocation(40312, 3, 4);

        idx.delete(40313);

        assertEquals(1, idx.getLocation(40312, 0));
        assertEquals(4, idx.getLocation(40312, 3));
        assertEquals(3, idx.getLocation(40320, 0));
        assertEquals(7, idx.getLocation(40320, 1));

        assertEquals(2, idx.getLocation(40313, 10));
        assertEquals(5, idx.getLocation(40313, 11));
        assertEquals(6, idx.getLocation(40313, 12));

        idx.removeOffsetFromDeletedLedgers();

        // After flush the keys will be removed
        assertEquals(0, idx.getLocation(40313, 10));
        assertEquals(0, idx.getLocation(40313, 11));
        assertEquals(0, idx.getLocation(40313, 12));

        idx.close();
    }

    @Test
    public void deleteBatchLedgersTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        int numLedgers = 1000;
        int numEntriesPerLedger = 100;

        int location = 0;
        try (KeyValueStorage.Batch batch = idx.newBatch()) {
            for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
                for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                    idx.addLocation(batch, ledgerId, entryId, location);
                    location++;
                }
            }
            batch.flush();
        }

        int expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                expectedLocation++;
            }
        }

        for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
            if (ledgerId % 2 == 0) {
                idx.delete(ledgerId);
            }
        }

        expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                expectedLocation++;
            }
        }

        idx.removeOffsetFromDeletedLedgers();

        expectedLocation = 0;
        for (int entryId = 0; entryId < numEntriesPerLedger; ++entryId) {
            for (int ledgerId = 0; ledgerId < numLedgers; ++ledgerId) {
                if (ledgerId % 2 == 0) {
                    assertEquals(0, idx.getLocation(ledgerId, entryId));
                } else {
                    assertEquals(expectedLocation, idx.getLocation(ledgerId, entryId));
                }
                expectedLocation++;
            }
        }

        idx.close();
    }

    // this tests if a ledger is added after it has been deleted
    @Test
    public void addLedgerAfterDeleteTest() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, 0, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        idx.delete(40313);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);
        idx.addLocation(40312, 3, 4);

        idx.removeOffsetFromDeletedLedgers();

        assertEquals(0, idx.getLocation(40313, 11));
        assertEquals(0, idx.getLocation(40313, 12));

        idx.close();
    }

    // test non exist entry
    @Test
    public void testDeleteSpecialEntry() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                                                        tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add some dummy indexes
        idx.addLocation(40312, -1, 1);
        idx.addLocation(40313, 10, 2);
        idx.addLocation(40320, 0, 3);

        // Add more indexes in a different batch
        idx.addLocation(40313, 11, 5);
        idx.addLocation(40313, 12, 6);
        idx.addLocation(40320, 1, 7);

        // delete a non exist entry
        idx.delete(40312);
        idx.removeOffsetFromDeletedLedgers();

        // another delete entry operation shouldn't effected
        idx.delete(40313);
        idx.removeOffsetFromDeletedLedgers();
        assertEquals(0, idx.getLocation(40312, 10));
    }

    @Test
    public void testGetLastEntryInLedgerCache() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        // Add entries for ledger 1
        idx.addLocation(1, 0, 100);
        idx.addLocation(1, 1, 101);
        idx.addLocation(1, 2, 102);

        // Add entries for ledger 2
        idx.addLocation(2, 0, 200);
        idx.addLocation(2, 5, 205);

        // First call should hit RocksDB and populate cache
        assertEquals(2, idx.getLastEntryInLedger(1));
        assertEquals(5, idx.getLastEntryInLedger(2));

        // Second call should hit cache and return same result
        assertEquals(2, idx.getLastEntryInLedger(1));
        assertEquals(5, idx.getLastEntryInLedger(2));

        // Adding a newer entry should update cache
        idx.addLocation(1, 10, 110);
        assertEquals(10, idx.getLastEntryInLedger(1));

        // Delete should invalidate cache
        idx.delete(1);
        try {
            idx.getLastEntryInLedger(1);
            fail("Should have thrown NoEntryException");
        } catch (Bookie.NoEntryException e) {
            // expected
        }

        // Ledger 2 should still work
        assertEquals(5, idx.getLastEntryInLedger(2));

        idx.close();
    }

    /**
     * Regression test for the cache-update races between getLastEntryInLedger and addLocation,
     * and between concurrent addLocation calls. Without the CAS-loop guard, an interleaving can
     * leave a stale (lower) entryId cached after a higher one was successfully written.
     */
    @Test
    public void testGetLastEntryInLedgerCacheConcurrent() throws Exception {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), NullStatsLogger.INSTANCE);

        final long ledgerId = 42L;
        final int writers = 4;
        final int readers = 4;
        final int entriesPerWriter = 2_000;
        final AtomicLong highestWritten = new AtomicLong(-1);

        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers + readers);

        // Writers interleave entry ids from disjoint ranges so any combination is monotone-ish
        // but every writer occasionally produces both lower and higher ids than its peers.
        for (int w = 0; w < writers; w++) {
            final int writerIdx = w;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < entriesPerWriter; i++) {
                        long entryId = (long) i * writers + writerIdx;
                        idx.addLocation(ledgerId, entryId, 1000L + entryId);
                        highestWritten.accumulateAndGet(entryId, Math::max);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    done.countDown();
                }
            });
        }

        // Readers keep hammering getLastEntryInLedger to widen the race window between the
        // cache-miss read of getFloor() and the cache-populate write.
        for (int r = 0; r < readers; r++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < entriesPerWriter; i++) {
                        try {
                            idx.getLastEntryInLedger(ledgerId);
                        } catch (Bookie.NoEntryException ignored) {
                            // first few reads may race ahead of any write
                        }
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    done.countDown();
                }
            });
        }

        start.countDown();
        assertTrue(done.await(60, TimeUnit.SECONDS));
        pool.shutdown();

        // After all writers drained, the cache (if populated) must reflect the highest write.
        // We trigger one more read; this returns the cached value if any, or falls through to
        // RocksDB. Either way it must equal highestWritten.
        long expected = highestWritten.get();
        long observed = idx.getLastEntryInLedger(ledgerId);
        assertEquals("cache regressed below the highest written entry", expected, observed);

        idx.close();
    }

    @Test
    public void testEntryIndexLookupLatencyStats() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();

        TestStatsProvider statsProvider = new TestStatsProvider();
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                tmpDir.getAbsolutePath(), statsProvider.getStatsLogger("scope"));

        // Add some dummy indexes
        idx.addLocation(40313, 11, 5);

        // successful lookup
        assertEquals(5, idx.getLocation(40313, 11));
        TestStatsProvider.TestOpStatsLogger lookupEntryLocationOpStats =
                statsProvider.getOpStatsLogger("scope.lookup-entry-location");
        assertEquals(1, lookupEntryLocationOpStats.getSuccessCount());
        assertTrue(lookupEntryLocationOpStats.getSuccessAverage() > 0);

        // failed lookup
        assertEquals(0, idx.getLocation(12345, 1));
        assertEquals(1, lookupEntryLocationOpStats.getFailureCount());
        assertEquals(1, lookupEntryLocationOpStats.getSuccessCount());
    }

    private File newTmpDir() throws IOException {
        File tmpDir = File.createTempFile("bkTest", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();
        tmpDir.deleteOnExit();
        return tmpDir;
    }

    /** a late addLocation (in-flight flush/compaction) for a deleted ledger leaves a stale cache entry. */
    @Test
    public void testCacheDoesNotResurrectDeletedLedgerAfterIndexCleanup() throws Exception {
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
        idx.addLocation(7, 5, 500);
        assertEquals(5, idx.getLastEntryInLedger(7));
        idx.delete(7);
        // in-flight flush / compaction relocation writes after delete()
        idx.addLocation(7, 6, 600);
        idx.removeOffsetFromDeletedLedgers();
        // rows are gone from RocksDB
        assertEquals(0, idx.getLocation(7, 6));
        try {
            long last = idx.getLastEntryInLedger(7);
            fail("deleted ledger still reports last entry " + last);
        } catch (Bookie.NoEntryException expected) {
            // expected
        }
        idx.close();
    }

    /** Control: same without the late write. */
    @Test
    public void testDeletedLedgerAfterIndexCleanup() throws Exception {
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
        idx.addLocation(7, 5, 500);
        assertEquals(5, idx.getLastEntryInLedger(7));
        idx.delete(7);
        idx.removeOffsetFromDeletedLedgers();
        try {
            idx.getLastEntryInLedger(7);
            fail();
        } catch (Bookie.NoEntryException expected) {
            // expected
        }
        idx.close();
    }

    /** Wraps the storage so getFloor() can be paused after it has read RocksDB. */
    private KeyValueStorageFactory pausingFactory(CountDownLatch readDone, CountDownLatch release,
                                                  AtomicReference<Thread> target) {
        return (base, sub, type, conf) -> {
            KeyValueStorage real = KeyValueStorageRocksDB.factory.newKeyValueStorage(base, sub, type, conf);
            return (KeyValueStorage) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {KeyValueStorage.class}, (proxy, m, args) -> {
                        try {
                            Object r = m.invoke(real, args);
                            if (m.getName().equals("getFloor") && Thread.currentThread() == target.get()) {
                                readDone.countDown();
                                release.await();
                            }
                            return r;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        };
    }

    /** reader read old value from RocksDB, cache gets cleared, reader then caches the old value. */
    @Test
    public void testCacheNeverRegressesAfterClearRace() throws Exception {
        ServerConfiguration conf = new ServerConfiguration();
        conf.setProperty("dbStorage_lastEntryCacheMaxSize", 20);
        CountDownLatch readDone = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> target = new AtomicReference<>();
        EntryLocationIndex idx = new EntryLocationIndex(conf, pausingFactory(readDone, release, target),
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);

        idx.addLocation(1, 3, 300);   // cache: {1:3}
        for (int l = 100; l < 125; l++) { // exceed cap -> clear(), ledger 1 evicted
            idx.addLocation(l, 0, l);
        }

        AtomicLong readerResult = new AtomicLong(-2);
        Thread reader = new Thread(() -> {
            try {
                readerResult.set(idx.getLastEntryInLedger(1));
            } catch (Exception e) {
                readerResult.set(-3);
            }
        });
        target.set(reader);
        reader.start();
        assertTrue(readDone.await(10, TimeUnit.SECONDS)); // reader holds stale value 3

        idx.addLocation(1, 9, 900);   // newer write
        for (int l = 200; l < 225; l++) { // fills the cap again -> clear(), ledger 1 evicted
            idx.addLocation(l, 0, l);
        }
        release.countDown();
        reader.join(10_000);

        assertEquals("last entry regressed to a stale cached value", 9, idx.getLastEntryInLedger(1));
        idx.close();
    }

    /** Control: same interleaving with a large cap (no clear) keeps the newer value. */
    @Test
    public void testNoClearKeepsNewest() throws Exception {
        CountDownLatch readDone = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> target = new AtomicReference<>();
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, pausingFactory(readDone, release, target),
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
        idx.addLocation(1, 3, 300);
        // fresh index over same data with empty cache is hard; emulate miss via distinct ledger
        AtomicLong readerResult = new AtomicLong(-2);
        idx.addLocation(5, 4, 400);
        Thread reader = new Thread(() -> {
            try {
                readerResult.set(idx.getLastEntryInLedger(1));
            } catch (Exception e) {
                readerResult.set(-3);
            }
        });
        reader.start();
        reader.join(10_000);
        idx.addLocation(1, 9, 900);
        assertEquals(9, idx.getLastEntryInLedger(1));
        idx.close();
    }

    /** cap values that cannot build the cache must not break index construction. */
    @Test
    public void testSmallOrInvalidCapDoesNotBreakConstruction() throws Exception {
        StringBuilder failed = new StringBuilder();
        for (long cap : new long[] {-1, 0, 1, 10, 11, 100}) {
            ServerConfiguration conf = new ServerConfiguration();
            conf.setProperty("dbStorage_lastEntryCacheMaxSize", cap);
            try {
                EntryLocationIndex idx = new EntryLocationIndex(conf, KeyValueStorageRocksDB.factory,
                        newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
                idx.addLocation(1, 3, 300);
                assertEquals(3, idx.getLastEntryInLedger(1));
                idx.addLocation(1, 8, 800);
                assertEquals(8, idx.getLastEntryInLedger(1));
                idx.delete(1);
                idx.removeOffsetFromDeletedLedgers();
                try {
                    idx.getLastEntryInLedger(1);
                    fail("cap=" + cap);
                } catch (Bookie.NoEntryException expected) {
                    // expected
                }
                idx.close();
            } catch (IllegalArgumentException e) {
                failed.append(cap).append(' ');
            }
        }
        assertEquals("caps that failed to construct the index", "", failed.toString());
    }

    /** last-entry visible from the index before the batch is flushed to RocksDB. */
    @Test
    public void testLastEntryNotReportedBeforeBatchFlush() throws Exception {
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
        try (KeyValueStorage.Batch batch = idx.newBatch()) {
            idx.addLocation(batch, 1, 3, 300);
            // not flushed: location lookup finds nothing, so last entry must not claim entry 3
            long loc = idx.getLocation(1, 3);
            assertEquals(0, loc);
            try {
                long last = idx.getLastEntryInLedger(1);
                fail("reported last entry " + last + " whose location is " + loc);
            } catch (Bookie.NoEntryException expected) {
                // expected
            }
            batch.flush();
            assertEquals(3, idx.getLastEntryInLedger(1));
            assertEquals(300, idx.getLocation(1, 3));
        }
        idx.close();
    }

    /** A special entry -1 must never make the cache throw (NoEntryException is the pre-existing behaviour). */
    @Test
    public void testSpecialNegativeEntryDoesNotBreakCache() throws Exception {
        EntryLocationIndex idx = new EntryLocationIndex(serverConfiguration, KeyValueStorageRocksDB.factory,
                newTmpDir().getAbsolutePath(), NullStatsLogger.INSTANCE);
        idx.addLocation(9, -1, 10);
        idx.addLocation(9, 4, 40);
        assertEquals(4, idx.getLastEntryInLedger(9));
        assertEquals(4, idx.getLastEntryInLedger(9));
        idx.close();
    }
}

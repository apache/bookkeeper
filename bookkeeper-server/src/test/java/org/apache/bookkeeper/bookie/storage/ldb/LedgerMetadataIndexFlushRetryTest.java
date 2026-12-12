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
package org.apache.bookkeeper.bookie.storage.ldb;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Exercises retries against a real RocksDB with single-operation faults. */
public class LedgerMetadataIndexFlushRetryTest {
    private static final byte[] KEY = "master-key".getBytes(StandardCharsets.UTF_8);
    private static final byte[] NEW_KEY = "new-master-key".getBytes(StandardCharsets.UTF_8);

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();
    private ServerConfiguration conf;
    private LedgerMetadataIndex index;
    private KeyValueStorage db;
    private String basePath;

    @Before
    public void setUp() throws Exception {
        basePath = temporaryFolder.newFolder("index").getAbsolutePath();
        conf = TestBKConfiguration.newServerConfiguration();
        KeyValueStorageFactory factory = (base, name, type, configuration) -> {
            db = spy(KeyValueStorageRocksDB.factory.newKeyValueStorage(base, name, type, configuration));
            return db;
        };
        index = new LedgerMetadataIndex(conf, factory, basePath, NullStatsLogger.INSTANCE);
    }

    @After
    public void tearDown() throws Exception {
        if (index != null) {
            index.close();
        }
    }

    @Test
    public void retriesFailedPutBeforeLaterUpdatesToSameLedger() throws Exception {
        AtomicInteger puts = new AtomicInteger();
        doAnswer(invocation -> {
            if (puts.incrementAndGet() == 2) {
                throw new IOException("injected put failure");
            }
            return invocation.callRealMethod();
        }).when(db).put(any(byte[].class), any(byte[].class));
        index.setMasterKey(1, KEY);
        index.setMasterKey(2, KEY);
        assertThrows(IOException.class, () -> index.flush());
        index.setFenced(1);
        index.flush();
        reopen();
        assertTrue(index.get(1).isFenced());
        assertArrayEquals(KEY, index.get(2).getMasterKey());
    }

    @Test
    public void retriesSyncWithoutNewUpdates() throws Exception {
        doThrow(new IOException("injected sync failure")).doCallRealMethod().when(db).sync();
        index.setMasterKey(1, KEY);
        assertThrows(IOException.class, () -> index.flush());
        index.flush();
        index.flush();
        verify(db, times(2)).sync();
        reopen();
        assertArrayEquals(KEY, index.get(1).getMasterKey());
    }

    @Test
    public void repeatedSyncFailuresPreserveMasterKeyAndExplicitLac() throws Exception {
        byte[] lac = {7, 3, 2, 1};
        index.set(1, new LedgerData().setExists(true).setFenced(true).setMasterKey(KEY).setExplicitLac(lac));
        doThrow(new IOException("first sync failure"))
                .doThrow(new IOException("second sync failure")).doCallRealMethod().when(db).sync();
        assertThrows(IOException.class, () -> index.flush());
        assertThrows(IOException.class, () -> index.flush());
        index.flush();
        reopen();
        assertArrayEquals(KEY, index.get(1).getMasterKey());
        assertArrayEquals(lac, index.get(1).getExplicitLac());
    }

    @Test
    public void deletedLedgerIsNotRestoredByFailedBatch() throws Exception {
        doThrow(new IOException("injected sync failure")).doCallRealMethod().when(db).sync();
        index.setMasterKey(1, KEY);
        assertThrows(IOException.class, () -> index.flush());
        index.delete(1);
        index.removeDeletedLedgers();
        index.flush();
        reopen();
        assertThrows(Bookie.NoLedgerException.class, () -> index.get(1));
    }

    @Test
    public void deletedAndRecreatedLedgerKeepsNewMetadata() throws Exception {
        doThrow(new IOException("injected sync failure")).doCallRealMethod().when(db).sync();
        index.setMasterKey(1, KEY);
        assertThrows(IOException.class, () -> index.flush());
        index.delete(1);
        index.setMasterKey(1, NEW_KEY);
        index.flush();
        reopen();
        assertArrayEquals(NEW_KEY, index.get(1).getMasterKey());
    }

    @Test
    public void metadataUpdatesDoNotWaitForSync() throws Exception {
        CountDownLatch syncStarted = new CountDownLatch(1);
        CountDownLatch releaseSync = new CountDownLatch(1);
        doAnswer(invocation -> {
            syncStarted.countDown();
            if (!releaseSync.await(10, TimeUnit.SECONDS)) {
                throw new IOException("timed out waiting to release sync");
            }
            return invocation.callRealMethod();
        }).when(db).sync();
        index.setMasterKey(1, KEY);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> flush = executor.submit(() -> {
                index.flush();
                return null;
            });
            assertTrue(syncStarted.await(10, TimeUnit.SECONDS));
            Future<?> update = executor.submit(() -> {
                index.setFenced(1);
                return null;
            });
            update.get(5, TimeUnit.SECONDS);
            releaseSync.countDown();
            flush.get(10, TimeUnit.SECONDS);
            index.flush();
            reopen();
            assertTrue(index.get(1).isFenced());
        } finally {
            releaseSync.countDown();
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private void reopen() throws Exception {
        index.close();
        index = new LedgerMetadataIndex(conf, KeyValueStorageRocksDB.factory, basePath, NullStatsLogger.INSTANCE);
    }
}

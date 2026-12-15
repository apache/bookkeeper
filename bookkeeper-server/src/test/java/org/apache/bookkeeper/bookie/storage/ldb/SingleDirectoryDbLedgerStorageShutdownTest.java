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

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.bookie.GarbageCollectorThread;
import org.apache.bookkeeper.bookie.TestBookieImpl;
import org.apache.bookkeeper.bookie.storage.EntryLogger;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests that {@link SingleDirectoryDbLedgerStorage#shutdown()} keeps releasing resources after a failure.
 */
public class SingleDirectoryDbLedgerStorageShutdownTest {

    private File tmpDir;
    private SingleDirectoryDbLedgerStorage storage;
    private final Map<String, Object> originals = new HashMap<>();

    private EntryLogger entryLogger;
    private LedgerMetadataIndex ledgerIndex;
    private EntryLocationIndex entryLocationIndex;
    private WriteCache writeCache;
    private WriteCache writeCacheBeingFlushed;
    private ReadCache readCache;
    private GarbageCollectorThread gcThread;
    private ScheduledExecutorService cleanupExecutor;
    private ExecutorService executor;

    private static final String[] REPLACED_FIELDS = {
        "entryLogger", "ledgerIndex", "entryLocationIndex", "writeCache",
        "writeCacheBeingFlushed", "readCache", "gcThread", "cleanupExecutor", "executor"
    };

    @Before
    public void setup() throws Exception {
        tmpDir = File.createTempFile("singleDirShutdown", ".dir");
        tmpDir.delete();
        tmpDir.mkdir();

        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        conf.setGcWaitTime(1000);
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setLedgerDirNames(new String[] { tmpDir.toString() });
        TestBookieImpl bookie = new TestBookieImpl(conf);
        storage = ((DbLedgerStorage) bookie.getLedgerStorage()).getLedgerStorageList().get(0);

        for (String name : REPLACED_FIELDS) {
            originals.put(name, getField(name).get(storage));
        }

        entryLogger = mock(EntryLogger.class);
        ledgerIndex = mock(LedgerMetadataIndex.class);
        entryLocationIndex = mock(EntryLocationIndex.class);
        writeCache = mock(WriteCache.class);
        writeCacheBeingFlushed = mock(WriteCache.class);
        readCache = mock(ReadCache.class);
        gcThread = mock(GarbageCollectorThread.class);
        cleanupExecutor = mock(ScheduledExecutorService.class);
        executor = mock(ExecutorService.class);

        when(writeCache.isEmpty()).thenReturn(true);
        when(cleanupExecutor.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);

        replaceField("entryLogger", entryLogger);
        replaceField("ledgerIndex", ledgerIndex);
        replaceField("entryLocationIndex", entryLocationIndex);
        replaceField("writeCache", writeCache);
        replaceField("writeCacheBeingFlushed", writeCacheBeingFlushed);
        replaceField("readCache", readCache);
        replaceField("gcThread", gcThread);
        replaceField("cleanupExecutor", cleanupExecutor);
        replaceField("executor", executor);
    }

    @After
    public void teardown() throws Exception {
        for (Map.Entry<String, Object> entry : originals.entrySet()) {
            replaceField(entry.getKey(), entry.getValue());
        }
        storage.shutdown();
        tmpDir.delete();
    }

    private static Field getField(String name) throws Exception {
        Field field = SingleDirectoryDbLedgerStorage.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private void replaceField(String name, Object value) throws Exception {
        getField(name).set(storage, value);
    }

    @Test
    public void testCloseFailureDoesNotSkipLaterReleases() throws Exception {
        doThrow(new IOException("close failed")).when(ledgerIndex).close();

        storage.shutdown();

        verify(entryLogger).close();
        verify(entryLocationIndex).close();
        verify(writeCache).close();
        verify(writeCacheBeingFlushed).close();
        verify(readCache).close();
        verify(executor).shutdown();
    }

    @Test
    public void testFlushFailureDoesNotSkipLaterReleases() throws Exception {
        when(writeCache.isEmpty()).thenReturn(false);
        KeyValueStorage.Batch batch = mock(KeyValueStorage.Batch.class);
        when(entryLocationIndex.newBatch()).thenReturn(batch);
        doThrow(new IOException("flush failed")).when(entryLogger).flush();

        storage.shutdown();

        verify(gcThread).shutdown();
        verify(entryLogger).close();
        verify(cleanupExecutor).shutdown();
        verify(ledgerIndex).close();
        verify(entryLocationIndex).close();
        verify(writeCache).close();
        verify(writeCacheBeingFlushed).close();
        verify(readCache).close();
        verify(executor).shutdown();
    }

    @Test
    public void testInterruptedAwaitTerminationStillReleasesRemainingResources() throws Exception {
        when(cleanupExecutor.awaitTermination(anyLong(), any(TimeUnit.class)))
                .thenThrow(new InterruptedException("interrupted"));
        try {
            storage.shutdown();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        verify(entryLogger).close();
        verify(ledgerIndex).close();
        verify(entryLocationIndex).close();
        verify(writeCache).close();
        verify(writeCacheBeingFlushed).close();
        verify(readCache).close();
        verify(executor).shutdown();
    }

    @Test
    public void testInterruptedGcShutdownStillReleasesRemainingResources() throws Exception {
        doThrow(new InterruptedException("interrupted")).when(gcThread).shutdown();
        try {
            storage.shutdown();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        verify(entryLogger, never()).close();
        verify(ledgerIndex, never()).close();
        verify(entryLocationIndex, never()).close();
        verify(cleanupExecutor).shutdown();
        verify(writeCache).close();
        verify(writeCacheBeingFlushed).close();
        verify(readCache).close();
        verify(executor).shutdown();
    }

    @Test
    public void testInterruptedCloseRestoresFlag() throws Exception {
        // EntryLogger.close() only declares IOException, so throw the interrupt from an answer
        doAnswer(invocation -> {
            throw new InterruptedException("interrupted");
        }).when(entryLogger).close();

        try {
            storage.shutdown();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        verify(ledgerIndex).close();
        verify(entryLocationIndex).close();
        verify(writeCache).close();
        verify(writeCacheBeingFlushed).close();
        verify(readCache).close();
        verify(executor).shutdown();
    }
}

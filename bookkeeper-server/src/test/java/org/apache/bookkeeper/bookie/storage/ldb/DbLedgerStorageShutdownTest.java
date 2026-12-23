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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.google.common.collect.Lists;
import java.lang.reflect.Field;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.Test;

/**
 * Unit tests for {@link DbLedgerStorage#shutdown()}.
 */
public class DbLedgerStorageShutdownTest {

    /**
     * An InterruptedException from one ledger storage's shutdown must not skip the
     * remaining releases: the other ledger storages and the two entry logger executors
     * must still be shut down, and the interrupt flag must be restored.
     */
    @Test
    public void testShutdownReleasesRemainingStoragesAndExecutorsWhenInterrupted() throws Exception {
        DbLedgerStorage storage = new DbLedgerStorage();

        SingleDirectoryDbLedgerStorage interruptedStorage = mock(SingleDirectoryDbLedgerStorage.class);
        SingleDirectoryDbLedgerStorage secondStorage = mock(SingleDirectoryDbLedgerStorage.class);
        // The first storage's shutdown wait is interrupted: a real wait throws
        // InterruptedException and clears the interrupt flag, so the stub only throws.
        doThrow(new InterruptedException("interrupted while shutting down")).when(interruptedStorage).shutdown();

        ExecutorService entryLoggerWriteExecutor = Executors.newSingleThreadExecutor();
        ExecutorService entryLoggerFlushExecutor = Executors.newSingleThreadExecutor();

        setField(storage, "ledgerStorageList", Lists.newArrayList(interruptedStorage, secondStorage));
        setField(storage, "entryLoggerWriteExecutor", entryLoggerWriteExecutor);
        setField(storage, "entryLoggerFlushExecutor", entryLoggerFlushExecutor);

        try {
            storage.shutdown();
            // The interrupt is remembered by restoring the interrupt flag.
            assertTrue("the interrupt flag should be restored", Thread.currentThread().isInterrupted());
        } finally {
            // Do not leak the interrupt state into the rest of the test run.
            Thread.interrupted();
        }

        // The remaining storage must still be shut down ...
        verify(secondStorage).shutdown();
        // ... and both entry logger executors must be shut down.
        assertTrue("entry logger write executor should be shut down",
                   entryLoggerWriteExecutor.isShutdown());
        assertTrue("entry logger flush executor should be shut down",
                   entryLoggerFlushExecutor.isShutdown());
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = DbLedgerStorage.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.ExitCode;
import org.apache.bookkeeper.bookie.UncleanShutdownDetection;
import org.apache.bookkeeper.bookie.UncleanShutdownDetectionImpl;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

public class DbLedgerStorageEntryLogFlushFailureE2ETest extends BookKeeperClusterTestCase {
    private static final byte[] PASSWD = "passwd".getBytes(UTF_8);

    public DbLedgerStorageEntryLogFlushFailureE2ETest() {
        super(1);
        baseConf.setLedgerStorageClass(FailOnFlushDbLedgerStorage.class.getName());
        baseConf.setFlushInterval(60000);
        baseConf.setGcWaitTime(60000);
        baseConf.setProperty(DbLedgerStorage.WRITE_CACHE_MAX_SIZE_MB, 1);
        baseConf.setProperty(DbLedgerStorage.MAX_THROTTLE_TIME_MILLIS, 1000);
        baseClientConf.setAddEntryTimeout(5);
    }

    @Test
    public void testClientWriteFailsAndBookieShutsDownAfterEntryLogFlushFailure() throws Exception {
        BookieImpl bookie = (BookieImpl) serverByIndex(0).getBookie();
        LedgerHandle lh = bkc.createLedger(1, 1, 1, DigestType.CRC32, PASSWD);
        byte[] payload = new byte[100 * 1024];
        BKException clientFailure = null;

        FailOnFlushDbLedgerStorage.injectFailureOnNextFlush();
        try {
            for (int i = 0; i < 20; i++) {
                try {
                    lh.addEntry(payload);
                } catch (BKException e) {
                    clientFailure = e;
                    break;
                }
            }

            assertNotNull(clientFailure, "Client should observe a write failure after the entry log flush failure");
            FailOnFlushDbLedgerStorage.resetFailure();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertFalse(bookie.isRunning(), "Bookie should be shut down after entry log flush failure"));
        } finally {
            FailOnFlushDbLedgerStorage.resetFailure();
        }
    }

    @Test
    public void testFinalFlushFailureKeepsDirtyMarkerAndFailureExitCode() throws Exception {
        BookieServer server = serverByIndex(0);
        BookieImpl bookie = (BookieImpl) server.getBookie();
        UncleanShutdownDetection marker = new UncleanShutdownDetectionImpl(bookie.getLedgerDirsManager());
        try (LedgerHandle ledger = bkc.createLedger(1, 1, 1, DigestType.CRC32, PASSWD)) {
            assertEquals(0L, ledger.addEntry(new byte[] {1}));
        }
        assertTrue(marker.lastShutdownWasUnclean());
        FailOnFlushDbLedgerStorage.injectFailureOnNextFlush();
        try {
            server.shutdown();
            assertEquals(ExitCode.BOOKIE_EXCEPTION, server.getExitCode());
            assertEquals(ExitCode.BOOKIE_EXCEPTION, bookie.getExitCode());
            assertTrue(marker.lastShutdownWasUnclean(),
                    "A failed final flush must retain the unclean-shutdown marker");
        } finally {
            FailOnFlushDbLedgerStorage.resetFailure();
        }
    }
}

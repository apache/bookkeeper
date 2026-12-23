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
package org.apache.bookkeeper.client;

import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.bookie.BookieException;
import org.apache.bookkeeper.bookie.TestBookieImpl;
import org.apache.bookkeeper.client.BKException.Code;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unit tests for batch reading.
 */
public class TestBatchedRead extends BookKeeperClusterTestCase {

    private static final Logger LOG = LoggerFactory.getLogger(TestBatchedRead.class);

    final DigestType digestType;
    final byte[] passwd = "sequence-read".getBytes();

    public TestBatchedRead() {
        super(6);
        baseClientConf.setUseV2WireProtocol(true);
        this.digestType = DigestType.CRC32;
    }

    long getLedgerToRead(int ensemble, int writeQuorum, int ackQuorum, int numEntries)
            throws Exception {
        LedgerHandle lh = bkc.createLedger(ensemble, writeQuorum, ackQuorum, digestType, passwd);
        for (int i = 0; i < numEntries; i++) {
            lh.addEntry(("" + i).getBytes());
        }
        lh.close();
        return lh.getId();
    }

    BatchedReadOp createReadOp(LedgerHandle lh, long startEntry, int count) {
        return new BatchedReadOp(lh, bkc.getClientCtx(), startEntry, count, 1024 * count, false);
    }

    BatchedReadOp createRecoveryReadOp(LedgerHandle lh, long startEntry, int count) {
        return new BatchedReadOp(lh, bkc.getClientCtx(), startEntry, count, 1024 * count, true);
    }

    @Test
    public void testNormalRead() throws Exception {
        int numEntries = 10;
        long id = getLedgerToRead(5, 5, 2, numEntries);
        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        //read single entry
        for (int i = 0; i < numEntries; i++) {
            BatchedReadOp readOp = createReadOp(lh, i, 1);
            readOp.submit();
            Iterator<LedgerEntry> entries = readOp.future().get().iterator();
            assertTrue(entries.hasNext());
            LedgerEntry entry = entries.next();
            assertNotNull(entry);
            assertEquals(i, Integer.parseInt(new String(entry.getEntryBytes())));
            entry.close();
            assertFalse(entries.hasNext());
        }

        // read multiple entries
        BatchedReadOp readOp = createReadOp(lh, 0, numEntries);
        readOp.submit();
        Iterator<LedgerEntry> iterator = readOp.future().get().iterator();

        int numReads = 0;
        while (iterator.hasNext()) {
            LedgerEntry entry = iterator.next();
            assertNotNull(entry);
            assertEquals(numReads, Integer.parseInt(new String(entry.getEntryBytes())));
            entry.close();
            ++numReads;
        }
        assertEquals(numEntries, numReads);
        lh.close();
    }

    @Test
    public void testReadWhenEnsembleNotEqualWQ() throws Exception {
        int numEntries = 10;
        long id = getLedgerToRead(5, 2, 2, numEntries);
        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        //read single entry
        for (int i = 0; i < numEntries; i++) {
            BatchedReadOp readOp = createReadOp(lh, i, 1);
            readOp.submit();
            Iterator<LedgerEntry> entries = readOp.future().get().iterator();
            assertTrue(entries.hasNext());
            LedgerEntry entry = entries.next();
            assertNotNull(entry);
            assertEquals(i, Integer.parseInt(new String(entry.getEntryBytes())));
            entry.close();
            assertFalse(entries.hasNext());
        }

        // read multiple entries, because the ensemble is not equals with write quorum, the return entries
        // will less than max count.
        for (int i = 0; i < numEntries; i++) {
            BatchedReadOp readOp = createReadOp(lh, i, numEntries);
            readOp.submit();
            Iterator<LedgerEntry> entries = readOp.future().get().iterator();
            assertTrue(entries.hasNext());
            LedgerEntry entry = entries.next();
            assertNotNull(entry);
            assertEquals(i, Integer.parseInt(new String(entry.getEntryBytes())));
            entry.close();
            assertFalse(entries.hasNext());
        }
        lh.close();
    }

    @Test
    public void testBatchReadUnconfirmedWithInvalidCountWithoutBatchRead() throws Exception {
        // Without batch read, a non-positive maxCount used to produce lastEntry < startEntry and the
        // callback was never invoked. It must fail fast with IncorrectParameterException instead.
        ClientConfiguration conf = new ClientConfiguration(baseClientConf);
        conf.setBatchReadEnabled(false);
        conf.setMetadataServiceUri(metadataServiceUri);
        try (BookKeeper noBatchBk = new BookKeeper(conf)) {
            LedgerHandle lh = noBatchBk.createLedger(3, 3, 2, digestType, passwd);
            for (int i = 0; i < 5; i++) {
                lh.addEntry(("" + i).getBytes());
            }

            for (int maxCount : new int[] {0, -1}) {
                CompletableFuture<Integer> rc = new CompletableFuture<>();
                lh.asyncBatchReadUnconfirmedEntries(0, maxCount, 5 * 1024 * 1024,
                        (code, ignoredLh, seq, ctx) -> rc.complete(code), null);
                assertEquals(BKException.Code.IncorrectParameterException, rc.get(30, TimeUnit.SECONDS).intValue());
            }
            lh.close();
        }
    }

    @Test
    public void testBatchReadUnconfirmedWithoutBatchReadReadsValidCount() throws Exception {
        ClientConfiguration conf = new ClientConfiguration(baseClientConf);
        conf.setBatchReadEnabled(false);
        conf.setMetadataServiceUri(metadataServiceUri);
        try (BookKeeper noBatchBk = new BookKeeper(conf)) {
            LedgerHandle lh = noBatchBk.createLedger(3, 3, 2, digestType, passwd);
            for (int i = 0; i < 5; i++) {
                lh.addEntry(("" + i).getBytes());
            }

            CompletableFuture<Integer> rc = new CompletableFuture<>();
            CompletableFuture<Integer> count = new CompletableFuture<>();
            lh.asyncBatchReadUnconfirmedEntries(0, 3, 5 * 1024 * 1024, (code, ignoredLh, seq, ctx) -> {
                int n = 0;
                while (seq != null && seq.hasMoreElements()) {
                    seq.nextElement();
                    n++;
                }
                count.complete(n);
                rc.complete(code);
            }, null);
            assertEquals(BKException.Code.OK, rc.get(30, TimeUnit.SECONDS).intValue());
            assertEquals(3, count.get().intValue());
            lh.close();
        }
    }

    @Test
    public void testBatchReadUnconfirmedRejectsInvalidParameters() throws Exception {
        // Each invalid argument must complete the callback exactly once with IncorrectParameterException,
        // with and without batch read, and must not go on to issue a read after reporting the error.
        for (boolean batchReadEnabled : new boolean[] {true, false}) {
            ClientConfiguration conf = new ClientConfiguration(baseClientConf);
            conf.setBatchReadEnabled(batchReadEnabled);
            conf.setMetadataServiceUri(metadataServiceUri);
            try (BookKeeper client = new BookKeeper(conf)) {
                LedgerHandle lh = client.createLedger(3, 3, 2, digestType, passwd);
                for (int i = 0; i < 5; i++) {
                    lh.addEntry(("" + i).getBytes());
                }

                long[][] invalid = {{-1, 5, 1024}, {0, -1, 1024}, {0, 5, -1}};
                for (long[] args : invalid) {
                    List<Integer> codes = new CopyOnWriteArrayList<>();
                    lh.asyncBatchReadUnconfirmedEntries(args[0], (int) args[1], args[2],
                            (code, ignoredLh, seq, ctx) -> codes.add(code), null);
                    // the error is reported synchronously; wait a little for a stray second callback
                    Thread.sleep(200);
                    assertEquals(Collections.singletonList(BKException.Code.IncorrectParameterException), codes);
                }
                lh.close();
            }
        }
    }

    private static <T> void expectFail(CompletableFuture<T> future, int expectedRc) {
        try {
            result(future);
            fail("Expect to fail");
        } catch (Exception e) {
            assertTrue(e instanceof BKException);
            BKException bke = (BKException) e;
            assertEquals(expectedRc, bke.getCode());
        }
    }

    @Test
    public void testReadMissingEntries() throws Exception {
        int numEntries = 10;

        long id = getLedgerToRead(5, 5, 2, numEntries);
        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        // read single entry
        BatchedReadOp readOp = createReadOp(lh, 10, 1);
        readOp.submit();
        expectFail(readOp.future(), Code.NoSuchEntryException);

        // read multiple entries
        readOp = createReadOp(lh, 8, 3);
        readOp.submit();

        int index = 8;
        int numReads = 0;
        Iterator<LedgerEntry> iterator = readOp.future().get().iterator();
        while (iterator.hasNext()) {
            LedgerEntry entry = iterator.next();
            assertNotNull(entry);
            assertEquals(index, Integer.parseInt(new String(entry.getEntryBytes())));
            entry.close();
            ++index;
            ++numReads;
        }
        assertEquals(2, numReads);
        lh.close();
    }

    @Test
    public void testFailRecoveryReadMissingEntryImmediately() throws Exception {
        int numEntries = 1;

        long id = getLedgerToRead(5, 5, 3, numEntries);

        ClientConfiguration newConf = new ClientConfiguration()
            .setReadEntryTimeout(30000);
        newConf.setMetadataServiceUri(zkUtil.getMetadataServiceUri());
        BookKeeper newBk = new BookKeeper(newConf);

        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        List<BookieId> ensemble = lh.getLedgerMetadata().getEnsembleAt(10);
        CountDownLatch latch1 = new CountDownLatch(1);
        CountDownLatch latch2 = new CountDownLatch(1);
        // sleep two bookie
        sleepBookie(ensemble.get(0), latch1);
        sleepBookie(ensemble.get(1), latch2);

        BatchedReadOp readOp = createRecoveryReadOp(lh, 10, 1);
        readOp.submit();
        // would fail immediately if found missing entries don't cover ack quorum
        expectFail(readOp.future(), Code.NoSuchEntryException);
        latch1.countDown();
        latch2.countDown();

        lh.close();
        newBk.close();
    }

    @Test
    public void testReadWithFailedBookies() throws Exception {
        int numEntries = 10;

        long id = getLedgerToRead(5, 3, 3, numEntries);

        ClientConfiguration newConf = new ClientConfiguration()
            .setReadEntryTimeout(30000);
        newConf.setMetadataServiceUri(zkUtil.getMetadataServiceUri());
        BookKeeper newBk = new BookKeeper(newConf);

        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        List<BookieId> ensemble = lh.getLedgerMetadata().getEnsembleAt(5);
        // kill two bookies
        killBookie(ensemble.get(0));
        killBookie(ensemble.get(1));

        // read multiple entries, because the ensemble is not equals with write quorum, the return entries
        // will less than max count.
        int numReads = 0;
        for (int i = 0; i < numEntries;) {
            BatchedReadOp readOp = createReadOp(lh, i, numEntries);
            readOp.submit();
            Iterator<LedgerEntry> entries = readOp.future().get().iterator();
            if (!entries.hasNext()) {
                i++;
                continue;
            }
            while (entries.hasNext()) {
                LedgerEntry entry = entries.next();
                assertNotNull(entry);
                assertEquals(i, Integer.parseInt(new String(entry.getEntryBytes())));
                entry.close();
                i++;
                numReads++;
            }
        }
        assertEquals(10, numReads);
        lh.close();
        newBk.close();
    }

    @Test
    public void testReadFailureWithFailedBookies() throws Exception {
        int numEntries = 10;

        long id = getLedgerToRead(5, 3, 3, numEntries);

        ClientConfiguration newConf = new ClientConfiguration()
            .setReadEntryTimeout(30000);
        newConf.setMetadataServiceUri(zkUtil.getMetadataServiceUri());
        BookKeeper newBk = new BookKeeper(newConf);

        LedgerHandle lh = bkc.openLedger(id, digestType, passwd);

        List<BookieId> ensemble = lh.getLedgerMetadata().getEnsembleAt(5);
        // kill two bookies
        killBookie(ensemble.get(0));
        killBookie(ensemble.get(1));
        killBookie(ensemble.get(2));

        // read multiple entries
        BatchedReadOp readOp = createReadOp(lh, 0,  numEntries);
        readOp.submit();
        expectFail(readOp.future(), Code.BookieHandleNotAvailableException);

        lh.close();
        newBk.close();
    }

    @Test
    public void testDigestMismatchRetriesNextReplicaAndCompletes() throws Exception {
        ClientConfiguration conf = new ClientConfiguration(baseClientConf)
                .setUseV2WireProtocol(true)
                .setReorderReadSequenceEnabled(false)
                .setMetadataServiceUri(zkUtil.getMetadataServiceUri());

        try (BookKeeperTestClient bk = new BookKeeperTestClient(conf)) {
            byte[] data = "batch-digest-data".getBytes(StandardCharsets.UTF_8);
            LedgerHandle writer = bk.createLedger(3, 3, 2, digestType, passwd);
            writer.addEntry(data);
            long ledgerId = writer.getId();
            BookieId corruptReplica = writer.getLedgerMetadata().getAllEnsembles().get(0L).get(0);
            writer.close();

            ServerConfiguration corruptConf = killBookie(corruptReplica);
            startAndAddBookie(corruptConf, new CorruptReadBookie(corruptConf));

            LedgerHandle reader = bk.openLedger(ledgerId, digestType, passwd);
            BatchedReadOp readOp = new BatchedReadOp(reader, bk.getClientCtx(), 0, 1, 1024, false);
            readOp.submit();

            Iterator<LedgerEntry> entries = readOp.future().get().iterator();
            assertTrue(entries.hasNext());
            LedgerEntry entry = entries.next();
            assertArrayEquals(data, entry.getEntryBytes());
            entry.close();
            assertFalse(entries.hasNext());
            reader.close();
        }
    }

    @Test
    public void testDigestMismatchAfterPartialVerificationReturnsVerifiedPrefix() throws Exception {
        ClientConfiguration conf = new ClientConfiguration(baseClientConf)
                .setUseV2WireProtocol(true)
                .setReorderReadSequenceEnabled(false)
                .setMetadataServiceUri(zkUtil.getMetadataServiceUri());

        try (BookKeeperTestClient bk = new BookKeeperTestClient(conf)) {
            byte[] entry0 = "batch-digest-entry-0".getBytes(StandardCharsets.UTF_8);
            byte[] entry1 = "batch-digest-entry-1".getBytes(StandardCharsets.UTF_8);
            LedgerHandle writer = bk.createLedger(3, 3, 2, digestType, passwd);
            writer.addEntry(entry0);
            writer.addEntry(entry1);
            long ledgerId = writer.getId();
            List<BookieId> ensemble = writer.getLedgerMetadata().getAllEnsembles().get(0L);
            BookieId corruptReplica = ensemble.get(0);
            writer.close();

            CountDownLatch corruptReadLatch = new CountDownLatch(1);
            ServerConfiguration corruptConf = killBookie(corruptReplica);
            startAndAddBookie(corruptConf, new CorruptReadBookie(corruptConf, 1L, corruptReadLatch));

            LedgerHandle reader = bk.openLedger(ledgerId, digestType, passwd);
            BatchedReadOp readOp = new BatchedReadOp(reader, bk.getClientCtx(), 0, 2, 2048, false);
            readOp.submit();

            assertTrue(corruptReadLatch.await(10, TimeUnit.SECONDS),
                    "corrupt replica did not read the corrupted entry");
            Iterator<LedgerEntry> entries = readOp.future().get(10, TimeUnit.SECONDS).iterator();
            assertTrue(entries.hasNext());
            LedgerEntry first = entries.next();
            assertArrayEquals(entry0, first.getEntryBytes());
            first.close();
            assertFalse(entries.hasNext());
            reader.close();
        }
    }

    static class CorruptReadBookie extends TestBookieImpl {
        private final long corruptEntryId;
        private final CountDownLatch corruptReadLatch;

        CorruptReadBookie(ServerConfiguration conf) throws Exception {
            this(conf, -1L, null);
        }

        CorruptReadBookie(ServerConfiguration conf, long corruptEntryId, CountDownLatch corruptReadLatch)
                throws Exception {
            super(conf);
            this.corruptEntryId = corruptEntryId;
            this.corruptReadLatch = corruptReadLatch;
        }

        @Override
        public ByteBuf readEntry(long ledgerId, long entryId)
                throws IOException, Bookie.NoLedgerException, BookieException {
            ByteBuf localBuf = super.readEntry(ledgerId, entryId);
            if (corruptEntryId < 0 || corruptEntryId == entryId) {
                for (int i = 0; i < localBuf.capacity(); i++) {
                    localBuf.setByte(i, 0);
                }
                if (corruptReadLatch != null) {
                    corruptReadLatch.countDown();
                }
            }
            return localBuf;
        }
    }
}

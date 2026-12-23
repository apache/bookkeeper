/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.distributedlog;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.feature.SettableFeatureProvider;
import org.apache.bookkeeper.stats.AlertStatsLogger;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.distributedlog.common.util.PermitLimiter;
import org.apache.distributedlog.exceptions.BKTransmitException;
import org.apache.distributedlog.exceptions.EndOfStreamException;
import org.apache.distributedlog.exceptions.WriteCancelledException;
import org.apache.distributedlog.exceptions.WriteException;
import org.apache.distributedlog.exceptions.ZKException;
import org.apache.distributedlog.impl.BKNamespaceDriver;
import org.apache.distributedlog.impl.logsegment.BKLogSegmentEntryWriter;
import org.apache.distributedlog.impl.metadata.BKDLConfig;
import org.apache.distributedlog.lock.SessionLockFactory;
import org.apache.distributedlog.lock.ZKDistributedLock;
import org.apache.distributedlog.lock.ZKSessionLockFactory;
import org.apache.distributedlog.util.ConfUtils;
import org.apache.distributedlog.util.Utils;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;




/**
 * Test Case for BookKeeper Based Log Segment Writer.
 */
@CustomLog
public class TestBKLogSegmentWriter extends TestDistributedLogBase {


    private OrderedScheduler scheduler;
    private OrderedScheduler lockStateExecutor;
    private ZooKeeperClient zkc;
    private ZooKeeperClient zkc0;
    private ZooKeeper zk0;
    private BookKeeperClient bkc;

    @BeforeEach
    @Override
    public void setup() throws Exception {
        super.setup();
        scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).build();
        lockStateExecutor = OrderedScheduler.newSchedulerBuilder().numThreads(1).build();
        // build zookeeper client
        URI uri = createDLMURI("");
        zkc = TestZooKeeperClientBuilder.newBuilder(conf)
                .name("test-zkc")
                .uri(uri)
                .build();
        zkc0 = TestZooKeeperClientBuilder.newBuilder(conf)
                .name("test-zkc0")
                .uri(uri)
                .build();
        zk0 = zkc0.get();
        // build bookkeeper client
        BKDLConfig bkdlConfig = BKDLConfig.resolveDLConfig(zkc, uri);
        bkc = BookKeeperClientBuilder.newBuilder()
                .dlConfig(conf)
                .name("test-bkc")
                .ledgersPath(bkdlConfig.getBkLedgersPath())
                .zkServers(BKNamespaceDriver.getZKServersFromDLUri(uri))
                .build();
    }

    @AfterEach
    @Override
    public void teardown() throws Exception {
        if (null != bkc) {
            bkc.close();
        }
        if (null != zkc) {
            zkc.close();
        }
        if (null != zkc0) {
            zkc0.close();
        }
        if (null != lockStateExecutor) {
            lockStateExecutor.shutdown();
        }
        if (null != scheduler) {
            scheduler.shutdown();
        }
        super.teardown();
        if (null != zk0) {
            assertEquals(ZooKeeper.States.CLOSED, zk0.getState());
        }
    }

    private DistributedLogConfiguration newLocalConf() {
        DistributedLogConfiguration confLocal = new DistributedLogConfiguration();
        confLocal.addConfiguration(conf);
        return confLocal;
    }

    private ZKDistributedLock createLock(String path,
                                         ZooKeeperClient zkClient,
                                         boolean acquireLock)
            throws Exception {
        try {
            Utils.ioResult(Utils.zkAsyncCreateFullPathOptimistic(zkClient, path, new byte[0],
                    ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT));
        } catch (ZKException zke) {
            // node already exists
        }
        SessionLockFactory lockFactory = new ZKSessionLockFactory(
                zkClient,
                "test-lock",
                lockStateExecutor,
                0,
                Long.MAX_VALUE,
                conf.getZKSessionTimeoutMilliseconds(),
                NullStatsLogger.INSTANCE
        );
        ZKDistributedLock lock = new ZKDistributedLock(
                lockStateExecutor,
                lockFactory,
                path,
                Long.MAX_VALUE,
                NullStatsLogger.INSTANCE);
        if (acquireLock) {
            return Utils.ioResult(lock.asyncAcquire());
        } else {
            return lock;
        }
    }

    private void closeWriterAndLock(BKLogSegmentWriter writer,
                                    ZKDistributedLock lock)
            throws Exception {
        try {
            Utils.ioResult(writer.asyncClose());
        } finally {
            Utils.closeQuietly(lock);
        }
    }

    private void abortWriterAndLock(BKLogSegmentWriter writer,
                                    ZKDistributedLock lock)
            throws IOException {
        try {
            Utils.abort(writer, false);
        } finally {
            Utils.closeQuietly(lock);
        }
    }

    private BKLogSegmentWriter createLogSegmentWriter(DistributedLogConfiguration conf,
                                                      long logSegmentSequenceNumber,
                                                      long startTxId,
                                                      ZKDistributedLock lock) throws Exception {
        LedgerHandle lh = bkc.get().createLedger(3, 2, 2,
                BookKeeper.DigestType.CRC32, conf.getBKDigestPW().getBytes(UTF_8));
        return new BKLogSegmentWriter(
                testName,
                testName,
                conf,
                LogSegmentMetadata.LEDGER_METADATA_CURRENT_LAYOUT_VERSION,
                new BKLogSegmentEntryWriter(lh),
                lock,
                startTxId,
                logSegmentSequenceNumber,
                scheduler,
                NullStatsLogger.INSTANCE,
                NullStatsLogger.INSTANCE,
                new AlertStatsLogger(NullStatsLogger.INSTANCE, "test"),
                PermitLimiter.NULL_PERMIT_LIMITER,
                new SettableFeatureProvider("", 0),
                ConfUtils.getConstDynConf(conf));
    }

    private LedgerHandle openLedgerNoRecovery(LedgerHandle lh) throws Exception {
        return bkc.get().openLedgerNoRecovery(lh.getId(),
                BookKeeper.DigestType.CRC32, conf.getBKDigestPW().getBytes(UTF_8));
    }

    private LedgerHandle openLedger(LedgerHandle lh) throws Exception {
        return bkc.get().openLedger(lh.getId(),
                BookKeeper.DigestType.CRC32, conf.getBKDigestPW().getBytes(UTF_8));
    }

    private void fenceLedger(LedgerHandle lh) throws Exception {
        bkc.get().openLedger(lh.getId(), BookKeeper.DigestType.CRC32,
                conf.getBKDigestPW().getBytes(UTF_8));
    }

    /**
     * Close a segment log writer should flush buffered data.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testCloseShouldFlush() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // Use another lock to wait for writer releasing lock
        ZKDistributedLock lock0 = createLock("/test/lock-" + testName, zkc0, false);
        CompletableFuture<ZKDistributedLock> lockFuture0 = lock0.asyncAcquire();
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should be -1");
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);
        // close the writer should flush buffered data and release lock
        closeWriterAndLock(writer, lock);
        Utils.ioResult(lockFuture0);
        lock0.checkOwnership();
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should still be " + (numRecords - 1));
        assertEquals(numRecords - 1, writer.getLastTxIdAcknowledged(),
                "Last acked tx id should become " + (numRecords - 1));
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should still be " + numRecords);
        List<DLSN> dlsns = Utils.ioResult(FutureUtils.collect(futureList));
        assertEquals(numRecords, dlsns.size(), "All records should be written");
        for (int i = 0; i < numRecords; i++) {
            DLSN dlsn = dlsns.get(i);
            assertEquals(0L, dlsn.getLogSegmentSequenceNo(), "Incorrect ledger sequence number");
            assertEquals(0L, dlsn.getEntryId(), "Incorrect entry id");
            assertEquals(i, dlsn.getSlotId(), "Inconsistent slot id");
        }
        assertEquals(dlsns.get(dlsns.size() - 1), writer.getLastDLSN(),
                "Last DLSN should be " + dlsns.get(dlsns.size() - 1));
        LedgerHandle lh = getLedgerHandle(writer);
        LedgerHandle readLh = openLedgerNoRecovery(lh);
        assertTrue(readLh.isClosed(), "Ledger " + lh.getId() + " should be closed");
        assertEquals(1L, readLh.getLastAddConfirmed(), "There should be two entries in ledger " + lh.getId());
    }

    /**
     * Abort a segment log writer should just abort pending writes and not flush buffered data.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testAbortShouldNotFlush() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // Use another lock to wait for writer releasing lock
        ZKDistributedLock lock0 = createLock("/test/lock-" + testName, zkc0, false);
        CompletableFuture<ZKDistributedLock> lockFuture0 = lock0.asyncAcquire();
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should be -1");
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);
        // close the writer should flush buffered data and release lock
        abortWriterAndLock(writer, lock);
        Utils.ioResult(lockFuture0);
        lock0.checkOwnership();
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should still be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should still be " + (numRecords - 1));
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should still be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should still be " + numRecords);

        for (int i = 0; i < numRecords; i++) {
            try {
                Utils.ioResult(futureList.get(i));
                fail("Should be aborted record " + i + " with transmit exception");
            } catch (WriteCancelledException wce) {
                assertTrue(wce.getCause() instanceof BKTransmitException,
                        "Record " + i + " should be aborted because of ledger fenced");
                BKTransmitException bkte = (BKTransmitException) wce.getCause();
                assertEquals(BKException.Code.InterruptedException, bkte.getBKResultCode(),
                        "Record " + i + " should be aborted");
            }
        }

        // check no entries were written
        LedgerHandle lh = getLedgerHandle(writer);
        LedgerHandle readLh = openLedgerNoRecovery(lh);
        assertTrue(readLh.isClosed(), "Ledger " + lh.getId() + " should not be closed");
        assertEquals(LedgerHandle.INVALID_ENTRY_ID, readLh.getLastAddConfirmed(),
                "There should be no entries in ledger " + lh.getId());
    }


    /**
     * Close a log segment writer that already detect ledger fenced, should not flush buffered data.
     * And should throw exception on closing.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testCloseShouldNotFlushIfLedgerFenced() throws Exception {
        testCloseShouldNotFlushIfInErrorState(BKException.Code.LedgerFencedException);
    }

    /**
     * Close a log segment writer that is already in error state, should not flush buffered data.
     *
     * @throws Exception
     */
    void testCloseShouldNotFlushIfInErrorState(int rcToFailComplete) throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // Use another lock to wait for writer releasing lock
        ZKDistributedLock lock0 = createLock("/test/lock-" + testName, zkc0, false);
        CompletableFuture<ZKDistributedLock> lockFuture0 = lock0.asyncAcquire();
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should be -1");
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);
        writer.setTransmitResult(rcToFailComplete);
        // close the writer should release lock but not flush data
        try {
            closeWriterAndLock(writer, lock);
            fail("Close a log segment writer in error state should throw exception");
        } catch (BKTransmitException bkte) {
            assertEquals(rcToFailComplete, bkte.getBKResultCode(), "Inconsistent rc is thrown");
        }
        Utils.ioResult(lockFuture0);
        lock0.checkOwnership();
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should still be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should still be " + (numRecords - 1));
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should still be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should still be " + numRecords);

        for (int i = 0; i < numRecords; i++) {
            try {
                Utils.ioResult(futureList.get(i));
                fail("Should be aborted record " + i + " with transmit exception");
            } catch (WriteCancelledException wce) {
                assertTrue(wce.getCause() instanceof BKTransmitException,
                        "Record " + i + " should be aborted because of ledger fenced");
                BKTransmitException bkte = (BKTransmitException) wce.getCause();
                assertEquals(rcToFailComplete, bkte.getBKResultCode(), "Record " + i + " should be aborted");
            }
        }

        // check no entries were written
        LedgerHandle lh = getLedgerHandle(writer);
        LedgerHandle readLh = openLedgerNoRecovery(lh);
        assertFalse(readLh.isClosed(), "Ledger " + lh.getId() + " should not be closed");
        assertEquals(LedgerHandle.INVALID_ENTRY_ID, readLh.getLastAddConfirmed(),
                "There should be no entries in ledger " + lh.getId());
    }

    /**
     * Close the writer when ledger is fenced: it should release the lock, fail on flushing data and throw exception.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testCloseShouldFailIfLedgerFenced() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // Use another lock to wait for writer releasing lock
        ZKDistributedLock lock0 = createLock("/test/lock-" + testName, zkc0, false);
        CompletableFuture<ZKDistributedLock> lockFuture0 = lock0.asyncAcquire();
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should be -1");
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);
        // fence the ledger
        fenceLedger(getLedgerHandle(writer));
        // close the writer: it should release the lock, fail on flushing data and throw exception
        try {
            closeWriterAndLock(writer, lock);
            fail("Close a log segment writer when ledger is fenced should throw exception");
        } catch (BKTransmitException bkte) {
            assertEquals(BKException.Code.LedgerFencedException, bkte.getBKResultCode(), "Inconsistent rc is thrown");
        }

        Utils.ioResult(lockFuture0);
        lock0.checkOwnership();

        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should still be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should still be " + (numRecords - 1));
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should still be " + DLSN.InvalidDLSN);
        assertEquals(10, writer.getPositionWithinLogSegment(), "Position should still be " + numRecords);

        for (int i = 0; i < numRecords; i++) {
            try {
                Utils.ioResult(futureList.get(i));
                fail("Should be aborted record " + i + " with transmit exception");
            } catch (BKTransmitException bkte) {
                assertEquals(BKException.Code.LedgerFencedException, bkte.getBKResultCode(),
                        "Record " + i + " should be aborted");
            }
        }

        // check no entries were written
        LedgerHandle lh = getLedgerHandle(writer);
        LedgerHandle readLh = openLedgerNoRecovery(lh);
        assertTrue(readLh.isClosed(), "Ledger " + lh.getId() + " should be closed");
        assertEquals(LedgerHandle.INVALID_ENTRY_ID, readLh.getLastAddConfirmed(),
                "There should be no entries in ledger " + lh.getId());
    }

    /**
     * Abort should wait for outstanding transmits to be completed and cancel buffered data.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testAbortShouldFailAllWrites() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // Use another lock to wait for writer releasing lock
        ZKDistributedLock lock0 = createLock("/test/lock-" + testName, zkc0, false);
        CompletableFuture<ZKDistributedLock> lockFuture0 = lock0.asyncAcquire();
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(-1L, writer.getLastTxIdAcknowledged(), "Last acked tx id should be -1");
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(numRecords, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);

        final CountDownLatch deferLatch = new CountDownLatch(1);
        writer.getFuturePool().submit(() -> {
            try {
                deferLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn().exception(e).log("Interrupted on deferring completion");
            }
        });

        // transmit the buffered data
        Utils.ioResult(writer.flush());

        // add another 10 records
        List<CompletableFuture<DLSN>> anotherFutureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = numRecords; i < 2 * numRecords; i++) {
            anotherFutureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        assertEquals(2 * numRecords - 1, writer.getLastTxId(), "Last tx id should become " + (2 * numRecords - 1));
        assertEquals((long) (numRecords - 1), writer.getLastTxIdAcknowledged(),
                "Last acked tx id should become " + (numRecords - 1));
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should still be " + DLSN.InvalidDLSN);
        assertEquals(2 * numRecords, writer.getPositionWithinLogSegment(),
                "Position should become " + (2 * numRecords));

        // abort the writer: it waits for outstanding transmits and abort buffered data
        abortWriterAndLock(writer, lock);

        Utils.ioResult(lockFuture0);
        lock0.checkOwnership();

        // release defer latch so completion would go through
        deferLatch.countDown();

        List<DLSN> dlsns = Utils.ioResult(FutureUtils.collect(futureList));
        assertEquals(numRecords, dlsns.size(), "All first 10 records should be written");
        for (int i = 0; i < numRecords; i++) {
            DLSN dlsn = dlsns.get(i);
            assertEquals(0L, dlsn.getLogSegmentSequenceNo(), "Incorrect ledger sequence number");
            assertEquals(0L, dlsn.getEntryId(), "Incorrect entry id");
            assertEquals(i, dlsn.getSlotId(), "Inconsistent slot id");
        }
        for (int i = 0; i < numRecords; i++) {
            try {
                Utils.ioResult(anotherFutureList.get(i));
                fail("Should be aborted record " + (numRecords + i) + " with transmit exception");
            } catch (WriteCancelledException wce) {
                // writes should be cancelled.
            }
        }

        assertEquals(2 * numRecords - 1, writer.getLastTxId(), "Last tx id should still be " + (2 * numRecords - 1));
        assertEquals((long) (numRecords - 1), writer.getLastTxIdAcknowledged(),
                "Last acked tx id should be still " + (numRecords - 1));
        assertEquals(dlsns.get(futureList.size() - 1), writer.getLastDLSN(),
                "Last DLSN should become " + futureList.get(futureList.size() - 1));
        assertEquals(2 * numRecords, writer.getPositionWithinLogSegment(), "Position should become " + 2 * numRecords);

        // check only 1 entry were written
        LedgerHandle lh = getLedgerHandle(writer);
        LedgerHandle readLh = openLedgerNoRecovery(lh);
        assertTrue(readLh.isClosed(), "Ledger " + lh.getId() + " should not be closed");
        assertEquals(0L, lh.getLastAddPushed(), "Only one entry is written for ledger " + lh.getId());
        assertEquals(0L, readLh.getLastAddConfirmed(), "Only one entry is written for ledger " + lh.getId());
    }

    /**
     * Log Segment Writer should only update last tx id only for user records.
     */
    @Test
    @Timeout(60)
    public void testUpdateLastTxIdForUserRecords() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);
        // add 10 records
        int numRecords = 10;
        List<CompletableFuture<DLSN>> futureList = new ArrayList<CompletableFuture<DLSN>>(numRecords);
        for (int i = 0; i < numRecords; i++) {
            futureList.add(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(i)));
        }
        LogRecord controlRecord = DLMTestUtil.getLogRecordInstance(9999L);
        controlRecord.setControl();
        futureList.add(writer.asyncWrite(controlRecord));
        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(DLSN.InvalidDLSN, writer.getLastDLSN(), "Last DLSN should be " + DLSN.InvalidDLSN);
        assertEquals(numRecords, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);

        // close the writer to flush the output buffer
        closeWriterAndLock(writer, lock);

        List<DLSN> dlsns = Utils.ioResult(FutureUtils.collect(futureList));
        assertEquals(numRecords + 1, dlsns.size(), "All 11 records should be written");
        for (int i = 0; i < numRecords; i++) {
            DLSN dlsn = dlsns.get(i);
            assertEquals(0L, dlsn.getLogSegmentSequenceNo(), "Incorrect ledger sequence number");
            assertEquals(0L, dlsn.getEntryId(), "Incorrect entry id");
            assertEquals(i, dlsn.getSlotId(), "Inconsistent slot id");
        }
        DLSN dlsn = dlsns.get(numRecords);
        assertEquals(0L, dlsn.getLogSegmentSequenceNo(), "Incorrect ledger sequence number");
        assertEquals(1L, dlsn.getEntryId(), "Incorrect entry id");
        assertEquals(0L, dlsn.getSlotId(), "Inconsistent slot id");

        assertEquals(numRecords - 1, writer.getLastTxId(), "Last tx id should be " + (numRecords - 1));
        assertEquals(numRecords - 1, writer.getLastTxIdAcknowledged(),
                "Last acked tx id should be " + (numRecords - 1));
        assertEquals(numRecords, writer.getPositionWithinLogSegment(), "Position should be " + numRecords);
        assertEquals(dlsns.get(numRecords - 1), writer.getLastDLSN(), "Last DLSN should be " + dlsn);
    }

    /**
     * Non durable write should fail if writer is closed.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testNondurableWriteAfterWriterIsClosed() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        confLocal.setDurableWriteEnabled(false);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);

        // close the writer
        closeWriterAndLock(writer, lock);
        Utils.ioResult(writer.asyncClose());

        try {
            Utils.ioResult(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(1)));
            fail("Should fail the write if the writer is closed");
        } catch (WriteException we) {
            // expected
        }
    }

    /**
     * Non durable write should fail if writer is marked as end of stream.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testNondurableWriteAfterEndOfStream() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        confLocal.setDurableWriteEnabled(false);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);

        Utils.ioResult(writer.markEndOfStream());

        try {
            Utils.ioResult(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(1)));
            fail("Should fail the write if the writer is marked as end of stream");
        } catch (EndOfStreamException we) {
            // expected
        }

        closeWriterAndLock(writer, lock);
    }

    /**
     * Non durable write should fail if the log segment is fenced.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testNondurableWriteAfterLedgerIsFenced() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        confLocal.setDurableWriteEnabled(false);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);

        // fence the ledger
        fenceLedger(getLedgerHandle(writer));

        LogRecord record = DLMTestUtil.getLogRecordInstance(1);
        record.setControl();
        try {
            Utils.ioResult(writer.asyncWrite(record));
            fail("Should fail the writer if the log segment is already fenced");
        } catch (BKTransmitException bkte) {
            // expected
            assertEquals(BKException.Code.LedgerFencedException, bkte.getBKResultCode());
        }

        try {
            Utils.ioResult(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(2)));
            fail("Should fail the writer if the log segment is already fenced");
        } catch (WriteException we) {
            // expected
        }

        abortWriterAndLock(writer, lock);
    }

    /**
     * Non durable write should fail if writer is marked as end of stream.
     *
     * @throws Exception
     */
    @Test
    @Timeout(60)
    public void testNondurableWrite() throws Exception {
        DistributedLogConfiguration confLocal = newLocalConf();
        confLocal.setImmediateFlushEnabled(false);
        confLocal.setOutputBufferSize(Integer.MAX_VALUE);
        confLocal.setPeriodicFlushFrequencyMilliSeconds(0);
        confLocal.setDurableWriteEnabled(false);
        ZKDistributedLock lock = createLock("/test/lock-" + testName, zkc, true);
        BKLogSegmentWriter writer =
                createLogSegmentWriter(confLocal, 0L, -1L, lock);

        assertEquals(DLSN.InvalidDLSN,
                Utils.ioResult(writer.asyncWrite(DLMTestUtil.getLogRecordInstance(2))));
        assertEquals(-1L, ((BKLogSegmentEntryWriter) writer.getEntryWriter())
                .getLedgerHandle().getLastAddPushed());

        closeWriterAndLock(writer, lock);
    }
}

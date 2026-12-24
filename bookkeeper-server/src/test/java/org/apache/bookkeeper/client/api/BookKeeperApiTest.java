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
package org.apache.bookkeeper.client.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.netty.buffer.Unpooled;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BKException.BKClientClosedException;
import org.apache.bookkeeper.client.BKException.BKDigestMatchException;
import org.apache.bookkeeper.client.BKException.BKDuplicateEntryIdException;
import org.apache.bookkeeper.client.BKException.BKIncorrectParameterException;
import org.apache.bookkeeper.client.BKException.BKLedgerFencedException;
import org.apache.bookkeeper.client.BKException.BKNoSuchEntryException;
import org.apache.bookkeeper.client.BKException.BKNoSuchLedgerExistsOnMetadataServerException;
import org.apache.bookkeeper.client.BKException.BKUnauthorizedAccessException;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.MockBookKeeperTestCase;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.util.LoggerOutput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.event.LoggingEvent;

/**
 * Unit tests of classes in this package.
 */
public class BookKeeperApiTest extends MockBookKeeperTestCase {

    private static final byte[] bigData = new byte[1024];
    private static final byte[] data = "foo".getBytes(UTF_8);
    private static final byte[] password = "password".getBytes(UTF_8);

    @RegisterExtension
    public LoggerOutput loggerOutput = new LoggerOutput();

    private static void checkEntries(LedgerEntries entries, byte[] data)
            throws InterruptedException, BKException {
        Iterator<LedgerEntry> iterator = entries.iterator();
        while (iterator.hasNext()) {
            LedgerEntry entry = iterator.next();
            assertArrayEquals(data, entry.getEntryBytes());
        }
    }

    private long createLedgerWithEntries(int numEntries) throws Exception {
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(2)
                .withWriteQuorumSize(2)
                .withEnsembleSize(2)
                .withPassword(password)
                .execute())) {
            long ledgerId = writer.getId();
            for (int i = 0; i < numEntries; i++) {
                writer.append(ByteBuffer.wrap(data));
            }
            return ledgerId;
        }
    }

    private ReadHandle openReadHandle(long ledgerId) throws Exception {
        return result(newOpenLedgerOp()
                .withPassword(password)
                .withRecovery(false)
                .withLedgerId(ledgerId)
                .execute());
    }

    private void failBatchReadRequests(int rc) {
        doAnswer(invocation -> {
            BookkeeperInternalCallbacks.BatchedReadEntryCallback callback = invocation.getArgument(5);
            long ledgerId = invocation.getArgument(1);
            long startEntryId = invocation.getArgument(2);
            Object ctx = invocation.getArgument(6);
            callback.readEntriesComplete(rc, ledgerId, startEntryId, null, ctx);
            return null;
        }).when(bookieClient).batchReadEntries(any(BookieId.class), anyLong(), anyLong(), anyInt(), anyLong(),
                any(), any(), anyInt(), any(), anyBoolean(), any());
    }

    @Test
    public void testWriteHandle() throws Exception {
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withPassword(password)
                .execute())) {

            // test writer is able to write
            writer.append(ByteBuffer.wrap(data));
            assertEquals(0L, writer.getLastAddPushed());
            writer.append(Unpooled.wrappedBuffer(data));
            assertEquals(1L, writer.getLastAddPushed());
            long expectedEntryId = writer.append(ByteBuffer.wrap(data));
            assertEquals(expectedEntryId, writer.getLastAddConfirmed());
            assertEquals(3 * data.length, writer.getLength());
        }
    }

    @Test
    public void testWriteAdvHandle() throws Exception {
        long ledgerId = 12345;
        setNewGeneratedLedgerId(ledgerId);
        try (WriteAdvHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withPassword(password)
                .makeAdv()
                .execute())) {
            assertEquals(ledgerId, writer.getId());

            // test writer is able to write
            long entryId = 0;
            writer.write(entryId++, ByteBuffer.wrap(data));
            writer.write(entryId++, Unpooled.wrappedBuffer(data));
            long expectedEntryId = writer.write(entryId++, ByteBuffer.wrap(data));
            assertEquals(expectedEntryId, writer.getLastAddConfirmed());
            assertEquals(3 * data.length, writer.getLength());
        }
    }

    @Test
    public void testWriteAdvHandleWithFixedLedgerId() throws Exception {
        setNewGeneratedLedgerId(12345);
        try (WriteAdvHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withPassword(password)
                .makeAdv()
                .withLedgerId(1234)
                .execute())) {
            assertEquals(1234, writer.getId());

            // test writer is able to write
            long entryId = 0;
            writer.write(entryId++, ByteBuffer.wrap(data));
            writer.write(entryId++, Unpooled.wrappedBuffer(data));
            long expectedEntryId = writer.write(entryId++, ByteBuffer.wrap(data));
            assertEquals(expectedEntryId, writer.getLastAddConfirmed());
            assertEquals(3 * data.length, writer.getLength());
        }
    }

    @Test
    public void testWriteAdvHandleBKDuplicateEntryId() throws Exception {
        assertThrows(BKDuplicateEntryIdException.class, () -> {
            try (WriteAdvHandle writer = result(newCreateLedgerOp()
                    .withAckQuorumSize(1)
                    .withWriteQuorumSize(2)
                    .withEnsembleSize(3)
                    .withPassword(password)
                    .makeAdv()
                    .withLedgerId(1234)
                    .execute())) {
                assertEquals(1234, writer.getId());
                long entryId = 0;
                writer.write(entryId++, ByteBuffer.wrap(data));
                assertEquals(data.length, writer.getLength());
                writer.write(entryId - 1, ByteBuffer.wrap(data));
            }
        });
    }

    @Test
    public void testOpenLedgerUnauthorized() throws Exception {
        assertThrows(BKUnauthorizedAccessException.class, () -> {
            long lId;
            try (WriteHandle writer = result(newCreateLedgerOp()
                    .withAckQuorumSize(1)
                    .withWriteQuorumSize(2)
                    .withEnsembleSize(3)
                    .withPassword(password)
                    .execute())) {
                lId = writer.getId();
                assertEquals(-1L, writer.getLastAddPushed());
            }
            try (ReadHandle ignored = result(newOpenLedgerOp()
                    .withPassword("bad-password".getBytes(UTF_8))
                    .withLedgerId(lId)
                    .execute())) {
            }
        });
    }

    /**
     * Verify the functionality Ledgers with different digests.
     *
     * @throws Exception
     */
    @Test
    public void testLedgerDigests() throws Exception {
        for (DigestType type : DigestType.values()) {
            long lId;
            try (WriteHandle writer = result(newCreateLedgerOp()
                    .withAckQuorumSize(1)
                    .withWriteQuorumSize(2)
                    .withEnsembleSize(3)
                    .withDigestType(type)
                    .withPassword(password)
                    .execute())) {
                lId = writer.getId();
                assertEquals(-1L, writer.getLastAddPushed());
                writer.append(ByteBuffer.wrap(bigData));
                assertEquals(bigData.length, writer.getLength());
            }
            try (ReadHandle reader = result(newOpenLedgerOp()
                    .withDigestType(type)
                    .withPassword(password)
                    .withLedgerId(lId)
                    .execute())) {
                LedgerEntries entries = reader.read(0, 0);
                checkEntries(entries, bigData);
            }
            result(newDeleteLedgerOp().withLedgerId(lId).execute());
        }
    }

    @Test
    public void testOpenLedgerDigestUnmatchedWhenAutoDetectionEnabled() throws Exception {
        testOpenLedgerDigestUnmatched(true);
    }

    @Test
    public void testOpenLedgerDigestUnmatchedWhenAutoDetectionDisabled() throws Exception {
        testOpenLedgerDigestUnmatched(false);
    }

    private void testOpenLedgerDigestUnmatched(boolean autodetection) throws Exception {
        ClientConfiguration conf = new ClientConfiguration();
        conf.setEnableDigestTypeAutodetection(autodetection);
        setBookKeeperConfig(conf);

        long lId;
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withDigestType(DigestType.MAC)
                .withPassword(password)
                .execute())) {
            lId = writer.getId();
            assertEquals(-1L, writer.getLastAddPushed());
        }
        try (ReadHandle ignored = result(newOpenLedgerOp()
                .withDigestType(DigestType.CRC32)
                .withPassword(password)
                .withLedgerId(lId)
                .execute())) {
            if (!autodetection) {
                fail("Should fail to open read handle if digest type auto detection is disabled.");
            }
        } catch (BKDigestMatchException bme) {
            if (autodetection) {
                fail("Should not fail to open read handle if digest type auto detection is enabled.");
            }
        }
    }

    @Test
    public void testOpenLedgerNoSealed() throws Exception {
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withEnsembleSize(3)
                .withWriteQuorumSize(3)
                .withAckQuorumSize(2)
                .withPassword(password)
                .execute())) {
            long lId = writer.getId();
            // write data and populate LastAddConfirmed
            writer.append(ByteBuffer.wrap(data));
            writer.append(ByteBuffer.wrap(data));

            try (ReadHandle reader = result(newOpenLedgerOp()
                    .withPassword(password)
                    .withRecovery(false)
                    .withLedgerId(lId)
                    .execute())) {
                assertFalse(reader.isClosed());
            }
        }
    }

    @Test
    public void testOpenLedgerRead() throws Exception {
        long lId;
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withPassword(password)
                .execute())) {
            lId = writer.getId();
            // write data and populate LastAddConfirmed
            writer.append(ByteBuffer.wrap(data));
            writer.append(ByteBuffer.wrap(data));
            writer.append(ByteBuffer.wrap(data));
        }

        try (ReadHandle reader = result(newOpenLedgerOp()
                .withPassword(password)
                .withRecovery(false)
                .withLedgerId(lId)
                .execute())) {
            assertTrue(reader.isClosed());
            assertEquals(2, reader.getLastAddConfirmed());
            assertEquals(3 * data.length, reader.getLength());
            assertEquals(2, reader.readLastAddConfirmed());
            assertEquals(2, reader.tryReadLastAddConfirmed());
            checkEntries(reader.read(0, reader.getLastAddConfirmed()), data);
            checkEntries(reader.readUnconfirmed(0, reader.getLastAddConfirmed()), data);

            // test readLastAddConfirmedAndEntry
            LastConfirmedAndEntry lastConfirmedAndEntry =
                    reader.readLastAddConfirmedAndEntry(0, 999, false);
            assertEquals(2L, lastConfirmedAndEntry.getLastAddConfirmed());
            assertArrayEquals(data, lastConfirmedAndEntry.getEntry().getEntryBytes());
            lastConfirmedAndEntry.close();
        }
    }

    @Test
    public void testOpenLedgerWithRecovery() throws Exception {
        assertThrows(BKLedgerFencedException.class, () -> {
            loggerOutput.expect((List<LoggingEvent> logEvents) -> {
                assertTrue(logEvents.stream().anyMatch(event ->
                        event.getMessage().contains("Closing ledger due to error")
                                && event.getKeyValuePairs().stream().anyMatch(kv ->
                                        "rc".equals(kv.key) && String.valueOf(kv.value).contains(
                                                "LedgerFencedException: Ledger has been fenced off. "
                                                        + "Some other client must have opened it to read"))));
            });

            long lId;
            try (WriteHandle writer = result(newCreateLedgerOp()
                    .withAckQuorumSize(1)
                    .withWriteQuorumSize(2)
                    .withEnsembleSize(3)
                    .withPassword(password)
                    .execute())) {
                lId = writer.getId();

                writer.append(ByteBuffer.wrap(data));
                writer.append(ByteBuffer.wrap(data));
                assertEquals(1L, writer.getLastAddPushed());

                // open with fencing
                try (ReadHandle reader = result(newOpenLedgerOp()
                        .withPassword(password)
                        .withRecovery(true)
                        .withLedgerId(lId)
                        .execute())) {
                    assertTrue(reader.isClosed());
                    assertEquals(1L, reader.getLastAddConfirmed());
                }

                writer.append(ByteBuffer.wrap(data));

            }
        });
    }

    @Test
    public void testDeleteLedger() throws Exception {
        assertThrows(BKNoSuchLedgerExistsOnMetadataServerException.class, () -> {
            long lId;

            try (WriteHandle writer = result(newCreateLedgerOp()
                    .withPassword(password)
                    .execute())) {
                lId = writer.getId();
                assertEquals(-1L, writer.getLastAddPushed());
            }

            result(newDeleteLedgerOp().withLedgerId(lId).execute());

            result(newOpenLedgerOp()
                    .withPassword(password)
                    .withLedgerId(lId)
                    .execute());
        });
    }

    @Test
    public void testCannotDeleteLedgerTwice() throws Exception {
        assertThrows(BKNoSuchLedgerExistsOnMetadataServerException.class, () -> {
            long lId;

            try (WriteHandle writer = result(newCreateLedgerOp()
                    .withPassword(password)
                    .execute())) {
                lId = writer.getId();
                assertEquals(-1L, writer.getLastAddPushed());
            }
            result(newDeleteLedgerOp().withLedgerId(lId).execute());
            result(newDeleteLedgerOp().withLedgerId(lId).execute());
        });
    }

    @Test
    public void testLedgerEntriesIterable() throws Exception {
        long lId;
        try (WriteHandle writer = newCreateLedgerOp()
                .withAckQuorumSize(1)
                .withWriteQuorumSize(2)
                .withEnsembleSize(3)
                .withPassword(password)
                .execute().get()) {
            lId = writer.getId();
            // write data and populate LastAddConfirmed
            writer.append(ByteBuffer.wrap(data));
            writer.append(ByteBuffer.wrap(data));
            writer.append(ByteBuffer.wrap(data));
        }

        try (ReadHandle reader = newOpenLedgerOp()
                .withPassword(password)
                .withRecovery(false)
                .withLedgerId(lId)
                .execute().get()) {
            long lac = reader.getLastAddConfirmed();
            assertEquals(2, lac);

            try (LedgerEntries entries = reader.read(0, lac)) {
                AtomicLong i = new AtomicLong(0);
                for (LedgerEntry e : entries) {
                    assertEquals(i.getAndIncrement(), e.getEntryId());
                    assertArrayEquals(data, e.getEntryBytes());
                }
                i.set(0);
                entries.forEach((e) -> {
                    assertEquals(i.getAndIncrement(), e.getEntryId());
                    assertArrayEquals(data, e.getEntryBytes());
                });
            }
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsync() throws Exception {
        long lId = createLedgerWithEntries(3);
        try (ReadHandle reader = openReadHandle(lId)) {
            long lac = reader.getLastAddConfirmed();
            assertEquals(2, lac);

            try (LedgerEntries entries = result(reader.batchReadUnconfirmedAsync(0, 5, 5 * 1024 * 1024))) {
                AtomicLong i = new AtomicLong(0);
                for (LedgerEntry e : entries) {
                    assertEquals(i.getAndIncrement(), e.getEntryId());
                    assertArrayEquals(data, e.getEntryBytes());
                }
                i.set(0);
                entries.forEach((e) -> {
                    assertEquals(i.getAndIncrement(), e.getEntryId());
                    assertArrayEquals(data, e.getEntryBytes());
                });
            }
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsyncRejectsInvalidArguments() throws Exception {
        long lId = createLedgerWithEntries(3);
        try (ReadHandle reader = openReadHandle(lId)) {
            assertThrows(BKIncorrectParameterException.class,
                    () -> result(reader.batchReadUnconfirmedAsync(-1, 1, 1024)));
            assertThrows(BKIncorrectParameterException.class,
                    () -> result(reader.batchReadUnconfirmedAsync(0, -1, 1024)));
            assertThrows(BKIncorrectParameterException.class,
                    () -> result(reader.batchReadUnconfirmedAsync(0, 1, -1)));
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsyncPropagatesNoSuchEntryException() throws Exception {
        long lId = createLedgerWithEntries(3);
        try (ReadHandle reader = openReadHandle(lId)) {
            assertThrows(BKNoSuchEntryException.class,
                    () -> result(reader.batchReadUnconfirmedAsync(5, 1, 1024)));
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsyncFailsIfClientClosed() throws Exception {
        long lId = createLedgerWithEntries(3);
        try (ReadHandle reader = openReadHandle(lId)) {
            closeBookkeeper();
            assertThrows(BKClientClosedException.class,
                    () -> result(reader.batchReadUnconfirmedAsync(0, 1, 1024)));
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsyncFallsBackWhenBatchReadIsUnsupported() throws Exception {
        long lId = createLedgerWithEntries(3);
        failBatchReadRequests(BKException.Code.BookieHandleNotAvailableException);

        try (ReadHandle reader = openReadHandle(lId);
             LedgerEntries entries = result(reader.batchReadUnconfirmedAsync(0, 3, 5 * 1024 * 1024))) {
            AtomicLong i = new AtomicLong(0);
            for (LedgerEntry e : entries) {
                assertEquals(i.getAndIncrement(), e.getEntryId());
                assertArrayEquals(data, e.getEntryBytes());
            }
            assertEquals(3, i.get());
        }
    }

    @Test
    public void testBatchedReadUnconfirmedAsyncTreatsZeroMaxCountAsUnlimited() throws Exception {
        long lId = createLedgerWithEntries(3);

        try (ReadHandle reader = openReadHandle(lId);
             LedgerEntries entries = result(reader.batchReadUnconfirmedAsync(0, 0, 5 * 1024 * 1024))) {
            AtomicLong i = new AtomicLong(0);
            for (LedgerEntry e : entries) {
                assertEquals(i.getAndIncrement(), e.getEntryId());
                assertArrayEquals(data, e.getEntryBytes());
            }
            assertEquals(3, i.get());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "true,  -1,  1",
        "true,   0, -1",
        "false, -1,  1",
        "false,  0, -1"
    })
    @Timeout(10)
    public void testBatchReadUnconfirmedEntriesRejectsInvalidArguments(boolean batchEnabled, long startEntry,
                                                                       int maxCount) throws Exception {
        setBookKeeperConfig(new ClientConfiguration().setBatchReadEnabled(batchEnabled));
        try (LedgerHandle reader = (LedgerHandle) openReadHandle(createLedgerWithEntries(3))) {
            List<Integer> results = new CopyOnWriteArrayList<>();
            reader.asyncBatchReadUnconfirmedEntries(startEntry, maxCount, 1024,
                    (rc, lh, seq, ctx) -> results.add(rc), null);
            // The callbacks of a handle run in order, so a second callback would arrive before this read completes.
            reader.batchReadUnconfirmedEntries(0, 1, 1024);
            assertEquals(List.of(BKException.Code.IncorrectParameterException), results);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "true,  false, 0, 2",
        "true,  false, 1, 1",
        "false, false, 0, 2",
        "false, false, 1, 1",
        "true,  true,  0, 2",
        "true,  true,  1, 1"
    })
    @Timeout(10)
    public void testBatchReadUnconfirmedEntriesMaxCount(boolean batchEnabled, boolean unsupported, int maxCount,
                                                        int expectedCount) throws Exception {
        setBookKeeperConfig(new ClientConfiguration().setBatchReadEnabled(batchEnabled));
        long lId = createLedgerWithEntries(3);
        if (unsupported) {
            failBatchReadRequests(BKException.Code.BookieHandleNotAvailableException);
        }
        try (LedgerHandle reader = (LedgerHandle) openReadHandle(lId)) {
            assertEntryIds(reader.batchReadUnconfirmedEntries(1, maxCount, 1024), 1, expectedCount);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(10)
    public void testBatchReadUnconfirmedEntriesZeroMaxCountAfterLac(boolean batchEnabled) throws Exception {
        setBookKeeperConfig(new ClientConfiguration().setBatchReadEnabled(batchEnabled));
        try (WriteHandle writer = result(newCreateLedgerOp()
                .withAckQuorumSize(2)
                .withWriteQuorumSize(2)
                .withEnsembleSize(2)
                .withPassword(password)
                .execute())) {
            for (int i = 0; i < 3; i++) {
                writer.append(ByteBuffer.wrap(data));
            }
            // The ledger is still open, so the last entry is not confirmed for the reader.
            try (LedgerHandle reader = (LedgerHandle) openReadHandle(writer.getId())) {
                assertTrue(reader.getLastAddConfirmed() < 2);
                assertEntryIds(reader.batchReadUnconfirmedEntries(2, 0, 1024), 2, 1);
                assertThrows(BKNoSuchEntryException.class, () -> reader.batchReadUnconfirmedEntries(3, 0, 1024));
            }
        }
    }

    private static void assertEntryIds(Enumeration<org.apache.bookkeeper.client.LedgerEntry> entries,
                                       long firstEntry, int expectedCount) {
        List<Long> expected = LongStream.range(firstEntry, firstEntry + expectedCount).boxed().toList();
        List<Long> actual = Collections.list(entries).stream()
                .map(org.apache.bookkeeper.client.LedgerEntry::getEntryId).toList();
        assertEquals(expected, actual);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(10)
    public void testBatchedReadUnconfirmedAsyncZeroMaxCountWithoutBatchRead(boolean batchEnabled) throws Exception {
        setBookKeeperConfig(new ClientConfiguration().setBatchReadEnabled(batchEnabled));
        long lId = createLedgerWithEntries(3);
        // With batch reads enabled, the client falls back only after the bookie rejects the request.
        failBatchReadRequests(BKException.Code.BookieHandleNotAvailableException);

        try (ReadHandle reader = openReadHandle(lId);
             LedgerEntries entries = result(reader.batchReadUnconfirmedAsync(1, 0, 1024))) {
            List<Long> entryIds = new ArrayList<>();
            entries.forEach(e -> entryIds.add(e.getEntryId()));
            assertEquals(List.of(1L, 2L), entryIds);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "1, 0, 5",
        "7, 0, 7",
        "1, 3, 3"
    })
    public void testReadHandleDefaultBatchReadUnconfirmedAsyncRange(long startEntry, int maxCount,
                                                                    long expectedLastEntry) {
        ReadHandle reader = mock(ReadHandle.class);
        when(reader.getLastAddConfirmed()).thenReturn(5L);
        when(reader.batchReadUnconfirmedAsync(anyLong(), anyInt(), anyLong())).thenCallRealMethod();

        reader.batchReadUnconfirmedAsync(startEntry, maxCount, 1024);

        verify(reader).readUnconfirmedAsync(startEntry, expectedLastEntry);
    }

    @Test
    public void testBKExceptionCodeLogger() {
        assertEquals("OK: No problem", BKException.codeLogger(0).toString());
        assertEquals("ReadException: Error while reading ledger", BKException.codeLogger(-1).toString());
        assertEquals("IncorrectParameterException: Incorrect parameter input", BKException.codeLogger(-14).toString());
        assertEquals("LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read",
                BKException.codeLogger(-101).toString());
        assertEquals("ReplicationException: Errors in replication pipeline", BKException.codeLogger(-200).toString());

        assertEquals("UnexpectedConditionException: Unexpected condition", BKException.codeLogger(-999).toString());

        assertEquals("1: Unexpected condition", BKException.codeLogger(1).toString());
        assertEquals("123: Unexpected condition", BKException.codeLogger(123).toString());
        assertEquals("-201: Unexpected condition", BKException.codeLogger(-201).toString());
    }
}

/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.bookkeeper.metadata.etcd;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import com.google.protobuf.ByteString;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.api.Event;
import io.etcd.jetcd.api.KeyValue;
import io.etcd.jetcd.api.RangeResponse;
import io.etcd.jetcd.api.ResponseHeader;
import io.etcd.jetcd.common.exception.ClosedClientException;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchResponse;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BKException.Code;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRange;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRangeIterator;
import org.apache.bookkeeper.meta.LedgerMetadataSerDe;
import org.apache.bookkeeper.metadata.etcd.helpers.ValueStream;
import org.apache.bookkeeper.metadata.etcd.testing.EtcdTestBase;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks.LedgerMetadataListener;
import org.apache.bookkeeper.versioning.LongVersion;
import org.apache.bookkeeper.versioning.Version;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Integration test {@link EtcdLedgerManager}.
 */
@Slf4j
public class EtcdLedgerManagerTest extends EtcdTestBase {

    private String scope;
    private EtcdLedgerManager lm;

    @Override
    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        this.scope = RandomStringUtils.randomAlphabetic(8);
        this.lm = new EtcdLedgerManager(etcdClient, scope);
    }

    @Override
    @AfterEach
    public void tearDown() throws Exception {
        if (null != lm) {
            lm.close();
        }
        super.tearDown();
    }

    @Test
    public void testLedgerCRUD() throws Exception {
        long ledgerId = System.currentTimeMillis();
        List<BookieId> ensemble = Lists.newArrayList(
                BookieId.parse("192.0.2.1:1234"),
                BookieId.parse("192.0.2.2:1234"),
                BookieId.parse("192.0.2.3:1234"));
        LedgerMetadata metadata = LedgerMetadataBuilder.create().withId(ledgerId)
            .withEnsembleSize(3).withWriteQuorumSize(3).withAckQuorumSize(2)
            .withPassword("test-password".getBytes(UTF_8))
            .withDigestType(DigestType.CRC32C.toApiDigestType())
            .newEnsembleEntry(0L, ensemble)
            .build();

        // ledger doesn't exist: read
        try {
            result(lm.readLedgerMetadata(ledgerId));
            fail("Should fail on reading ledger metadata if the ledger doesn't exist");
        } catch (BKException bke) {
            assertEquals(Code.NoSuchLedgerExistsException, bke.getCode());
        }

        // ledger doesn't exist : delete
        try {
            result(lm.removeLedgerMetadata(ledgerId, new LongVersion(999L)));
            fail("Should fail on deleting ledger metadata if the ledger doesn't exist");
        } catch (BKException bke) {
            assertEquals(Code.NoSuchLedgerExistsException, bke.getCode());
        }

        // ledger doesn't exist : write
        try {
            result(lm.writeLedgerMetadata(ledgerId, metadata, new LongVersion(999L)));
            fail("Should fail on updating ledger metadata if the ledger doesn't exist");
        } catch (BKException bke) {
            assertEquals(Code.NoSuchLedgerExistsException, bke.getCode());
        }

        // ledger doesn't exist : create
        Versioned<LedgerMetadata> writtenMetadata = result(lm.createLedgerMetadata(ledgerId, metadata));
        assertSame(metadata, writtenMetadata.getValue());
        Version version = writtenMetadata.getVersion();
        assertNotNull(version);
        assertTrue(version instanceof LongVersion);
        assertTrue(((LongVersion) version).getLongVersion() > 0L);

        // ledger exists : create

        // attempt to create the ledger again will result in exception `LedgerExistsException`
        try {
            result(lm.createLedgerMetadata(ledgerId, metadata));
            fail("Should fail on creating ledger metadata if the ledger already exists");
        } catch (BKException bke) {
            assertEquals(Code.LedgerExistException, bke.getCode());
        }

        // ledger exists: get
        Versioned<LedgerMetadata> readMetadata = result(lm.readLedgerMetadata(ledgerId));
        assertEquals(metadata, readMetadata.getValue());

        // ledger exists: update metadata with wrong version
        try {
            result(lm.writeLedgerMetadata(ledgerId, readMetadata.getValue(), new LongVersion(Long.MAX_VALUE)));
            fail("Should fail to write metadata using a wrong version");
        } catch (BKException bke) {
            assertEquals(Code.MetadataVersionException, bke.getCode());
        }
        readMetadata = result(lm.readLedgerMetadata(ledgerId));
        assertEquals(metadata, readMetadata.getValue());

        // ledger exists: delete metadata with wrong version
        try {
            result(lm.removeLedgerMetadata(ledgerId, new LongVersion(Long.MAX_VALUE)));
            fail("Should fail to delete metadata using a wrong version");
        } catch (BKException bke) {
            assertEquals(Code.MetadataVersionException, bke.getCode());
        }

        readMetadata = result(lm.readLedgerMetadata(ledgerId));
        assertEquals(metadata, readMetadata.getValue());

        // ledger exists: update metadata with the right version

        LongVersion curVersion = (LongVersion) readMetadata.getVersion();
        writtenMetadata = result(lm.writeLedgerMetadata(ledgerId, readMetadata.getValue(), curVersion));
        LongVersion newVersion = (LongVersion) writtenMetadata.getVersion();
        assertTrue(curVersion.getLongVersion() < newVersion.getLongVersion());

        readMetadata = result(lm.readLedgerMetadata(ledgerId));
        assertEquals(writtenMetadata, readMetadata);

        // ledger exists: delete metadata with the right version
        result(lm.removeLedgerMetadata(ledgerId, newVersion));
        try {
            result(lm.readLedgerMetadata(ledgerId));
            fail("Should fail to read ledger if it is deleted");
        } catch (BKException bke) {
            assertEquals(Code.NoSuchLedgerExistsException, bke.getCode());
        }

    }

    @Test
    public void testProcessLedgers() throws Exception {
        final int numLedgers = 100;
        createNumLedgers(numLedgers);

        final CountDownLatch processLatch = new CountDownLatch(numLedgers);
        final CompletableFuture<Void> doneFuture = new CompletableFuture<>();
        lm.asyncProcessLedgers(
            (l, cb) -> processLatch.countDown(),
            (rc, path, ctx) -> {
                if (Code.OK == rc) {
                    FutureUtils.complete(doneFuture, null);
                } else {
                    FutureUtils.completeExceptionally(doneFuture, BKException.create(rc));
                }
            },
            null,
            Code.OK,
            Code.MetaStoreException);

        result(doneFuture);
        processLatch.await();
    }

    @Test
    public void testLedgerRangeIterator() throws Exception {
        final int numLedgers = 100;
        createNumLedgers(numLedgers);

        long nextLedgerId = 0L;
        LedgerRangeIterator iter = lm.getLedgerRanges(0);
        while (iter.hasNext()) {
            LedgerRange lr = iter.next();
            for (Long lid : lr.getLedgers()) {
                assertEquals(nextLedgerId, lid.longValue());
                ++nextLedgerId;
            }
        }
        assertEquals((long) numLedgers, nextLedgerId);
    }

    private void createNumLedgers(int numLedgers) throws Exception {
        List<CompletableFuture<Versioned<LedgerMetadata>>> createFutures = new ArrayList<>(numLedgers);
        for (int i = 0; i < numLedgers; i++) {
            LedgerMetadata metadata = LedgerMetadataBuilder.create().withId(i)
                .withEnsembleSize(3).withWriteQuorumSize(3).withAckQuorumSize(2)
                .withPassword("test-password".getBytes(UTF_8))
                .withDigestType(DigestType.CRC32C.toApiDigestType())
                .newEnsembleEntry(0L, createNumBookies(3)).build();
            createFutures.add(lm.createLedgerMetadata(i, metadata));
        }
        FutureUtils.result(FutureUtils.collect(createFutures));
    }

    @Test
    public void testRegisterLedgerMetadataListener() throws Exception {
        long ledgerId = System.currentTimeMillis();

        // create a ledger metadata
        LedgerMetadata metadata = LedgerMetadataBuilder.create().withId(ledgerId)
            .withEnsembleSize(3).withWriteQuorumSize(3).withAckQuorumSize(2)
            .withPassword("test-password".getBytes(UTF_8))
            .withDigestType(DigestType.CRC32C.toApiDigestType())
            .newEnsembleEntry(0L, createNumBookies(3)).build();
        result(lm.createLedgerMetadata(ledgerId, metadata));
        Versioned<LedgerMetadata> readMetadata = lm.readLedgerMetadata(ledgerId).get();
        log.info("Create ledger metadata : {}", readMetadata.getValue());

        // register first listener

        LinkedBlockingQueue<Versioned<LedgerMetadata>> metadataQueue1 = new LinkedBlockingQueue<>();
        LedgerMetadataListener listener1 = (lid, m) -> {
            log.info("[listener1] Received ledger {} metadata : {}", lid, m);
            metadataQueue1.add(m);
        };
        log.info("Registered first listener for ledger {}", ledgerId);
        lm.registerLedgerMetadataListener(ledgerId, listener1);
        // we should receive a metadata notification when a ledger is created
        Versioned<LedgerMetadata> notifiedMetadata = metadataQueue1.take();
        assertEquals(readMetadata, notifiedMetadata);
        ValueStream<LedgerMetadata> lms = lm.getLedgerMetadataStream(ledgerId);
        assertNotNull(lms.waitUntilWatched());
        assertNotNull(result(lms.waitUntilWatched()));

        // register second listener

        LinkedBlockingQueue<Versioned<LedgerMetadata>> metadataQueue2 = new LinkedBlockingQueue<>();
        LedgerMetadataListener listener2 = (lid, m) -> {
            log.info("[listener2] Received ledger {} metadata : {}", lid, m);
            metadataQueue2.add(m);
        };
        log.info("Registered second listener for ledger {}", ledgerId);
        lm.registerLedgerMetadataListener(ledgerId, listener2);
        Versioned<LedgerMetadata> notifiedMetadata2 = metadataQueue2.take();
        assertEquals(readMetadata, notifiedMetadata2);
        assertNotNull(lm.getLedgerMetadataStream(ledgerId));

        // update the metadata
        lm.writeLedgerMetadata(ledgerId,
                               LedgerMetadataBuilder.from(metadata).newEnsembleEntry(10L, createNumBookies(3)).build(),
                               notifiedMetadata.getVersion()).get();
        readMetadata = lm.readLedgerMetadata(ledgerId).get();
        assertEquals(readMetadata, metadataQueue1.take());
        assertEquals(readMetadata, metadataQueue2.take());
        lms = lm.getLedgerMetadataStream(ledgerId);
        assertNotNull(lms);
        assertEquals(2, lms.getNumConsumers());

        // remove listener2
        lm.unregisterLedgerMetadataListener(ledgerId, listener2);
        lms = lm.getLedgerMetadataStream(ledgerId);
        assertNotNull(lms);
        assertEquals(1, lms.getNumConsumers());

        // update the metadata again
        lm.writeLedgerMetadata(ledgerId,
                               LedgerMetadataBuilder.from(metadata).newEnsembleEntry(20L, createNumBookies(3)).build(),
                               readMetadata.getVersion()).get();
        readMetadata = lm.readLedgerMetadata(ledgerId).get();
        assertEquals(readMetadata, metadataQueue1.take());
        assertNull(metadataQueue2.poll());

        // remove listener1
        lm.unregisterLedgerMetadataListener(ledgerId, listener1);
        // the value stream will be removed
        while (lm.getLedgerMetadataStream(ledgerId) != null) {
            TimeUnit.MILLISECONDS.sleep(100);
        }
        assertEquals(0, lms.getNumConsumers());

        // update the metadata again
        lm.writeLedgerMetadata(ledgerId,
                               LedgerMetadataBuilder.from(metadata).newEnsembleEntry(30L, createNumBookies(3)).build(),
                               readMetadata.getVersion()).get();
        readMetadata = lm.readLedgerMetadata(ledgerId).get();
        assertNull(metadataQueue1.poll());
        assertNull(metadataQueue2.poll());

        log.info("Registered first listener for ledger {} again", ledgerId);
        lm.registerLedgerMetadataListener(ledgerId, listener1);
        notifiedMetadata = metadataQueue1.take();
        assertEquals(readMetadata, notifiedMetadata);
        lms = lm.getLedgerMetadataStream(ledgerId);
        assertNotNull(lms);
        assertEquals(1, lms.getNumConsumers());

        // delete the ledger
        lm.removeLedgerMetadata(ledgerId, readMetadata.getVersion()).get();
        // the listener will eventually be removed
        while (lm.getLedgerMetadataStream(ledgerId) != null) {
            TimeUnit.MILLISECONDS.sleep(100);
        }
        assertEquals(1, lms.getNumConsumers());
        assertNull(metadataQueue1.poll());
        assertNull(metadataQueue2.poll());
    }

    @Test
    public void testRegisterListenerRetriesWhenReadFails() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        when(etcd.kvClient.get(any(ByteSequence.class)))
                .thenReturn(FutureUtils.exception(new IOException("etcd unavailable")))
                .thenReturn(etcd.readResponse(10L));

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        etcd.runScheduledTasks();

        verify(etcd.kvClient, times(2)).get(any(ByteSequence.class));
        assertEquals(List.of(10L), etcd.notifiedRevisions);
        etcd.sendUpdate(11L);
        assertEquals(List.of(10L, 11L), etcd.notifiedRevisions);
    }

    @Test
    public void testRegisterListenerRetriesWhenWatchFails() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        CompletableFuture<EtcdWatcher> failingWatch = new CompletableFuture<>();
        when(etcd.watchClient.watch(any(ByteSequence.class), any(WatchOption.class), any()))
                .thenReturn(failingWatch)
                .thenReturn(FutureUtils.value(mock(EtcdWatcher.class)));
        when(etcd.kvClient.get(any(ByteSequence.class)))
                .thenReturn(etcd.readResponse(10L))
                .thenReturn(etcd.readResponse(12L));

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        failingWatch.completeExceptionally(new IOException("watch failed"));
        etcd.runScheduledTasks();

        verify(etcd.watchClient, times(2)).watch(any(ByteSequence.class), any(WatchOption.class), any());
        assertEquals(List.of(10L, 12L), etcd.notifiedRevisions);
        etcd.sendUpdate(13L);
        assertEquals(List.of(10L, 12L, 13L), etcd.notifiedRevisions);
    }

    @Test
    public void testUnregisteredListenerIsNotRegisteredAgain() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        when(etcd.kvClient.get(any(ByteSequence.class)))
                .thenReturn(FutureUtils.exception(new IOException("etcd unavailable")))
                .thenReturn(etcd.readResponse(10L));

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        etcd.lm.unregisterLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        etcd.runScheduledTasks();

        verify(etcd.kvClient, times(1)).get(any(ByteSequence.class));
        assertTrue(etcd.notifiedRevisions.isEmpty());
        assertNull(etcd.lm.getLedgerMetadataStream(etcd.ledgerId));
    }

    @Test
    public void testRegisterListenerRetriesBackOffUpToALimit() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        when(etcd.kvClient.get(any(ByteSequence.class)))
                .thenReturn(FutureUtils.exception(new IOException("etcd unavailable")));

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        for (int i = 0; i < 7; i++) {
            etcd.scheduledTasks.remove().run();
        }

        ArgumentCaptor<Long> delays = ArgumentCaptor.forClass(Long.class);
        verify(etcd.scheduler, times(8))
                .schedule(any(Runnable.class), delays.capture(), eq(TimeUnit.MILLISECONDS));
        assertEquals(List.of(200L, 400L, 800L, 1600L, 3200L, 6400L, 10_000L, 10_000L), delays.getAllValues());
    }

    @Test
    public void testRegisterListenerNotRetriedWhenEtcdClientIsClosed() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        when(etcd.kvClient.get(any(ByteSequence.class)))
                .thenReturn(FutureUtils.exception(new ClosedClientException("closed")));

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);

        verify(etcd.scheduler, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testRegisterListenerNotRetriedWhenLedgerManagerIsClosed() throws Exception {
        FakedEtcd etcd = new FakedEtcd();
        CompletableFuture<GetResponse> read = new CompletableFuture<>();
        when(etcd.kvClient.get(any(ByteSequence.class))).thenReturn(read);

        etcd.lm.registerLedgerMetadataListener(etcd.ledgerId, etcd.listener);
        etcd.lm.close();
        read.completeExceptionally(new IOException("etcd unavailable"));

        verify(etcd.scheduler).shutdownNow();
        verify(etcd.scheduler, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    }

    private static class FakedEtcd {

        private final long ledgerId = 1L;
        private final Queue<Runnable> scheduledTasks = new ArrayDeque<>();
        private final List<Long> notifiedRevisions = new ArrayList<>();
        private final LedgerMetadataListener listener =
                (lid, m) -> notifiedRevisions.add(((LongVersion) m.getVersion()).getLongVersion());
        private final KV kvClient = mock(KV.class);
        private final EtcdWatchClient watchClient = mock(EtcdWatchClient.class);
        private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        private final ByteString metadataBytes;
        private final EtcdLedgerManager lm;

        FakedEtcd() throws IOException {
            Client client = mock(Client.class);
            when(client.getKVClient()).thenReturn(kvClient);
            when(watchClient.watch(any(ByteSequence.class), any(WatchOption.class), any()))
                    .thenReturn(FutureUtils.value(mock(EtcdWatcher.class)));
            when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
                scheduledTasks.add(invocation.getArgument(0));
                return null;
            });
            metadataBytes = ByteString.copyFrom(new LedgerMetadataSerDe().serialize(LedgerMetadataBuilder.create()
                    .withId(ledgerId)
                    .withEnsembleSize(3).withWriteQuorumSize(3).withAckQuorumSize(2)
                    .withPassword("test-password".getBytes(UTF_8))
                    .withDigestType(DigestType.CRC32C.toApiDigestType())
                    .newEnsembleEntry(0L, createNumBookies(3))
                    .build()));
            lm = new EtcdLedgerManager(client, "test", watchClient, scheduler);
        }

        CompletableFuture<GetResponse> readResponse(long revision) {
            RangeResponse response = RangeResponse.newBuilder()
                    .setHeader(ResponseHeader.newBuilder().setRevision(revision))
                    .addKvs(KeyValue.newBuilder().setValue(metadataBytes))
                    .setCount(1)
                    .build();
            return FutureUtils.value(new GetResponse(response, ByteSequence.EMPTY));
        }

        void runScheduledTasks() {
            Runnable task;
            while ((task = scheduledTasks.poll()) != null) {
                task.run();
            }
        }

        @SuppressWarnings("unchecked")
        void sendUpdate(long revision) {
            ArgumentCaptor<BiConsumer<WatchResponse, Throwable>> watchConsumer =
                    ArgumentCaptor.forClass(BiConsumer.class);
            verify(watchClient, atLeastOnce())
                    .watch(any(ByteSequence.class), any(WatchOption.class), watchConsumer.capture());
            io.etcd.jetcd.api.WatchResponse response = io.etcd.jetcd.api.WatchResponse.newBuilder()
                    .setHeader(ResponseHeader.newBuilder().setRevision(revision))
                    .addEvents(Event.newBuilder()
                            .setType(Event.EventType.PUT)
                            .setKv(KeyValue.newBuilder().setValue(metadataBytes)))
                    .build();
            watchConsumer.getValue().accept(new WatchResponse(response), null);
        }
    }

    static List<BookieId> createNumBookies(int numBookies) {
        return IntStream.range(0, numBookies)
            .mapToObj(idx -> BookieId.parse("127.0.0.1:" + (3181 + idx)))
            .collect(Collectors.toList());
    }
}

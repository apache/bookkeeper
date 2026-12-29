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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.bookkeeper.metadata.etcd;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.bookkeeper.metadata.etcd.EtcdLedgerManagerTest.createNumBookies;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.api.Event;
import io.etcd.jetcd.api.KeyValue;
import io.etcd.jetcd.api.RangeResponse;
import io.etcd.jetcd.api.ResponseHeader;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.watch.WatchResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.meta.LedgerMetadataSerDe;
import org.apache.bookkeeper.metadata.etcd.helpers.ValueStream;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks.LedgerMetadataListener;
import org.apache.bookkeeper.versioning.LongVersion;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

/**
 * Tests for ledger metadata listener registration and cleanup.
 */
class EtcdLedgerManagerListenerTest {

    @Test
    void testRegisterWhileLastWatcherIsClosing() throws Exception {
        long ledgerId = 1L;
        LedgerMetadata metadata = LedgerMetadataBuilder.create().withId(ledgerId)
                .withPassword(new byte[0]).withDigestType(DigestType.CRC32C)
                .newEnsembleEntry(0L, createNumBookies(3)).build();
        KeyValue value = KeyValue.newBuilder()
                .setValue(ByteString.copyFrom(new LedgerMetadataSerDe().serialize(metadata))).build();
        GetResponse initial = new GetResponse(RangeResponse.newBuilder()
                .setHeader(ResponseHeader.newBuilder().setRevision(10L))
                .setCount(1).addKvs(value).build(), ByteSequence.EMPTY);
        Client client = mock(Client.class);
        KV kv = mock(KV.class);
        when(client.getKVClient()).thenReturn(kv);
        when(kv.get(any(ByteSequence.class))).thenReturn(completedFuture(initial));

        CompletableFuture<Void> firstClose = new CompletableFuture<>();
        EtcdWatcher first = mock(EtcdWatcher.class);
        EtcdWatcher second = mock(EtcdWatcher.class);
        when(first.closeAsync()).thenReturn(firstClose);
        when(second.closeAsync()).thenReturn(completedFuture(null));

        try (MockedConstruction<EtcdWatchClient> clients = mockConstruction(EtcdWatchClient.class);
             EtcdLedgerManager manager = new EtcdLedgerManager(client, "test")) {
            when(clients.constructed().get(0).watch(any(), any(), any()))
                    .thenReturn(completedFuture(first)).thenReturn(completedFuture(second));
            LedgerMetadataListener listener = mock(LedgerMetadataListener.class);
            manager.registerLedgerMetadataListener(ledgerId, listener);
            manager.unregisterLedgerMetadataListener(ledgerId, listener);
            verify(first).closeAsync();

            List<Long> revisions = new ArrayList<>();
            LedgerMetadataListener replacement = (id, m) ->
                    revisions.add(((LongVersion) m.getVersion()).getLongVersion());
            manager.registerLedgerMetadataListener(ledgerId, replacement);
            ValueStream<LedgerMetadata> stream = manager.getLedgerMetadataStream(ledgerId);
            stream.accept(update(11L, value), null);
            assertEquals(List.of(10L, 11L), revisions);

            firstClose.complete(null);
            stream.accept(update(12L, value), null);
            assertEquals(List.of(10L, 11L, 12L), revisions);

            manager.unregisterLedgerMetadataListener(ledgerId, replacement);
            verify(second).closeAsync();
            assertNull(manager.getLedgerMetadataStream(ledgerId));
        }
    }

    private static WatchResponse update(long revision, KeyValue value) {
        return new WatchResponse(io.etcd.jetcd.api.WatchResponse.newBuilder()
                .setHeader(ResponseHeader.newBuilder().setRevision(revision))
                .addEvents(Event.newBuilder().setType(Event.EventType.PUT).setKv(value))
                .build());
    }
}

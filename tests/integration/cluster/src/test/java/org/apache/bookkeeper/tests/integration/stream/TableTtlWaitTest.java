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

package org.apache.bookkeeper.tests.integration.stream;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.bookkeeper.api.StorageClient;
import org.apache.bookkeeper.api.kv.PTable;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.InjectMocks;
import org.mockito.Mock;

/** Exercise the TTL check with a table that keeps the value visible for one poll past its TTL. */
class TableTtlWaitTest {

    @Mock
    private StorageAdminClient admin;
    @Mock
    private StorageClient client;
    @Mock
    private PTable<ByteBuf, ByteBuf> table;
    @InjectMocks
    private TableClientSimpleTest fixture;

    private long ttlNanos;
    private long writtenAt;
    private ByteBuf value;
    private boolean firstRead = true;
    private ByteBuf staleRead;
    private boolean expired;

    @Test
    @Timeout(30)
    void testWaitsForConfiguredTtl() throws Exception {
        try (AutoCloseable ignored = openMocks(this)) {
            when(admin.createNamespace(anyString(), any())).thenReturn(completedFuture(null));
            when(admin.createStream(anyString(), anyString(), any())).thenAnswer(call -> {
                StreamConfiguration config = call.getArgument(2);
                ttlNanos = SECONDS.toNanos(config.getTtlSeconds());
                return completedFuture(null);
            });
            when(client.openPTable(anyString())).thenReturn(completedFuture(table));
            when(client.openPTable(anyString(), anyString())).thenReturn(completedFuture(table));
            when(table.put(any(), any(), any())).thenAnswer(call -> {
                value = call.getArgument(2);
                writtenAt = System.nanoTime();
                return completedFuture(null);
            });
            when(table.get(any(), any())).thenAnswer(call -> {
                // Reserve the stale copy for a poll even if the test pauses after the write.
                if (firstRead || System.nanoTime() - writtenAt < ttlNanos) {
                    firstRead = false;
                    return completedFuture(Unpooled.unreleasableBuffer(value));
                }
                if (staleRead == null) {
                    staleRead = value.copy();
                    return completedFuture(staleRead);
                }
                expired = true;
                return completedFuture(null);
            });

            fixture.testTableTtl();

            assertTrue(expired, "Expected a read to observe expiry");
            assertEquals(0, staleRead.refCnt(), "The retry must release the previous read");
        }
    }
}

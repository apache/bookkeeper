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

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.bookkeeper.api.StorageClient;
import org.apache.bookkeeper.api.kv.PTable;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;

/** Checks the TTL fixture's read assertions and buffer releases with scripted table responses. */
class TableTtlReadTest {

    @Mock
    private StorageAdminClient adminClient;
    @Mock
    private StorageClient storageClient;
    @Mock
    private PTable<ByteBuf, ByteBuf> table;
    @InjectMocks
    private TableClientSimpleTest fixture;

    private AutoCloseable mocks;
    private ByteBuf initialValue;

    @BeforeEach
    void setUp() {
        mocks = openMocks(this);
        when(adminClient.createNamespace(anyString(), any())).thenReturn(completedFuture(null));
        when(adminClient.createStream(anyString(), anyString(), any())).thenReturn(completedFuture(null));
        when(storageClient.openPTable(anyString())).thenReturn(completedFuture(table));
        when(storageClient.openPTable(anyString(), anyString())).thenReturn(completedFuture(table));
        when(table.put(any(), any(), any())).thenReturn(completedFuture(null));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (initialValue != null && initialValue.refCnt() > 0) {
            initialValue.release();
        }
        mocks.close();
    }

    @Test
    void testTableTtlAcceptsMissingValueOnSecondRead() throws Exception {
        initialValue = Unpooled.copiedBuffer("val", UTF_8);
        when(table.get(any(), any())).thenReturn(completedFuture(initialValue)).thenReturn(completedFuture(null));

        fixture.testTableTtl();

        verify(table, atLeast(2)).get(any(), any());
        assertEquals(0, initialValue.refCnt());
    }

    @Test
    void testTableTtlRejectsMissingInitialValue() {
        when(table.get(any(), any())).thenReturn(completedFuture(null));

        assertThrows(AssertionError.class, fixture::testTableTtl);
        verify(table).get(any(), any());
    }

    @Test
    void testTableTtlReleasesMismatchedInitialValue() {
        initialValue = Unpooled.copiedBuffer("wrong", UTF_8);
        when(table.get(any(), any())).thenReturn(completedFuture(initialValue));

        assertThrows(AssertionError.class, fixture::testTableTtl);
        verify(table).get(any(), any());
        assertEquals(0, initialValue.refCnt());
    }
}

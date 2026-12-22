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
import static java.util.concurrent.CompletableFuture.failedFuture;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;

import java.util.concurrent.CancellationException;
import org.apache.bookkeeper.api.StorageClient;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;

class TableTtlNamespaceTest {

    @Mock
    private StorageAdminClient admin;
    @Mock
    private StorageClient client;
    @InjectMocks
    private TableClientSimpleTest fixture;

    @Test
    void testTtlOpensStreamInCreatedNamespace() throws Exception {
        try (AutoCloseable ignored = openMocks(this)) {
            when(admin.createNamespace(anyString(), any())).thenReturn(completedFuture(null));
            when(admin.createStream(anyString(), anyString(), any())).thenReturn(completedFuture(null));

            // Stop at table lookup so this check is independent of writes and expiry.
            CancellationException stopAtOpen = new CancellationException();
            when(client.openPTable(anyString())).thenReturn(failedFuture(stopAtOpen));
            when(client.openPTable(anyString(), anyString())).thenReturn(failedFuture(stopAtOpen));
            assertThrows(CancellationException.class, fixture::testTableTtl);

            ArgumentCaptor<String> namespace = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<String> stream = ArgumentCaptor.forClass(String.class);
            verify(admin).createStream(namespace.capture(), stream.capture(), any());
            verify(client).openPTable(namespace.getValue(), stream.getValue());
        }
    }
}

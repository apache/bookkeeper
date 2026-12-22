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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

/**
 * Tests for {@link ZooKeeperClientUtils}.
 */
public class TestZooKeeperClientUtils {

    private final ZooKeeperClient client = mock(ZooKeeperClient.class);
    private final ZooKeeper original = mock(ZooKeeper.class);

    @BeforeEach
    public void setUp() throws Exception {
        when(client.get()).thenReturn(original);
    }

    @Test
    public void testExpireSessionClosesTemporaryClientOnTimeout() throws Exception {
        // The temporary client never delivers SyncConnected to its watcher.
        InterruptedException closeFailure = new InterruptedException("close");
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class,
                (zk, context) -> doThrow(closeFailure).when(zk).close())) {
            KeeperException failure = assertThrows(KeeperException.ConnectionLossException.class,
                    () -> ZooKeeperClientUtils.expireSession(client, "localhost:2181", 1));
            assertEquals(1, clients.constructed().size());
            verify(clients.constructed().get(0)).close();
            verify(original, never()).close();
            assertArrayEquals(new Throwable[]{closeFailure}, failure.getSuppressed());
        }
    }

    @Test
    public void testExpireSessionClosesTemporaryClientOnInterrupt() throws Exception {
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class,
                (zk, context) -> Thread.currentThread().interrupt())) {
            assertThrows(InterruptedException.class,
                    () -> ZooKeeperClientUtils.expireSession(client, "localhost:2181", 1000));
            verify(clients.constructed().get(0)).close();
            verify(original, never()).close();
        } finally {
            Thread.interrupted();
        }
    }
}

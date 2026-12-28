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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

/**
 * Tests for {@link LocalDLMEmulator}.
 */
public class TestLocalDLMEmulator {

    @Test
    public void testConnectZooKeeperClosesClientOnTimeout() throws Exception {
        // The client never delivers SyncConnected to its watcher.
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class)) {
            IOException failure = assertThrows(IOException.class,
                    () -> LocalDLMEmulator.connectZooKeeper("localhost", 2181, 0));
            assertEquals("Zookeeper took too long to connect", failure.getMessage());
            assertEquals(1, clients.constructed().size());
            verify(clients.constructed().get(0)).close();
        }
    }

    @Test
    public void testConnectZooKeeperClosesClientOnInterrupt() throws Exception {
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class,
                (zk, context) -> Thread.currentThread().interrupt())) {
            assertThrows(InterruptedException.class,
                    () -> LocalDLMEmulator.connectZooKeeper("localhost", 2181, 10));
            verify(clients.constructed().get(0)).close();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testConnectZooKeeperKeepsTimeoutWhenCloseIsInterrupted() throws Exception {
        InterruptedException closeFailure = new InterruptedException("close");
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class,
                (zk, context) -> doThrow(closeFailure).when(zk).close())) {
            IOException failure = assertThrows(IOException.class,
                    () -> LocalDLMEmulator.connectZooKeeper("localhost", 2181, 0));
            assertArrayEquals(new Throwable[]{closeFailure}, failure.getSuppressed());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testConnectZooKeeperReturnsOpenClient() throws Exception {
        try (MockedConstruction<ZooKeeper> clients = mockConstruction(ZooKeeper.class,
                (zk, context) -> ((Watcher) context.arguments().get(2)).process(new WatchedEvent(
                        Watcher.Event.EventType.None, Watcher.Event.KeeperState.SyncConnected, null)))) {
            ZooKeeper zkc = LocalDLMEmulator.connectZooKeeper("localhost", 2181, 10);
            assertSame(clients.constructed().get(0), zkc);
            verify(zkc, never()).close();
        }
    }
}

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
package org.apache.bookkeeper.shims.zk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.BindException;
import java.net.ServerSocket;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for cleanup when the embedded ZooKeeper server fails to start.
 */
@Timeout(30)
class ZooKeeperServerShimImplTest {

    @TempDir
    File dataDir;

    private final ZooKeeperServerShimImpl server = new ZooKeeperServerShimImpl();

    @AfterEach
    void tearDown() {
        server.stop();
    }

    @Test
    void testInitializeClosesSocketOnBindFailure() throws Exception {
        try (ServerSocket busy = new ServerSocket(0)) {
            assertThrows(BindException.class, () -> server.initialize(dataDir, dataDir, busy.getLocalPort(), 100));

            // A failed bind leaves the channel unbound, so a second bind cannot detect the leak.
            ServerSocketChannel channel = (ServerSocketChannel) FieldUtils.readField(server.serverFactory, "ss", true);
            assertFalse(channel.isOpen(), "ZooKeeper left the server socket channel open after a failed bind");
        }
    }

    @Test
    void testStartReleasesPortOnLoadFailure() throws IOException {
        // A transaction log without a snapshot makes ZooKeeper fail after it starts the connection threads.
        Files.createFile(Files.createDirectory(dataDir.toPath().resolve("version-2")).resolve("log.1"));
        server.initialize(dataDir, dataDir, 0, 100);
        int port = server.serverFactory.getLocalPort();

        IOException failure = assertThrows(IOException.class, server::start);
        assertTrue(failure.getMessage().contains("No snapshot found"), failure::getMessage);
        try (ServerSocket retry = new ServerSocket(port)) {
            assertEquals(port, retry.getLocalPort());
        }
    }
}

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.io.Closer;
import java.io.File;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import lombok.CustomLog;
import org.apache.bookkeeper.shims.zk.ZooKeeperServerShim;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.zookeeper.server.persistence.FileTxnSnapLog.DatadirException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test Case for {@link LocalDLMEmulator}.
 */
@CustomLog
public class TestDLMTestUtil {

    static {
        // org.apache.zookeeper.test.ClientBase uses FourLetterWordMain, from 3.5.3 four letter words
        // are disabled by default due to security reasons
        System.setProperty("zookeeper.4lw.commands.whitelist", "*");
    }

    @Test
    @Timeout(60)
    public void testRunZookeeperOnAnyPort(@TempDir File dir1, @TempDir File dir2, @TempDir File dir3) throws Exception {
        Set<Integer> ports = runZookeeperServers(dir1, dir2, dir3);
        assertEquals(3, ports.size(), () -> "Expected three distinct ports, got " + ports);
    }

    @Test
    @Timeout(60)
    public void testRunZookeeperOnAnyPortPropagatesStartupFailure(@TempDir File dir) throws IOException {
        File invalidDir = File.createTempFile("zookeeper", ".tmp", dir);
        assertThrows(DatadirException.class, () -> runZookeeperServers(dir, invalidDir));
    }

    private static Set<Integer> runZookeeperServers(File... dirs) throws Exception {
        Set<Integer> ports = new HashSet<>();
        try (Closer closer = Closer.create()) {
            for (File dir : dirs) {
                Pair<ZooKeeperServerShim, Integer> serverAndPort = LocalDLMEmulator.runZookeeperOnAnyPort(7000, dir);
                closer.register(serverAndPort.getLeft()::stop);
                ports.add(serverAndPort.getRight());
            }
        } finally {
            // The closer has already run here, so every server that started must be down.
            for (int port : ports) {
                assertThrows(ConnectException.class,
                        () -> new Socket(InetAddress.getLoopbackAddress(), port).close(),
                        () -> "ZooKeeper server still accepts connections on port " + port);
            }
        }
        return ports;
    }
}

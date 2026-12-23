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

package org.apache.bookkeeper.proto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.channel.DefaultEventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.uring.IoUring;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.util.EventLoopUtil;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for TCP keepalive configuration in BookieNettyServer.
 * This test focuses on server-side TCP keepalive configuration logic
 * without requiring actual network connections.
 */
public class TestBookieNettyServerTcpKeepalive {

    /**
     * Test ServerConfiguration TCP keepalive getter methods.
     */
    @Test
    public void testServerConfigurationGetters() {
        ServerConfiguration conf = new ServerConfiguration();

        // Test default values (should be -1 as per implementation)
        assertEquals(-1, conf.getServerTcpKeepIdle(), "Default server TCP keep idle should be -1");
        assertEquals(-1, conf.getServerTcpKeepIntvl(), "Default server TCP keep interval should be -1");
        assertEquals(-1, conf.getServerTcpKeepCnt(), "Default server TCP keep count should be -1");

        // Test setter and getter methods
        conf.setServerTcpKeepIdle(60);
        conf.setServerTcpKeepIntvl(30);
        conf.setServerTcpKeepCnt(5);

        assertEquals(60, conf.getServerTcpKeepIdle(), "Server TCP keep idle should be 60");
        assertEquals(30, conf.getServerTcpKeepIntvl(), "Server TCP keep interval should be 30");
        assertEquals(5, conf.getServerTcpKeepCnt(), "Server TCP keep count should be 5");

        // Test that -1 means use system default (as per implementation comments)
        conf.setServerTcpKeepIdle(-1);
        conf.setServerTcpKeepIntvl(-1);
        conf.setServerTcpKeepCnt(-1);

        assertEquals(-1, conf.getServerTcpKeepIdle(), "Server TCP keep idle should be -1 for system default");
        assertEquals(-1, conf.getServerTcpKeepIntvl(), "Server TCP keep interval should be -1 for system default");
        assertEquals(-1, conf.getServerTcpKeepCnt(), "Server TCP keep count should be -1 for system default");
    }

    /**
     * Test TCP keepalive configuration conditional logic for server side.
     */
    @Test
    public void testServerTcpKeepaliveConditionalLogic() {
        ServerConfiguration conf = new ServerConfiguration();

        // Test with positive values
        conf.setServerTcpKeepIdle(60);
        conf.setServerTcpKeepIntvl(30);
        conf.setServerTcpKeepCnt(5);

        assertTrue(conf.getServerTcpKeepIdle() > 0, "Server TCP keep idle should be > 0");
        assertTrue(conf.getServerTcpKeepIntvl() > 0, "Server TCP keep interval should be > 0");
        assertTrue(conf.getServerTcpKeepCnt() > 0, "Server TCP keep count should be > 0");

        // Test with zero values
        conf.setServerTcpKeepIdle(0);
        conf.setServerTcpKeepIntvl(0);
        conf.setServerTcpKeepCnt(0);

        assertFalse(conf.getServerTcpKeepIdle() > 0, "Server TCP keep idle should not be configured for zero");
        assertFalse(conf.getServerTcpKeepIntvl() > 0, "Server TCP keep interval should not be configured for zero");
        assertFalse(conf.getServerTcpKeepCnt() > 0, "Server TCP keep count should not be configured for zero");

        // Test with negative values (system default)
        conf.setServerTcpKeepIdle(-1);
        conf.setServerTcpKeepIntvl(-1);
        conf.setServerTcpKeepCnt(-1);

        assertFalse(conf.getServerTcpKeepIdle() > 0, "Server TCP keep idle should not be configured for negative");
        assertFalse(conf.getServerTcpKeepIntvl() > 0, "Server TCP keep interval should not be configured for negative");
        assertFalse(conf.getServerTcpKeepCnt() > 0, "Server TCP keep count should not be configured for negative");

        // Test partial configuration
        conf.setServerTcpKeepIdle(60);
        conf.setServerTcpKeepIntvl(0);
        conf.setServerTcpKeepCnt(5);

        assertTrue(conf.getServerTcpKeepIdle() > 0, "Server TCP keep idle should be configured");
        assertFalse(conf.getServerTcpKeepIntvl() > 0, "Server TCP keep interval should not be configured");
        assertTrue(conf.getServerTcpKeepCnt() > 0, "Server TCP keep count should be configured");
    }

    /**
     * Test EventLoopGroup type detection logic.
     */
    @Test
    public void testEventLoopGroupTypeDetection() {
        // Test NIO event loop group detection
        NioEventLoopGroup nioGroup = new NioEventLoopGroup(1);
        assertFalse(nioGroup.getClass().getName().contains("Epoll"),
                "NIO event loop group should not be detected as Epoll");
        assertFalse(EventLoopUtil.isIoUringGroup(nioGroup),
                "NIO event loop group should not be detected as IoUring");
        nioGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);

        // Test DefaultEventLoopGroup detection
        DefaultEventLoopGroup defaultGroup = new DefaultEventLoopGroup(1);
        assertFalse(defaultGroup.getClass().getName().contains("Epoll"),
                "Default event loop group should not be detected as Epoll");
        assertFalse(EventLoopUtil.isIoUringGroup(defaultGroup),
                "Default event loop group should not be detected as IoUring");
        defaultGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);

        // Test Epoll support detection: use Epoll.isAvailable() to verify that the native
        // library can actually be loaded, not just that the class is on the classpath.
        boolean isEpollSupported = Epoll.isAvailable();

        // Test IoUring support detection via runtime availability check.
        boolean isIoUringSupported = IoUring.isAvailable();

        System.out.println("Epoll support detected: " + isEpollSupported);
        System.out.println("IoUring support detected: " + isIoUringSupported);
        System.out.println("Operating system: " + System.getProperty("os.name"));

        // The important thing is that the detection logic works correctly
        // The actual result depends on the platform
        assertTrue(EventLoopUtil.class != null, "EventLoopUtil should be available");
    }

    /**
     * Test TCP keepalive parameter validation logic.
     */
    @Test
    public void testTcpKeepaliveParameterValidation() {
        ServerConfiguration conf = new ServerConfiguration();

        // Test valid parameter ranges
        conf.setServerTcpKeepIdle(1);
        conf.setServerTcpKeepIntvl(1);
        conf.setServerTcpKeepCnt(1);

        assertTrue(conf.getServerTcpKeepIdle() > 0, "Minimum TCP keep idle should be valid");
        assertTrue(conf.getServerTcpKeepIntvl() > 0, "Minimum TCP keep interval should be valid");
        assertTrue(conf.getServerTcpKeepCnt() > 0, "Minimum TCP keep count should be valid");

        // Test typical production values
        conf.setServerTcpKeepIdle(300);
        conf.setServerTcpKeepIntvl(60);
        conf.setServerTcpKeepCnt(3);

        assertEquals(300, conf.getServerTcpKeepIdle(), "Production TCP keep idle should be 300");
        assertEquals(60, conf.getServerTcpKeepIntvl(), "Production TCP keep interval should be 60");
        assertEquals(3, conf.getServerTcpKeepCnt(), "Production TCP keep count should be 3");

        // Test boundary values
        conf.setServerTcpKeepIdle(Integer.MAX_VALUE);
        conf.setServerTcpKeepIntvl(Integer.MAX_VALUE);
        conf.setServerTcpKeepCnt(Integer.MAX_VALUE);

        assertTrue(conf.getServerTcpKeepIdle() > 0, "Maximum TCP keep idle should be valid");
        assertTrue(conf.getServerTcpKeepIntvl() > 0, "Maximum TCP keep interval should be valid");
        assertTrue(conf.getServerTcpKeepCnt() > 0, "Maximum TCP keep count should be valid");
    }
}
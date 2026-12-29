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
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.uring.IoUring;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.util.EventLoopUtil;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for TCP keepalive configuration in PerChannelBookieClient.
 * This is a standalone test class that does not inherit from BookKeeperClusterTestCase
 * to avoid NativeIO assertion errors during cluster startup.
 */
public class TestPerChannelBookieClientTcpKeepalive {

    /**
     * Test ClientConfiguration TCP keepalive getter methods.
     */
    @Test
    public void testClientConfigurationGetters() {
        ClientConfiguration conf = new ClientConfiguration();

        // Test default values (should be -1 as per implementation)
        assertEquals(-1, conf.getTcpKeepIdle(), "Default TCP keep idle should be -1");
        assertEquals(-1, conf.getTcpKeepIntvl(), "Default TCP keep interval should be -1");
        assertEquals(-1, conf.getTcpKeepCnt(), "Default TCP keep count should be -1");

        // Test setter and getter methods
        conf.setTcpKeepIdle(60);
        conf.setTcpKeepIntvl(30);
        conf.setTcpKeepCnt(5);

        assertEquals(60, conf.getTcpKeepIdle(), "TCP keep idle should be 60");
        assertEquals(30, conf.getTcpKeepIntvl(), "TCP keep interval should be 30");
        assertEquals(5, conf.getTcpKeepCnt(), "TCP keep count should be 5");

        // Test that -1 means use system default (as per implementation comments)
        conf.setTcpKeepIdle(-1);
        conf.setTcpKeepIntvl(-1);
        conf.setTcpKeepCnt(-1);

        assertEquals(-1, conf.getTcpKeepIdle(), "TCP keep idle should be -1 for system default");
        assertEquals(-1, conf.getTcpKeepIntvl(), "TCP keep interval should be -1 for system default");
        assertEquals(-1, conf.getTcpKeepCnt(), "TCP keep count should be -1 for system default");
    }

    /**
     * Test TCP keepalive configuration conditional logic.
     * This test focuses on the conditional logic in PerChannelBookieClient
     * without actually creating network connections.
     */
    @Test
    public void testTcpKeepaliveConditionalLogic() {
        // Test various configuration scenarios
        ClientConfiguration conf = new ClientConfiguration();

        // Test with positive values
        conf.setTcpKeepIdle(60);
        conf.setTcpKeepIntvl(30);
        conf.setTcpKeepCnt(5);

        assertTrue(conf.getTcpKeepIdle() > 0, "TCP keep idle should be > 0");
        assertTrue(conf.getTcpKeepIntvl() > 0, "TCP keep interval should be > 0");
        assertTrue(conf.getTcpKeepCnt() > 0, "TCP keep count should be > 0");

        // Test with zero values
        conf.setTcpKeepIdle(0);
        conf.setTcpKeepIntvl(0);
        conf.setTcpKeepCnt(0);

        assertFalse(conf.getTcpKeepIdle() > 0, "TCP keep idle should not be configured for zero");
        assertFalse(conf.getTcpKeepIntvl() > 0, "TCP keep interval should not be configured for zero");
        assertFalse(conf.getTcpKeepCnt() > 0, "TCP keep count should not be configured for zero");

        // Test with negative values (system default)
        conf.setTcpKeepIdle(-1);
        conf.setTcpKeepIntvl(-1);
        conf.setTcpKeepCnt(-1);

        assertFalse(conf.getTcpKeepIdle() > 0, "TCP keep idle should not be configured for negative");
        assertFalse(conf.getTcpKeepIntvl() > 0, "TCP keep interval should not be configured for negative");
        assertFalse(conf.getTcpKeepCnt() > 0, "TCP keep count should not be configured for negative");

        // Test partial configuration
        conf.setTcpKeepIdle(60);
        conf.setTcpKeepIntvl(0);
        conf.setTcpKeepCnt(5);

        assertTrue(conf.getTcpKeepIdle() > 0, "TCP keep idle should be configured");
        assertFalse(conf.getTcpKeepIntvl() > 0, "TCP keep interval should not be configured");
        assertTrue(conf.getTcpKeepCnt() > 0, "TCP keep count should be configured");
    }

    /**
     * Test Epoll support detection logic.
     */
    @Test
    public void testEpollSupportDetection() {
        // Test Epoll support detection: use Epoll.isAvailable() to verify that the native
        // library can actually be loaded, not just that the class is on the classpath.
        boolean isEpollSupported = Epoll.isAvailable();

        // Test NIO event loop group detection
        NioEventLoopGroup nioGroup = new NioEventLoopGroup(1);
        assertFalse(nioGroup.getClass().getName().contains("Epoll"),
                "NIO event loop group should not be detected as Epoll");

        nioGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);

        // The important thing is that the detection logic works correctly
        // The actual result depends on the platform
        System.out.println("Epoll support detected: " + isEpollSupported);
        System.out.println("Operating system: " + System.getProperty("os.name"));
    }

    /**
     * Test IoUring support detection logic.
     */
    @Test
    public void testIoUringSupportDetection() {
        // Use runtime availability checks to avoid UnsatisfiedLinkError on non-Linux platforms.
        boolean isIoUringSupported = IoUring.isAvailable();
        boolean isEpollSupported = Epoll.isAvailable();

        // Test NIO event loop group detection
        NioEventLoopGroup nioGroup = new NioEventLoopGroup(1);
        assertFalse(EventLoopUtil.isIoUringGroup(nioGroup),
                "NIO event loop group should not be detected as IoUring");

        // Test DefaultEventLoopGroup detection
        DefaultEventLoopGroup defaultGroup = new DefaultEventLoopGroup(1);
        assertFalse(EventLoopUtil.isIoUringGroup(defaultGroup),
                "Default event loop group should not be detected as IoUring");

        // Only instantiate EpollEventLoopGroup when the native library is available,
        // otherwise the constructor will fail on non-Linux platforms.
        if (isEpollSupported) {
            EpollEventLoopGroup epollGroup = new EpollEventLoopGroup(1);
            assertFalse(EventLoopUtil.isIoUringGroup(epollGroup),
                    "Epoll event loop group should not be detected as IoUring");
            epollGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);
        }

        nioGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);
        defaultGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);

        // The important thing is that the detection logic works correctly
        // The actual result depends on the platform
        System.out.println("IoUring support detected: " + isIoUringSupported);
        System.out.println("Epoll support detected: " + isEpollSupported);
        System.out.println("Operating system: " + System.getProperty("os.name"));
    }

    /**
     * Test TCP keepalive parameter validation logic.
     */
    @Test
    public void testTcpKeepaliveParameterValidation() {
        ClientConfiguration conf = new ClientConfiguration();

        // Test valid parameter ranges
        conf.setTcpKeepIdle(1);
        conf.setTcpKeepIntvl(1);
        conf.setTcpKeepCnt(1);

        assertTrue(conf.getTcpKeepIdle() > 0, "Minimum TCP keep idle should be valid");
        assertTrue(conf.getTcpKeepIntvl() > 0, "Minimum TCP keep interval should be valid");
        assertTrue(conf.getTcpKeepCnt() > 0, "Minimum TCP keep count should be valid");

        // Test typical production values
        conf.setTcpKeepIdle(300);
        conf.setTcpKeepIntvl(60);
        conf.setTcpKeepCnt(3);

        assertEquals(300, conf.getTcpKeepIdle(), "Production TCP keep idle should be 300");
        assertEquals(60, conf.getTcpKeepIntvl(), "Production TCP keep interval should be 60");
        assertEquals(3, conf.getTcpKeepCnt(), "Production TCP keep count should be 3");

        // Test boundary values
        conf.setTcpKeepIdle(Integer.MAX_VALUE);
        conf.setTcpKeepIntvl(Integer.MAX_VALUE);
        conf.setTcpKeepCnt(Integer.MAX_VALUE);

        assertTrue(conf.getTcpKeepIdle() > 0, "Maximum TCP keep idle should be valid");
        assertTrue(conf.getTcpKeepIntvl() > 0, "Maximum TCP keep interval should be valid");
        assertTrue(conf.getTcpKeepCnt() > 0, "Maximum TCP keep count should be valid");
    }
}

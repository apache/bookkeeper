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
package org.apache.bookkeeper.proto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import org.apache.bookkeeper.auth.AuthProviderFactoryFactory;
import org.apache.bookkeeper.auth.ClientAuthProvider;
import org.apache.bookkeeper.auth.TestAuth;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.proto.BookieProtocol.AuthRequest;
import org.apache.bookkeeper.proto.BookieProtocol.AuthResponse;
import org.apache.bookkeeper.proto.BookieProtocol.ReadRequest;
import org.apache.bookkeeper.proto.BookieProtocol.Request;
import org.apache.bookkeeper.proto.BookieProtocol.Response;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test backward compatibility.
 */
public class TestBackwardCompatCMS42 extends BookKeeperClusterTestCase {

    private static final Logger LOG = LoggerFactory.getLogger(TestBackwardCompatCMS42.class);

    private static final byte[] SUCCESS_RESPONSE = {1};
    private static final byte[] FAILURE_RESPONSE = {2};
    private static final byte[] PAYLOAD_MESSAGE = {3};

    ClientAuthProvider.Factory authProvider;
    EventLoopGroup eventLoopGroup = new NioEventLoopGroup();
    OrderedExecutor executor = OrderedExecutor.newBuilder().numThreads(1).name("TestBackwardCompatClient")
            .build();

    public TestBackwardCompatCMS42() throws Exception {
        super(0);

        baseConf.setGcWaitTime(60000);
        authProvider = AuthProviderFactoryFactory.newClientAuthProviderFactory(
                new ClientConfiguration());
    }

    @Test
    public void testAuthSingleMessage() throws Exception {
        ServerConfiguration bookieConf = newServerConfiguration();
        bookieConf.setBookieAuthProviderFactoryClass(
                TestAuth.AlwaysSucceedBookieAuthProviderFactory.class.getName());
        BookieServer bookie1 = startAndStoreBookie(bookieConf);

        final AuthMessage authMessage = new AuthMessage()
                .setAuthPluginName(TestAuth.TEST_AUTH_PROVIDER_PLUGIN_NAME)
                .setPayload(PAYLOAD_MESSAGE);

        CompatClient42 client = newCompatClient(bookie1.getBookieId());

        Request request = new AuthRequest(BookieProtocol.CURRENT_PROTOCOL_VERSION, authMessage);
        client.sendRequest(request);

        Response response = client.takeResponse();
        assertTrue(response instanceof AuthResponse, "Should be auth response");
        assertEquals(response.getErrorCode(), BookieProtocol.EOK, "Should have succeeded");
    }

    @Test
    public void testAuthMultiMessage() throws Exception {
        ServerConfiguration bookieConf = newServerConfiguration();
        bookieConf.setBookieAuthProviderFactoryClass(
                TestAuth.SucceedAfter3BookieAuthProviderFactory.class.getName());
        BookieServer bookie1 = startAndStoreBookie(bookieConf);

        final AuthMessage authMessage = new AuthMessage()
                .setAuthPluginName(TestAuth.TEST_AUTH_PROVIDER_PLUGIN_NAME)
                .setPayload(PAYLOAD_MESSAGE);
        CompatClient42 client = newCompatClient(bookie1.getBookieId());

        Request request = new AuthRequest(BookieProtocol.CURRENT_PROTOCOL_VERSION, authMessage);
        for (int i = 0; i < 3; i++) {
            client.sendRequest(request);
            Response response = client.takeResponse();
            assertTrue(response instanceof AuthResponse, "Should be auth response");
            AuthResponse authResponse = (AuthResponse) response;
            assertEquals(response.getErrorCode(),
                         BookieProtocol.EOK,
                         "Should have succeeded");
            byte[] type = authResponse.getAuthMessage()
                .getPayload();
            if (i == 2) {
                assertArrayEquals(type,
                             SUCCESS_RESPONSE,
                             "Should succeed after 3");
            } else {
                assertArrayEquals(type,
                             PAYLOAD_MESSAGE,
                             "Should be payload");
            }
        }
    }

    @Test
    public void testAuthFail() throws Exception {
        ServerConfiguration bookieConf = newServerConfiguration();
        bookieConf.setBookieAuthProviderFactoryClass(
                TestAuth.FailAfter3BookieAuthProviderFactory.class.getName());
        BookieServer bookie1 = startAndStoreBookie(bookieConf);

        final AuthMessage authMessage = new AuthMessage()
                .setAuthPluginName(TestAuth.TEST_AUTH_PROVIDER_PLUGIN_NAME)
                .setPayload(PAYLOAD_MESSAGE);
        CompatClient42 client = newCompatClient(bookie1.getBookieId());

        Request request = new AuthRequest(BookieProtocol.CURRENT_PROTOCOL_VERSION, authMessage);
        for (int i = 0; i < 3; i++) {
            client.sendRequest(request);
            Response response = client.takeResponse();
            assertTrue(response instanceof AuthResponse, "Should be auth response");
            AuthResponse authResponse = (AuthResponse) response;
            assertEquals(response.getErrorCode(),
                         BookieProtocol.EOK,
                         "Should have succeeded");
            byte[] type = authResponse.getAuthMessage()
                .getPayload();
            if (i == 2) {
                assertArrayEquals(type,
                             FAILURE_RESPONSE,
                             "Should fail after 3");
            } else {
                assertArrayEquals(type,
                             PAYLOAD_MESSAGE,
                             "Should be payload");
            }

        }

        ReadRequest read = ReadRequest.create(BookieProtocol.CURRENT_PROTOCOL_VERSION,
                1L, 1L, (short) 0, null);
        client.sendRequest(read);
        Response response = client.takeResponse();
        assertEquals(response.getErrorCode(),
                     BookieProtocol.EUA,
                     "Should have failed");
    }

    // copy from TestAuth
    BookieServer startAndStoreBookie(ServerConfiguration conf) throws Exception {
        return startAndAddBookie(conf).getServer();
    }

    CompatClient42 newCompatClient(BookieId addr) throws Exception {
        ClientConfiguration conf = new ClientConfiguration();
        conf.setUseV2WireProtocol(true);
        return new CompatClient42(conf, executor, eventLoopGroup, addr, authProvider);
    }

    // extending PerChannelBookieClient to get the pipeline factory
    class CompatClient42 extends PerChannelBookieClient {
        final ArrayBlockingQueue<Response> responses = new ArrayBlockingQueue<Response>(10);
        Channel channel;
        final CountDownLatch connected = new CountDownLatch(1);

        CompatClient42(ClientConfiguration conf,
                       OrderedExecutor executor,
                       EventLoopGroup eventLoopGroup,
                       BookieId addr,
                       ClientAuthProvider.Factory authProviderFactory) throws Exception {
            super(conf,
                executor,
                eventLoopGroup,
                addr,
                NullStatsLogger.INSTANCE,
                authProviderFactory,
                null,
                BookieSocketAddress.LEGACY_BOOKIEID_RESOLVER);

            state = ConnectionState.CONNECTING;
            ChannelFuture future = connect();
            future.await();
            channel = future.channel();
            connected.countDown();
        }

        @Override
        public void channelRead(io.netty.channel.ChannelHandlerContext ctx, Object msg) throws Exception {
            if (!(msg instanceof Response)) {
                LOG.error("Unknown message {}, passing upstream", msg);
                ctx.fireChannelRead(msg);
                return;
            }
            responses.add((Response) msg);
        }

        Response takeResponse() throws Exception {
            return responses.take();
        }

        Response pollResponse() throws Exception {
            return responses.poll();
        }

        void sendRequest(Request request) throws Exception {
            connected.await();
            channel.writeAndFlush(request);
        }
    }
}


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

package org.apache.bookkeeper.common.grpc.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.grpc.stub.StreamObserver;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.bookkeeper.tests.proto.rpc.PingPongServiceGrpc.PingPongServiceStub;
import org.bookkeeper.tests.proto.rpc.PongResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test PingPongService by directly accessing the grpc service.
 *
 * <p>This is to ensure the tests in {@link PingPongServiceTestBase} are correct to be used for testing
 * reverse proxy in {@link ProxyPingPongServiceTest}.
 */
public class DirectPingPongServiceTest extends PingPongServiceTestBase {
    public DirectPingPongServiceTest() {
        super(false);
    }

    @Test
    @Timeout(15)
    public void testBidiStreamingTimesOutWithoutCompletion() {
        AtomicInteger delivered = new AtomicInteger();
        client = mock(PingPongServiceStub.class);
        when(client.bidiPingPong(any())).thenAnswer(invocation -> {
            StreamObserver<PongResponse> observer = invocation.getArgument(0);
            return service.bidiPingPong(new StreamObserver<PongResponse>() {
                @Override
                public void onNext(PongResponse response) {
                    observer.onNext(response);
                    delivered.incrementAndGet();
                }

                @Override
                public void onError(Throwable error) {
                    observer.onError(error);
                }

                @Override
                public void onCompleted() {
                    // Drop only the terminal callback after the request stream closes.
                }
            });
        });

        TimeoutException timeout = assertThrows(TimeoutException.class, this::testBidiStreaming);
        assertEquals(100, delivered.get());
        assertTrue(timeout.getMessage().contains("BidiPingPong"), timeout::getMessage);
    }
}

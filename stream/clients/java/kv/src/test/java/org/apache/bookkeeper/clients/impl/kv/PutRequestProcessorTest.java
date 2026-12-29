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
package org.apache.bookkeeper.clients.impl.kv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.clients.grpc.GrpcClientTestBase;
import org.apache.bookkeeper.clients.impl.channel.StorageServerChannel;
import org.apache.bookkeeper.clients.impl.container.StorageContainerChannel;
import org.apache.bookkeeper.clients.utils.ClientConstants;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.stream.proto.kv.rpc.PutRequest;
import org.apache.bookkeeper.stream.proto.kv.rpc.PutResponse;
import org.apache.bookkeeper.stream.proto.kv.rpc.TableServiceGrpc.TableServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.junit.jupiter.api.Test;

/**
 * Unit test of {@link PutRequestProcessor}.
 */
public class PutRequestProcessorTest extends GrpcClientTestBase {

    @Override
    protected void doSetup() throws Exception {
    }

    @Override
    protected void doTeardown() throws Exception {
    }

    protected PutResponse newSuccessResponse() {
        PutResponse resp = new PutResponse();
        resp.setHeader().setCode(StatusCode.SUCCESS);
        return resp;
    }

    protected PutRequest newRequest() {
        return new PutRequest();
    }

    @Test
    public void testProcess() throws Exception {
        @Cleanup("shutdown") ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

        StorageContainerChannel scChannel = mock(StorageContainerChannel.class);

        CompletableFuture<StorageServerChannel> serverChannelFuture = FutureUtils.createFuture();
        when(scChannel.getStorageContainerChannelFuture()).thenReturn(serverChannelFuture);

        PutResponse response = newSuccessResponse();

        AtomicReference<Object> receivedRequest = new AtomicReference<>(null);
        TableServiceImplBase tableService = new TableServiceImplBase() {

            @Override
            public void put(PutRequest request,
                            StreamObserver<PutResponse> responseObserver) {
                receivedRequest.set(request);
                complete(responseObserver);
            }

            private void complete(StreamObserver<PutResponse> responseStreamObserver) {
                responseStreamObserver.onNext(response);
                responseStreamObserver.onCompleted();
            }
        };
        serviceRegistry.addService(tableService.bindService());
        StorageServerChannel ssChannel = new StorageServerChannel(
            InProcessChannelBuilder.forName(serverName).directExecutor().build(),
            Optional.empty());
        serverChannelFuture.complete(ssChannel);

        PutRequest request = newRequest();

        PutRequestProcessor<String> processor = PutRequestProcessor.of(
            request,
            resp -> "test",
            scChannel,
            scheduler,
            ClientConstants.DEFAULT_INFINIT_BACKOFF_POLICY);
        assertEquals("test", awaitPut(processor.process()));
        assertEquals(request, receivedRequest.get());
    }

    @Test
    public void testProcessTimesOutOnRepeatedNotFound() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        serviceRegistry.addService(new TableServiceImplBase() {
            @Override
            public void put(PutRequest request, StreamObserver<PutResponse> responseObserver) {
                attempts.incrementAndGet();
                responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
            }
        }.bindService());

        @Cleanup StorageServerChannel channel = new StorageServerChannel(
            InProcessChannelBuilder.forName(serverName).directExecutor().build(), Optional.empty());
        StorageContainerChannel scChannel = mock(StorageContainerChannel.class);
        when(scChannel.getStorageContainerChannelFuture()).thenReturn(FutureUtils.value(channel));
        @Cleanup("shutdownNow") ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        PutRequestProcessor<String> processor = PutRequestProcessor.of(
            newRequest(), resp -> "test", scChannel, executor, ClientConstants.DEFAULT_INFINIT_BACKOFF_POLICY);

        // Release an unbounded wait if the RPC timeout regresses.
        CompletableFuture<String> result = processor.process().completeOnTimeout("guard", 15, TimeUnit.SECONDS);
        AssertionError error = assertThrows(AssertionError.class, () -> awaitPut(result),
            () -> "put kept retrying after " + attempts.get() + " NOT_FOUND responses");
        assertTrue(attempts.get() > 1);
        assertTrue(error.getMessage().contains("put"));
        assertTrue(error.getCause() instanceof TimeoutException);
    }

    private String awaitPut(CompletableFuture<String> result) throws Exception {
        return rpcResult("put", result);
    }

}

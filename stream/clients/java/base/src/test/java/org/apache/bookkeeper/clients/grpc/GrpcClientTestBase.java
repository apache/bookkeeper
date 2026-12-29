/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.bookkeeper.clients.grpc;

import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import io.grpc.util.MutableHandlerRegistry;
import java.lang.reflect.Method;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.clients.config.StorageClientSettings;
import org.apache.bookkeeper.clients.impl.channel.StorageServerChannel;
import org.apache.bookkeeper.clients.impl.internal.StorageServerClientManagerImpl;
import org.apache.bookkeeper.clients.utils.ClientResources;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stream.proto.common.Endpoint;
import org.apache.bookkeeper.stream.proto.storage.GetStorageContainerEndpointRequest;
import org.apache.bookkeeper.stream.proto.storage.GetStorageContainerEndpointResponse;
import org.apache.bookkeeper.stream.proto.storage.OneStorageContainerEndpointRequest;
import org.apache.bookkeeper.stream.proto.storage.OneStorageContainerEndpointResponse;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.apache.bookkeeper.stream.proto.storage.StorageContainerEndpoint;
import org.apache.bookkeeper.stream.proto.storage.StorageContainerServiceGrpc.StorageContainerServiceImplBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;

/**
 * Test Base for Grpc related tests.
 */
public abstract class GrpcClientTestBase {

    private static final int RPC_TIMEOUT_SECONDS = 5;

    protected static final Endpoint ENDPOINT = new Endpoint()
        .setHostname("127.0.0.1")
        .setPort(4181);

    protected String testName;
    protected String serverName;
    protected final MutableHandlerRegistry serviceRegistry = new MutableHandlerRegistry();
    protected Server fakeServer;
    protected OrderedScheduler scheduler;

    protected StorageClientSettings settings;
    protected final ClientResources resources = ClientResources.create();
    protected StorageServerClientManagerImpl serverManager;

    protected static <T> T awaitRpc(String rpc, CompletableFuture<T> future)
            throws InterruptedException, ExecutionException {
        try {
            return future.get(RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError("Timed out after " + RPC_TIMEOUT_SECONDS + " seconds waiting for " + rpc, e);
        }
    }

    // Preserve FutureUtils.result's unwrapped failures, including timeouts reported by the RPC itself.
    protected static <T> T rpcResult(String rpc, CompletableFuture<T> future) throws Exception {
        try {
            return awaitRpc(rpc, future);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception) {
                throw (Exception) e.getCause();
            }
            throw e;
        }
    }

    @BeforeEach
    public void setUp(TestInfo testInfo) throws Exception {
        testName = testInfo.getTestMethod().map(Method::getName).orElse(testInfo.getDisplayName());
        serverName = "fake-server:4181";
        fakeServer = InProcessServerBuilder
            .forName(serverName)
            .fallbackHandlerRegistry(serviceRegistry)
            .directExecutor()
            .build()
            .start();
        scheduler = OrderedScheduler.newSchedulerBuilder()
            .name("scheduler-" + getClass())
            .numThreads(Runtime.getRuntime().availableProcessors())
            .build();
        settings = StorageClientSettings.newBuilder()
            .serviceUri("bk+inprocess://" + serverName)
            .build();
        serverManager = new StorageServerClientManagerImpl(
            settings,
            resources.scheduler(),
            endpoint -> new StorageServerChannel(
                InProcessChannelBuilder.forName(serverName).directExecutor().build(),
                Optional.empty()));
        StorageContainerServiceImplBase scService = new StorageContainerServiceImplBase() {
            @Override
            public void getStorageContainerEndpoint(
                    GetStorageContainerEndpointRequest request,
                    StreamObserver<GetStorageContainerEndpointResponse> responseObserver) {
                GetStorageContainerEndpointResponse resp = new GetStorageContainerEndpointResponse();
                resp.setStatusCode(StatusCode.SUCCESS);
                for (OneStorageContainerEndpointRequest oneReq : request.getRequestsList()) {
                    OneStorageContainerEndpointResponse oneResp = resp.addResponse();
                    StorageContainerEndpoint endpoint = oneResp.setEndpoint();
                    endpoint.setStorageContainerId(oneReq.getStorageContainer());
                    endpoint.setRevision(oneReq.getRevision() + 1);
                    endpoint.setRwEndpoint().copyFrom(ENDPOINT);
                }
                responseObserver.onNext(resp);
                responseObserver.onCompleted();
            }
        };
        serviceRegistry.addService(scService.bindService());

        doSetup();
    }

    protected abstract void doSetup() throws Exception;

    @AfterEach
    public void tearDown() throws Exception {
        doTeardown();
        if (null != serverManager) {
            serverManager.close();
        }
        if (null != fakeServer) {
            fakeServer.shutdown();
        }
        if (null != scheduler) {
            scheduler.shutdown();
        }
    }

    protected abstract void doTeardown() throws Exception;

}

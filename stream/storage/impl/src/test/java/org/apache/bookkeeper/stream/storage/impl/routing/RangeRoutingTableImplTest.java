/*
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
 */

package org.apache.bookkeeper.stream.storage.impl.routing;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.clients.grpc.GrpcClientTestBase;
import org.apache.bookkeeper.clients.impl.internal.ProtocolInternalUtils;
import org.apache.bookkeeper.clients.impl.routing.RangeRouter;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.common.router.BytesHashRouter;
import org.apache.bookkeeper.stream.proto.RangeProperties;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.apache.bookkeeper.stream.proto.storage.GetActiveRangesRequest;
import org.apache.bookkeeper.stream.proto.storage.GetActiveRangesResponse;
import org.apache.bookkeeper.stream.proto.storage.GetStreamRequest;
import org.apache.bookkeeper.stream.proto.storage.GetStreamResponse;
import org.apache.bookkeeper.stream.proto.storage.MetaRangeServiceGrpc.MetaRangeServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.RelatedRanges;
import org.apache.bookkeeper.stream.proto.storage.RelationType;
import org.apache.bookkeeper.stream.proto.storage.RootRangeServiceGrpc.RootRangeServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.apache.bookkeeper.stream.protocol.util.ProtoUtils;
import org.apache.bookkeeper.stream.storage.impl.sc.StorageContainerPlacementPolicyImpl;
import org.junit.jupiter.api.Test;

/**
 * Unit test {@link RangeRoutingTable}.
 */
public class RangeRoutingTableImplTest extends GrpcClientTestBase {

    private static final long RPC_TIMEOUT_SECONDS = 10;
    private final long scId = 1234L;
    private final long streamId = 123456L;
    private GetActiveRangesResponse getActiveRangesResponse;
    private CompletableFuture<GetActiveRangesResponse> responseSupplier;
    private StreamProperties props;
    private List<RangeProperties> rangeProps;
    private RangeRoutingTableImpl routingTable;
    private RangeRouter<byte[]> rangeRouter;

    @Override
    protected void doSetup() throws Exception {
        this.props = new StreamProperties()
            .setStorageContainerId(scId)
            .setStreamId(streamId)
            .setStreamName("metaclient-stream");
        this.props.setStreamConf().copyFrom(new StreamConfiguration());
        this.rangeProps = ProtoUtils.split(
            streamId,
            24,
            23456L,
            StorageContainerPlacementPolicyImpl.of(4)
        );
        final GetActiveRangesResponse getActiveRangesResp = new GetActiveRangesResponse();
        for (RangeProperties range : rangeProps) {
            RelatedRanges rr = getActiveRangesResp.addRange();
            rr.setProps().copyFrom(range);
            rr.setType(RelationType.PARENTS);
        }
        getActiveRangesResp.setCode(StatusCode.SUCCESS);
        this.getActiveRangesResponse = getActiveRangesResp;
        RootRangeServiceImplBase rootRangeService = new RootRangeServiceImplBase() {
            @Override
            public void getStream(GetStreamRequest request,
                                  StreamObserver<GetStreamResponse> responseObserver) {
                GetStreamResponse resp = new GetStreamResponse()
                    .setCode(StatusCode.SUCCESS);
                resp.setStreamProps().copyFrom(props);
                responseObserver.onNext(resp);
                responseObserver.onCompleted();
            }
        };
        serviceRegistry.addService(rootRangeService);

        this.responseSupplier = new CompletableFuture<>();
        // register a good meta range service
        MetaRangeServiceImplBase metaRangeService = new MetaRangeServiceImplBase() {
            @Override
            public void getActiveRanges(GetActiveRangesRequest request,
                                        StreamObserver<GetActiveRangesResponse> responseObserver) {
                try {
                    responseObserver.onNext(responseSupplier.get());
                    responseObserver.onCompleted();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    responseObserver.onError(e);
                } catch (ExecutionException e) {
                    responseObserver.onError(e);
                }
            }
        };
        serviceRegistry.addService(metaRangeService);

        this.routingTable = new RangeRoutingTableImpl(serverManager);
        this.rangeRouter = new RangeRouter<>(BytesHashRouter.of());
        this.rangeRouter.setRanges(ProtocolInternalUtils.createActiveRanges(getActiveRangesResponse));
    }

    @Override
    protected void doTeardown() throws Exception {
    }

    @Test
    public void testGetRange() throws Exception {
        String key = "foo";
        byte[] keyBytes = key.getBytes(UTF_8);
        RangeProperties rangeProps = routingTable.getRange(streamId, keyBytes);
        // the first get will return null since there is nothing in
        assertNull(rangeProps);
        // the fetch request is outstanding
        CompletableFuture<RangeRouter<byte[]>> outstandingFetchFuture =
            routingTable.getOutstandingFetchRequest(streamId);
        assertNotNull(outstandingFetchFuture);
        assertFalse(outstandingFetchFuture.isDone());

        // complete the response supplier, so the fetch request can complete to update the cache
        responseSupplier.complete(getActiveRangesResponse);

        // wait for the outstanding fetch to complete; the cache is populated before this future
        // resolves, so a failed fetch surfaces its actual cause here instead of hanging forever.
        await(outstandingFetchFuture, "getActiveRanges");

        // if the router is created, it should return the cached router
        rangeProps = routingTable.getRange(streamId, keyBytes);
        assertNotNull(rangeProps);
        assertEquals(rangeRouter.getRangeProperties(keyBytes), rangeProps);
    }

    @Test
    public void testGetRangeException() throws Exception {
        String key = "foo";
        byte[] keyBytes = key.getBytes(UTF_8);
        RangeProperties rangeProps = routingTable.getRange(streamId, keyBytes);
        // the first get will return null since there is nothing in
        assertNull(rangeProps);
        // the fetch request is outstanding
        CompletableFuture<RangeRouter<byte[]>> outstandingFetchFuture =
            routingTable.getOutstandingFetchRequest(streamId);
        assertNotNull(outstandingFetchFuture);
        assertFalse(outstandingFetchFuture.isDone());

        // complete the response supplier, so the fetch request can complete to update the cache
        responseSupplier.completeExceptionally(new Exception("fetch failed"));

        // wait until the fetch is done. A TimeoutException from await() means the fetch never
        // completed at all (e.g. a regression broke error propagation) - let it propagate and
        // fail the test loudly rather than mistaking it for the expected completed failure.
        try {
            await(outstandingFetchFuture, "getActiveRanges");
            fail("Fetch request should fail");
        } catch (TimeoutException e) {
            throw e;
        } catch (Exception e) {
            // expected
        }

        // once the fetch is done, nothing should be cached and the outstanding fetch request should be removed
        assertNull(routingTable.getRangeRouter(streamId));
        assertNull(routingTable.getOutstandingFetchRequest(streamId));
    }

    private static <T> T await(CompletableFuture<T> future, String rpcName) throws Exception {
        try {
            return FutureUtils.result(future, RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new TimeoutException("Timed out waiting for " + rpcName + " to complete");
        }
    }

}

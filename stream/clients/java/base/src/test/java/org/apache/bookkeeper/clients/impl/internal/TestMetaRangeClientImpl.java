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

package org.apache.bookkeeper.clients.impl.internal;

import static org.apache.bookkeeper.clients.impl.internal.ProtocolInternalUtils.createActiveRanges;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;

import com.google.common.collect.Lists;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import lombok.Cleanup;
import org.apache.bookkeeper.clients.grpc.GrpcClientTestBase;
import org.apache.bookkeeper.clients.impl.channel.StorageServerChannel;
import org.apache.bookkeeper.clients.impl.channel.StorageServerChannelManager;
import org.apache.bookkeeper.clients.impl.container.StorageContainerChannelManager;
import org.apache.bookkeeper.clients.impl.internal.api.HashStreamRanges;
import org.apache.bookkeeper.clients.impl.internal.api.LocationClient;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.stream.proto.RangeProperties;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.apache.bookkeeper.stream.proto.storage.GetActiveRangesRequest;
import org.apache.bookkeeper.stream.proto.storage.GetActiveRangesResponse;
import org.apache.bookkeeper.stream.proto.storage.MetaRangeServiceGrpc.MetaRangeServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.RelatedRanges;
import org.apache.bookkeeper.stream.proto.storage.RelationType;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.junit.jupiter.api.Test;

/**
 * Test Case for {@link MetaRangeClientImpl}.
 */
public class TestMetaRangeClientImpl extends GrpcClientTestBase {

    private static final long streamId = 1234L;
    private static final long groupId = 456L;
    private static final StreamProperties streamProps = newStreamProperties();

    private static StreamProperties newStreamProperties() {
        StreamProperties props = new StreamProperties();
        props.setStreamId(streamId);
        props.setStorageContainerId(groupId);
        props.setStreamName("test-meta-range-client");
        props.setStreamConf().copyFrom(new StreamConfiguration());
        return props;
    }
    private final LocationClient locationClient = mock(LocationClient.class);
    private MetaRangeClientImpl metaRangeClient;
    private final StorageServerChannel rsChannel = mock(StorageServerChannel.class);
    private final StorageServerChannelManager channelManager = new StorageServerChannelManager(
        ep -> rsChannel);

    @Override
    protected void doSetup() throws Exception {
        scheduler = OrderedScheduler.newSchedulerBuilder()
            .numThreads(1)
            .name("test-meta-range-client")
            .build();
        metaRangeClient = new MetaRangeClientImpl(
            streamProps,
            scheduler,
            new StorageContainerChannelManager(
                channelManager,
                locationClient,
                scheduler));
    }

    @Override
    protected void doTeardown() throws Exception {
        if (null != scheduler) {
            scheduler.shutdown();
        }
    }


    private void addRelatedRange(GetActiveRangesResponse response,
                                 long startKey,
                                 long endKey,
                                 long rangeId,
                                 long groupId,
                                 List<Long> parentRanges) {
        RelatedRanges related = response.addRange();
        RangeProperties props = related.setProps();
        props.setStartHashKey(startKey);
        props.setEndHashKey(endKey);
        props.setRangeId(rangeId);
        props.setStorageContainerId(groupId);
        related.setType(RelationType.PARENTS);
        for (Long parent : parentRanges) {
            related.addRelatedRange(parent);
        }
    }

    @Test
    public void testGetActiveStreamRanges() throws Exception {
        CompletableFuture<StorageServerChannel> serviceFuture = FutureUtils.createFuture();
        metaRangeClient.getStorageContainerClient().setStorageServerChannelFuture(serviceFuture);

        // create response
        GetActiveRangesResponse getActiveRangesResponse = new GetActiveRangesResponse();
        getActiveRangesResponse.setCode(StatusCode.SUCCESS);
        addRelatedRange(getActiveRangesResponse, Long.MIN_VALUE, 0L, 123L, 1L, Lists.newArrayList(113L));
        addRelatedRange(getActiveRangesResponse, 0L, Long.MAX_VALUE, 124L, 2L, Lists.newArrayList(114L));

        MetaRangeServiceImplBase metaRangeService = new MetaRangeServiceImplBase() {
            @Override
            public void getActiveRanges(GetActiveRangesRequest request,
                                        StreamObserver<GetActiveRangesResponse> responseObserver) {
                responseObserver.onNext(getActiveRangesResponse);
                responseObserver.onCompleted();
            }
        };
        serviceRegistry.addService(metaRangeService.bindService());

        @Cleanup StorageServerChannel rsChannel = new StorageServerChannel(
            InProcessChannelBuilder.forName(serverName).directExecutor().build(),
            Optional.empty());
        serviceFuture.complete(rsChannel);

        HashStreamRanges expectedStream = createActiveRanges(getActiveRangesResponse);
        CompletableFuture<HashStreamRanges> getFuture = metaRangeClient.getActiveDataRanges();
        assertEquals(expectedStream, awaitRpc("getActiveRanges", getFuture));
    }

    @Test
    public void testGetActiveStreamRangesFailure() throws Exception {
        CompletableFuture<StorageServerChannel> serviceFuture = FutureUtils.createFuture();
        metaRangeClient.getStorageContainerClient().setStorageServerChannelFuture(serviceFuture);

        MetaRangeServiceImplBase metaRangeService = new MetaRangeServiceImplBase() {
            @Override
            public void getActiveRanges(GetActiveRangesRequest request,
                                        StreamObserver<GetActiveRangesResponse> responseObserver) {
                responseObserver.onError(new StatusRuntimeException(Status.INTERNAL));
            }
        };
        serviceRegistry.addService(metaRangeService.bindService());

        @Cleanup StorageServerChannel rsChannel = new StorageServerChannel(
            InProcessChannelBuilder.forName(serverName).directExecutor().build(),
            Optional.empty());
        serviceFuture.complete(rsChannel);

        CompletableFuture<HashStreamRanges> getFuture = metaRangeClient.getActiveDataRanges();
        try {
            awaitRpc("getActiveRanges", getFuture);
            fail("should fail on rpc failure");
        } catch (ExecutionException ee) {
            assertNotNull(ee.getCause());
            assertTrue(ee.getCause() instanceof StatusRuntimeException);
            StatusRuntimeException se = (StatusRuntimeException) ee.getCause();
            assertEquals(Status.INTERNAL, se.getStatus());
        }
    }

}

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.Lists;
import io.grpc.stub.StreamObserver;
import java.util.List;
import org.apache.bookkeeper.clients.grpc.GrpcClientTestBase;
import org.apache.bookkeeper.clients.impl.internal.api.LocationClient;
import org.apache.bookkeeper.clients.impl.internal.api.MetaRangeClient;
import org.apache.bookkeeper.common.util.Revisioned;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.apache.bookkeeper.stream.proto.storage.GetStreamRequest;
import org.apache.bookkeeper.stream.proto.storage.GetStreamResponse;
import org.apache.bookkeeper.stream.proto.storage.OneStorageContainerEndpointResponse;
import org.apache.bookkeeper.stream.proto.storage.RootRangeServiceGrpc.RootRangeServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.junit.jupiter.api.Test;

/**
 * Test Case for {@link StorageServerClientManagerImpl}.
 */
public class TestStorageServerClientManagerImpl extends GrpcClientTestBase {

    @Override
    protected void doSetup() throws Exception {
    }

    @Override
    protected void doTeardown() throws Exception {
    }

    private static StreamProperties newStreamProperties(long streamId) {
        StreamProperties props = new StreamProperties();
        props.setStorageContainerId(1234L);
        props.setStreamId(streamId);
        props.setStreamName("metaclient-stream");
        props.setStreamConf().copyFrom(new StreamConfiguration());
        return props;
    }

    @Test
    public void testGetMetaRangeClient() throws Exception {
        long streamId = 3456L;
        StreamProperties props = newStreamProperties(streamId);

        MetaRangeClientImpl metaRangeClient = serverManager.openMetaRangeClient(props);
        assertEquals(1234L, metaRangeClient.getStorageContainerClient().getStorageContainerId());
        assertTrue(props == metaRangeClient.getStreamProps());

        // the stream properties will be cached here
        assertEquals(props, rpcResult("getStreamProperties", serverManager.getStreamProperties(streamId)));

        // the metadata range client is cached as well
        assertEquals(metaRangeClient, rpcResult("openMetaRangeClient", serverManager.openMetaRangeClient(streamId)));
    }

    @Test
    public void testGetMetaRangeClientByStreamId() throws Exception {
        long streamId = 3456L;
        StreamProperties props = newStreamProperties(streamId);

        RootRangeServiceImplBase rootRangeService = new RootRangeServiceImplBase() {
            @Override
            public void getStream(GetStreamRequest request,
                                  StreamObserver<GetStreamResponse> responseObserver) {
                GetStreamResponse resp = new GetStreamResponse();
                resp.setCode(StatusCode.SUCCESS);
                resp.setStreamProps().copyFrom(props);
                responseObserver.onNext(resp);
                responseObserver.onCompleted();
            }
        };
        serviceRegistry.addService(rootRangeService.bindService());

        // the stream properties will be cached here
        assertEquals(props, rpcResult("getStreamProperties", serverManager.getStreamProperties(streamId)));

        // the metadata range client is cached as well
        MetaRangeClient client = rpcResult("openMetaRangeClient", serverManager.openMetaRangeClient(streamId));
        assertEquals(props, client.getStreamProps());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testGetLocationClient() throws Exception {
        LocationClient lc = serverManager.getLocationClient();
        assertNotNull(lc);
        assertEquals(lc, serverManager.getLocationClient());
        List<OneStorageContainerEndpointResponse> responses =
            rpcResult("getStorageContainerEndpoint",
                lc.locateStorageContainers(Lists.newArrayList(Revisioned.of(123L, 456L))));
        assertEquals(1, responses.size());
        assertEquals(StatusCode.SUCCESS, responses.get(0).getStatusCode());
        assertEquals(ENDPOINT, responses.get(0).getEndpoint().getRwEndpoint());
        assertEquals(0, responses.get(0).getEndpoint().getRoEndpointsCount());
    }


}

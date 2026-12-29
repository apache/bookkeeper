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

import static org.apache.bookkeeper.stream.protocol.ProtocolConstants.DEFAULT_STREAM_CONF;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.bookkeeper.clients.exceptions.ClientException;
import org.apache.bookkeeper.clients.exceptions.StreamNotFoundException;
import org.apache.bookkeeper.clients.impl.internal.api.RootRangeClient;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.apache.bookkeeper.stream.proto.storage.CreateStreamRequest;
import org.apache.bookkeeper.stream.proto.storage.CreateStreamResponse;
import org.apache.bookkeeper.stream.proto.storage.RootRangeServiceGrpc.RootRangeServiceImplBase;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;

/**
 * Test Case for {@link RootRangeClientImpl}: CreateStream.
 */
public class TestRootRangeClientCreateStreamRpc extends RootRangeClientImplTestBase {

    private long streamId;
    private String colName;
    private String streamName;
    private StreamProperties streamProps;
    private static final StreamConfiguration streamConf = DEFAULT_STREAM_CONF;

    @Override
    protected void doSetup() throws Exception {
        super.doSetup();

        this.streamId = System.currentTimeMillis();
        this.colName = testName + "_col";
        this.streamName = testName + "_stream";
        this.streamProps = new StreamProperties();
        this.streamProps.setStorageContainerId(System.currentTimeMillis());
        this.streamProps.setStreamId(streamId);
        this.streamProps.setStreamName(streamName);
        this.streamProps.setStreamConf().copyFrom(DEFAULT_STREAM_CONF);
    }

    @Override
    protected RootRangeServiceImplBase createRootRangeServiceForSuccess() {
        return new RootRangeServiceImplBase() {
            @Override
            public void createStream(CreateStreamRequest request,
                                     StreamObserver<CreateStreamResponse> responseObserver) {
                CreateStreamResponse resp = new CreateStreamResponse();
                resp.setCode(StatusCode.SUCCESS);
                resp.setStreamProps().copyFrom(streamProps);
                responseObserver.onNext(resp);
                responseObserver.onCompleted();
            }
        };
    }

    @Override
    protected void verifySuccess(RootRangeClient rootRangeClient) throws Exception {
        CompletableFuture<StreamProperties> createFuture =
            rootRangeClient.createStream(colName, streamName, streamConf);
        assertEquals(streamProps, awaitRpc("createStream", createFuture));
    }

    @Override
    protected RootRangeServiceImplBase createRootRangeServiceForRequestFailure() {
        return new RootRangeServiceImplBase() {
            @Override
            public void createStream(CreateStreamRequest request,
                                     StreamObserver<CreateStreamResponse> responseObserver) {
                CreateStreamResponse resp = new CreateStreamResponse();
                resp.setCode(StatusCode.STREAM_NOT_FOUND);
                responseObserver.onNext(resp);
                responseObserver.onCompleted();
            }
        };
    }

    @Override
    protected void verifyRequestFailure(RootRangeClient rootRangeClient) throws Exception {
        CompletableFuture<StreamProperties> createFuture =
            rootRangeClient.createStream(colName, streamName, streamConf);
        try {
            awaitRpc("createStream", createFuture);
            fail("Should fail on rpc failure");
        } catch (ExecutionException ee) {
            assertNotNull(ee.getCause());
            assertTrue(ee.getCause() instanceof StreamNotFoundException);
        }
    }

    @Override
    protected RootRangeServiceImplBase createRootRangeServiceForRpcFailure() {
        return new RootRangeServiceImplBase() {
            @Override
            public void createStream(CreateStreamRequest request,
                                     StreamObserver<CreateStreamResponse> responseObserver) {
                responseObserver.onError(new StatusRuntimeException(Status.INTERNAL));
            }
        };
    }

    @Override
    protected void verifyRpcFailure(RootRangeClient rootRangeClient) throws Exception {
        CompletableFuture<StreamProperties> createFuture =
            rootRangeClient.createStream(colName, streamName, streamConf);
        try {
            awaitRpc("createStream", createFuture);
            fail("Should fail on rpc failure");
        } catch (ExecutionException ee) {
            assertNotNull(ee.getCause());
            assertTrue(ee.getCause() instanceof StatusRuntimeException);
            StatusRuntimeException se = (StatusRuntimeException) ee.getCause();
            assertEquals(Status.INTERNAL, se.getStatus());
        }
    }

    @Override
    protected void verifyChannelFailure(IOException expectedException,
                                        RootRangeClient rootRangeClient) throws Exception {

        CompletableFuture<StreamProperties> createFuture =
            rootRangeClient.createStream(colName, streamName, streamConf);
        try {
            awaitRpc("createStream", createFuture);
            fail("Should fail on creating stream");
        } catch (ExecutionException ee) {
            assertNotNull(ee.getCause());
            assertTrue(ee.getCause() instanceof ClientException);
            ClientException zse = (ClientException) ee.getCause();
            assertNotNull(zse.getCause());
            assertTrue(expectedException == zse.getCause());
        }
    }
}

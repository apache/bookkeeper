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

package org.apache.bookkeeper.common.grpc;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.common.concurrent.FutureUtils;

/**
 * Shared response waits for the ping-pong service tests.
 */
public final class PingPongTestUtils {
    private static final int RESPONSE_TIMEOUT_SECONDS = 5;

    private PingPongTestUtils() {
    }

    public static void awaitResponseCompletion(String rpc, CompletableFuture<Void> response) throws Exception {
        try {
            FutureUtils.result(response, RESPONSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            TimeoutException timeout = new TimeoutException("Timed out after " + RESPONSE_TIMEOUT_SECONDS
                + " seconds waiting for " + rpc + " response stream to complete");
            timeout.initCause(e);
            throw timeout;
        }
    }
}

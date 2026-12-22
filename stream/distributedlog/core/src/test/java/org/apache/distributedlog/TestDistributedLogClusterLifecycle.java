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
package org.apache.distributedlog;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import org.apache.bookkeeper.shims.zk.ZooKeeperServerShim;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedStatic;

/**
 * Tests the cluster hooks in {@link TestDistributedLogBase} without starting embedded services.
 */
public class TestDistributedLogClusterLifecycle {

    @Test
    @Timeout(60)
    public void testRejectsDuplicateClusterHooks() throws Exception {
        ZooKeeperServerShim zk = mock(ZooKeeperServerShim.class);
        LocalDLMEmulator emulator = mock(LocalDLMEmulator.class);
        LocalDLMEmulator.Builder builder = mock(LocalDLMEmulator.Builder.class, RETURNS_SELF);
        when(builder.build()).thenReturn(emulator);
        Thread.UncaughtExceptionHandler previous = Thread.getDefaultUncaughtExceptionHandler();
        try (MockedStatic<LocalDLMEmulator> dl = mockStatic(LocalDLMEmulator.class)) {
            dl.when(() -> LocalDLMEmulator.runZookeeperOnAnyPort(any(File.class))).thenReturn(Pair.of(zk, 12345));
            dl.when(LocalDLMEmulator::newBuilder).thenReturn(builder);

            TestDistributedLogBase.setupCluster();
            try {
                assertThrows(AssertionError.class, TestDistributedLogBase::setupCluster);
            } finally {
                TestDistributedLogBase.teardownCluster();
            }
            assertThrows(AssertionError.class, TestDistributedLogBase::teardownCluster);

            dl.verify(() -> LocalDLMEmulator.runZookeeperOnAnyPort(any(File.class)));
            verify(emulator).start();
            verify(emulator).teardown();
            verify(zk).stop();
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(previous);
        }
    }
}

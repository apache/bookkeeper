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

package org.apache.bookkeeper.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.bookkeeper.stats.ThreadRegistry;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Tests that BookKeeperClusterTestCase clears the static ThreadRegistry between tests when the
 * subclass runs on the JUnit 5 (Jupiter) engine.
 *
 * The cleanup method clearMetricsThreadRegistry() is only annotated with JUnit 4's @After, so
 * Jupiter subclasses never get the cleanup and stale thread registrations from previous tests
 * leak into later tests. See apache/bookkeeper#4974.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class ThreadRegistryCleanupTest extends BookKeeperClusterTestCase {

    private static final AtomicLong WORKER_THREAD_ID = new AtomicLong();

    public ThreadRegistryCleanupTest() {
        super(0);
    }

    @Test
    @Order(1)
    public void testRegisterWorkerThread() throws Exception {
        CountDownLatch registered = new CountDownLatch(1);
        Thread worker = new Thread(() -> {
            WORKER_THREAD_ID.set(Thread.currentThread().getId());
            ThreadRegistry.register("thread-registry-cleanup-worker-pool");
            registered.countDown();
        }, "thread-registry-cleanup-worker");
        worker.setDaemon(true);
        worker.start();
        assertTrue(registered.await(30, TimeUnit.SECONDS),
                "Worker thread did not register itself in ThreadRegistry");
    }

    @Test
    @Order(2)
    public void testRegistryClearedBetweenTests() {
        long workerThreadId = WORKER_THREAD_ID.get();
        assertTrue(workerThreadId > 0, "First test did not register the worker thread");
        // clearMetricsThreadRegistry() must run between the two tests, like it does for JUnit 4
        // subclasses, so the registration of the worker thread of the previous test must be gone:
        // registering that thread id again must not fail with "already registered".
        assertDoesNotThrow(() -> ThreadRegistry.register("thread-registry-cleanup-check-pool", 0, workerThreadId),
                "ThreadRegistry was not cleared between JUnit 5 tests");
    }
}

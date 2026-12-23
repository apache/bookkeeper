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
package org.apache.bookkeeper.stream.storage.impl.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.stream.storage.api.cluster.ClusterControllerLeader;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.distributedlog.ZooKeeperClusterTestCase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Unit test of {@link ZkClusterControllerLeaderSelector}.
 */
@CustomLog
public class ZkClusterControllerLeaderSelectorTest extends ZooKeeperClusterTestCase {

    private static final int CALLBACK_TIMEOUT_SECONDS = 10;

    private CuratorFramework curatorClient;
    private String zkRootPath;
    private ZkClusterControllerLeaderSelector selector;

    @BeforeEach
    public void setup(TestInfo testInfo) throws Exception {
        curatorClient = CuratorFrameworkFactory.newClient(
            zkServers,
            new ExponentialBackoffRetry(200, 10, 5000));
        curatorClient.start();

        zkRootPath = "/" + testInfo.getTestMethod().get().getName();
        curatorClient.create().forPath(zkRootPath);

        selector = new ZkClusterControllerLeaderSelector(curatorClient, zkRootPath);
    }

    @AfterEach
    public void teardown() {
        if (null != selector) {
            selector.close();
        }
        curatorClient.close();
    }

    @Test
    public void testStartBeforeInitialize() {
        assertThrows(NullPointerException.class, () -> selector.start());
    }

    @Test
    public void testLeaderElection() throws InterruptedException {
        CountDownLatch leaderLatch = new CountDownLatch(1);
        selector.initialize(new ClusterControllerLeader() {
            @Override
            public void processAsLeader() throws Exception {
                log.info("Become leader");
                leaderLatch.countDown();
                try {
                    TimeUnit.SECONDS.sleep(Long.MAX_VALUE);
                } catch (InterruptedException ie) {
                    log.info("Leadership is interrupted");
                    Thread.currentThread().interrupt();
                }
                log.info("Ended leadership");
            }

            @Override
            public void suspend() {

            }

            @Override
            public void resume() {

            }
        });

        selector.start();
        assertTrue(leaderLatch.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "Timed out waiting for leader election");

        log.info("Ended test");
    }

    @Test
    public void testStateChangedToLost() throws InterruptedException {
        CountDownLatch leaderLatch = new CountDownLatch(1);
        CountDownLatch interruptedLatch = new CountDownLatch(1);
        selector.initialize(new ClusterControllerLeader() {
            @Override
            public void processAsLeader() throws Exception {
                log.info("Become leader");
                leaderLatch.countDown();
                try {
                    TimeUnit.SECONDS.sleep(Long.MAX_VALUE);
                } catch (InterruptedException ie) {
                    log.info().exception(ie).log("Leader is interrupted");
                    Thread.currentThread().interrupt();
                    interruptedLatch.countDown();
                }
            }

            @Override
            public void suspend() {
            }

            @Override
            public void resume() {
            }
        });

        selector.start();
        assertTrue(leaderLatch.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "Timed out waiting for leader election");

        selector.stateChanged(curatorClient, ConnectionState.LOST);
        assertTrue(interruptedLatch.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "Timed out waiting for leader interruption after LOST");
    }

    @Test
    public void testStateChangedToSuspendedResumed() throws InterruptedException {
        CountDownLatch leaderLatch = new CountDownLatch(1);
        CountDownLatch suspendedLatch = new CountDownLatch(1);
        CountDownLatch resumeLatch = new CountDownLatch(1);
        selector.initialize(new ClusterControllerLeader() {
            @Override
            public void processAsLeader() throws Exception {
                log.info("Become leader");
                leaderLatch.countDown();
                try {
                    TimeUnit.SECONDS.sleep(Long.MAX_VALUE);
                } catch (InterruptedException ie) {
                    log.info().exception(ie).log("Leader is interrupted");
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void suspend() {
                suspendedLatch.countDown();
            }

            @Override
            public void resume() {
                resumeLatch.countDown();
            }
        });

        selector.start();
        assertTrue(leaderLatch.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS),
            "Timed out waiting for leader election");

        selector.stateChanged(curatorClient, ConnectionState.SUSPENDED);
        assertEquals(0, suspendedLatch.getCount(), "Expected suspend() on SUSPENDED");

        selector.stateChanged(curatorClient, ConnectionState.RECONNECTED);
        assertEquals(0, resumeLatch.getCount(), "Expected resume() on RECONNECTED");
    }

}

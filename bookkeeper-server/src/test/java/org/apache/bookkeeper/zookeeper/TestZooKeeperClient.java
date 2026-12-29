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
package org.apache.bookkeeper.zookeeper;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.ZooKeeperCluster;
import org.apache.bookkeeper.test.ZooKeeperClusterUtil;
import org.apache.bookkeeper.test.ZooKeeperUtil;
import org.apache.zookeeper.AsyncCallback;
import org.apache.zookeeper.AsyncCallback.ACLCallback;
import org.apache.zookeeper.AsyncCallback.Children2Callback;
import org.apache.zookeeper.AsyncCallback.DataCallback;
import org.apache.zookeeper.AsyncCallback.StatCallback;
import org.apache.zookeeper.AsyncCallback.StringCallback;
import org.apache.zookeeper.AsyncCallback.VoidCallback;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test the wrapper of {@link org.apache.zookeeper.ZooKeeper} client.
 */
public abstract class TestZooKeeperClient {

    static {
        ZooKeeperClusterUtil.enableZookeeperTestEnvVariables();
    }

    private static final Logger logger = LoggerFactory.getLogger(TestZooKeeperClient.class);

    // ZooKeeper related variables
    protected ZooKeeperCluster zkUtil;
    private RetryPolicy retryPolicy;
    private String testName;

    public static Stream<Class<? extends ZooKeeperCluster>> zooKeeperUtilClasses() {
        return Stream.of(ZooKeeperUtil.class, ZooKeeperClusterUtil.class);
    }

    protected abstract Class<? extends RetryPolicy> getRetryPolicyClass();

    @BeforeEach
    public void captureTestInfo(TestInfo testInfo) {
        this.testName = testInfo.getDisplayName();
    }

    protected void startCluster(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        if (zooKeeperUtilClass.equals(ZooKeeperUtil.class)) {
            zkUtil = new ZooKeeperUtil();
        } else {
            zkUtil = new ZooKeeperClusterUtil(3);
        }
        if (getRetryPolicyClass().equals(BoundExponentialBackoffRetryPolicy.class)) {
            retryPolicy = new BoundExponentialBackoffRetryPolicy(2000,
                    2000, Integer.MAX_VALUE);
        } else {
            retryPolicy = new ExponentialBackOffWithDeadlinePolicy(100,
                    20 * 1000, Integer.MAX_VALUE);
        }
        logger.info("Setting up test {}.", testName);
        zkUtil.startCluster();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (zkUtil != null) {
            zkUtil.killCluster();
        }
        logger.info("Teared down test {}.", testName);
    }

    private void expireZooKeeperSession(ZooKeeper zk, int timeout)
            throws IOException, InterruptedException, KeeperException {
        final CountDownLatch latch = new CountDownLatch(1);
        ZooKeeper newZk = new ZooKeeper(zkUtil.getZooKeeperConnectString(), timeout,
                new Watcher() {

            @Override
            public void process(WatchedEvent event) {
                if (event.getType() == EventType.None && event.getState() == KeeperState.SyncConnected) {
                    latch.countDown();
                }
            }

        }, zk.getSessionId(), zk.getSessionPasswd());
        if (!latch.await(timeout, TimeUnit.MILLISECONDS)) {
            throw KeeperException.create(KeeperException.Code.CONNECTIONLOSS);
        }
        newZk.close();
    }

    /**
     * Shutdown Zk Server when client received an expire event.
     * So the client issue recreation client task but it would not succeed
     * until we start the zookeeper server again.
     */
    class ShutdownZkServerClient extends ZooKeeperClient {

        ShutdownZkServerClient(String connectString, int sessionTimeoutMs,
                ZooKeeperWatcherBase watcher, RetryPolicy operationRetryPolicy)
                throws IOException {
            super(connectString, sessionTimeoutMs, watcher,
                    new BoundExponentialBackoffRetryPolicy(sessionTimeoutMs, sessionTimeoutMs, Integer.MAX_VALUE),
                    operationRetryPolicy,
                    NullStatsLogger.INSTANCE, 1, 0, false);
        }

        @Override
        public void process(WatchedEvent event) {
            if (event.getType() == EventType.None && event.getState() == KeeperState.Expired) {
                try {
                    zkUtil.stopCluster();
                } catch (Exception e) {
                    logger.error("Failed to stop zookeeper server : ", e);
                }
            }
            super.process(event);
        }

    }

    @Test
    public void testCloseTimedOutReconnectHandle() throws Exception {
        startCluster(ZooKeeperUtil.class);
        int timeout = 2000;
        ZooKeeper timedOut = mock(ZooKeeper.class);
        try (ZooKeeperClient client = new ZooKeeperClient(zkUtil.getZooKeeperConnectString(), timeout,
                new ZooKeeperWatcherBase(timeout, false),
                new BoundExponentialBackoffRetryPolicy(0, 0, Integer.MAX_VALUE), retryPolicy,
                NullStatsLogger.INSTANCE, 1, 0, false) {
            private boolean firstAttempt = true;

            @Override
            protected ZooKeeper createZooKeeper() throws IOException {
                if (firstAttempt) {
                    firstAttempt = false;
                    // No SyncConnected event, so the first reconnect attempt times out.
                    return timedOut;
                }
                return super.createZooKeeper();
            }
        }) {
            client.waitForConnection();
            long sessionId = client.getSessionId();
            client.getTestable().injectSessionExpiration();

            await().atMost(10, TimeUnit.SECONDS).until(
                    () -> client.getSessionId() != sessionId && client.getState().isConnected());
            verify(timedOut).close();
        }
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testReconnectAfterExpired(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final CountDownLatch expireLatch = new CountDownLatch(1);
        Watcher testWatcher = new Watcher() {

            @Override
            public void process(WatchedEvent event) {
                if (event.getType() == EventType.None && event.getState() == KeeperState.Expired) {
                    expireLatch.countDown();
                }
            }

        };
        final int timeout = 2000;
        ZooKeeperWatcherBase watcherManager =
                new ZooKeeperWatcherBase(timeout, false).addChildWatcher(testWatcher);
        List<Watcher> watchers = new ArrayList<Watcher>(1);
        watchers.add(testWatcher);
        ZooKeeperClient client = new ShutdownZkServerClient(
                zkUtil.getZooKeeperConnectString(), timeout, watcherManager,
                ((retryPolicy instanceof BoundExponentialBackoffRetryPolicy)
                        ? new BoundExponentialBackoffRetryPolicy(timeout, timeout, 0) :
                        new ExponentialBackOffWithDeadlinePolicy(100, 20 * 1000, 0)));
        client.waitForConnection();
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");
        logger.info("Expire zookeeper client");
        expireZooKeeperSession(client, timeout);

        // wait until session expire
        Assertions.assertTrue(expireLatch.await(2 * timeout, TimeUnit.MILLISECONDS),
                "Client registered watcher should receive expire event.");

        Assertions.assertFalse(client.getState().isConnected(), "Client doesn't receive expire event from ZooKeeper.");

        try {
            client.exists("/tmp", false);
            Assertions.fail("Should fail due to connection loss.");
        } catch (KeeperException.ConnectionLossException cle) {
            // expected
        } catch (KeeperException.SessionExpiredException cle) {
            // expected
        }

        zkUtil.restartCluster();

        // wait for a reconnect cycle
        Thread.sleep(2 * timeout);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect zookeeper even it was back.");
        try {
            client.exists("/tmp", false);
        } catch (KeeperException.ConnectionLossException cle) {
            Assertions.fail("Should not throw ConnectionLossException");
        } catch (KeeperException.SessionExpiredException cle) {
            Assertions.fail("Should not throw SessionExpiredException");
        }
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testRetrySyncOperations(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(
                zkUtil.getZooKeeperConnectString(), timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/a";
        byte[] data = "test".getBytes();

        expireZooKeeperSession(client, timeout);
        logger.info("Create znode " + path);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        logger.info("Created znode " + path);

        expireZooKeeperSession(client, timeout);
        logger.info("Exists znode " + path);
        Stat stat = client.exists(path, false);
        Assertions.assertNotNull(stat, "znode doesn't existed");

        expireZooKeeperSession(client, timeout);
        logger.info("Get data from znode " + path);
        Stat newStat = new Stat();
        client.getData(path, false, newStat);
        Assertions.assertEquals(stat, newStat);

        expireZooKeeperSession(client, timeout);
        logger.info("Create children under znode " + path);
        client.create(path + "/children", data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        expireZooKeeperSession(client, timeout);
        logger.info("Create children under znode " + path);
        client.create(path + "/children2", data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        expireZooKeeperSession(client, timeout);
        List<String> children = client.getChildren(path, false, newStat);
        Assertions.assertEquals(2, children.size());
        Assertions.assertTrue(children.contains("children"));
        Assertions.assertTrue(children.contains("children2"));
        logger.info("Get children under znode " + path);

        expireZooKeeperSession(client, timeout);
        client.delete(path + "/children", -1);
        logger.info("Delete children from znode " + path);
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testSyncAfterSessionExpiry(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/testSyncAfterSessionExpiry";
        byte[] data = "test".getBytes();

        // create a node
        logger.info("Create znode " + path);
        List<ACL> setACLList = new ArrayList<ACL>();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        client.create(path, data, setACLList, CreateMode.PERSISTENT);

        // expire the ZKClient session
        expireZooKeeperSession(client, timeout);

        // the current Client connection should be in connected state even after the session expiry
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        // even after the previous session expiry client should be able to sync
        CountDownLatch latch = new CountDownLatch(1);
        final int[] rcArray = { -1 };
        client.sync(path, new VoidCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                cdLatch.countDown();
            }
        }, latch);
        Assertions.assertTrue(latch.await(6000, TimeUnit.MILLISECONDS),
                "client.sync operation should have completed successfully");
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Sync failed because of exception - " + KeeperException.Code.get(rcArray[0]));
        }

        // delete the node
        client.delete(path, -1);
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testACLSetAndGet(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/testACLSetAndGet";
        byte[] data = "test".getBytes();

        // create a node and call getACL to verify the received ACL
        logger.info("Create znode " + path);
        List<ACL> setACLList = new ArrayList<ACL>();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        client.create(path, data, setACLList, CreateMode.PERSISTENT);
        Stat status = new Stat();
        List<ACL> receivedACLList = client.getACL(path, status);
        Assertions.assertEquals(setACLList, receivedACLList, "Test1 - ACLs are expected to match");

        // update node's ACL and call getACL to verify the received ACL
        setACLList.clear();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        setACLList.addAll(Ids.READ_ACL_UNSAFE);
        status = client.setACL(path, setACLList, status.getAversion());
        receivedACLList = client.getACL(path, status);
        Assertions.assertEquals(setACLList, receivedACLList, "Test2 - ACLs are expected to match");

        // update node's ACL by calling async setACL and call async getACL to verify the received ACL
        setACLList.clear();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        CountDownLatch latch = new CountDownLatch(1);
        final Stat[] statArray = { null };
        final int[] rcArray = { -1 };
        client.setACL(path, setACLList, status.getAversion(), new StatCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                cdLatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test3 - SetACL call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        status = statArray[0];
        latch = new CountDownLatch(1);
        rcArray[0] = 0;
        statArray[0] = null;
        final List<List<ACL>> aclListArray = new ArrayList<List<ACL>>(1);
        client.getACL(path, status, new ACLCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, List<ACL> acl, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                aclListArray.add(acl);
                cdLatch.countDown();
            }

        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test4 - GetACL call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        status = statArray[0];
        receivedACLList = aclListArray.get(0);
        Assertions.assertEquals(setACLList, receivedACLList, "Test5 - ACLs are expected to match");

        // delete the node
        client.delete(path, status.getVersion());
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testACLSetAndGetAfterSessionExpiry(Class<? extends ZooKeeperCluster> zooKeeperUtilClass)
            throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/testACLSetAndGetAfterSessionExpiry";
        byte[] data = "test".getBytes();

        // create a node
        logger.info("Create znode " + path);
        List<ACL> setACLList = new ArrayList<ACL>();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        client.create(path, data, setACLList, CreateMode.PERSISTENT);

        // expire the ZKClient session
        expireZooKeeperSession(client, timeout);

        // call getACL and verify if it returns the previously set ACL
        Stat status = new Stat();
        List<ACL> receivedACLList = client.getACL(path, status);
        Assertions.assertEquals(setACLList, receivedACLList, "Test1 - ACLs are expected to match");

        // update ACL of that node
        setACLList.clear();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        setACLList.addAll(Ids.READ_ACL_UNSAFE);
        status = client.setACL(path, setACLList, status.getAversion());

        // expire the ZKClient session
        expireZooKeeperSession(client, timeout);

        // call getACL and verify if it returns the previously set ACL
        receivedACLList = client.getACL(path, status);
        Assertions.assertEquals(setACLList, receivedACLList, "Test2 - ACLs are expected to match");

        // update the ACL of node by calling async setACL
        setACLList.clear();
        setACLList.addAll(Ids.OPEN_ACL_UNSAFE);
        CountDownLatch latch = new CountDownLatch(1);
        final Stat[] statArray = { null };
        final int[] rcArray = { -1 };
        client.setACL(path, setACLList, status.getAversion(), new StatCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                cdLatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test3 - SetACL call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        status = statArray[0];

        // expire the ZKClient session
        expireZooKeeperSession(client, timeout);

        // call async getACL and verify if it returns the previously set ACL
        latch = new CountDownLatch(1);
        rcArray[0] = 0;
        statArray[0] = null;
        final List<List<ACL>> aclListArray = new ArrayList<List<ACL>>(1);
        client.getACL(path, status, new ACLCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, List<ACL> acl, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                aclListArray.add(acl);
                cdLatch.countDown();
            }

        }, latch);
        Assertions.assertTrue(latch.await(6000, TimeUnit.MILLISECONDS),
                "getACL operation should have completed successfully");
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test4 - GetACL call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        status = statArray[0];
        receivedACLList = aclListArray.get(0);
        Assertions.assertEquals(setACLList, receivedACLList, "Test5 - ACLs are expected to match");

        client.delete(path, status.getVersion());
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testZnodeExists(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/testZnodeExists";
        byte[] data = "test".getBytes();

        // create a node
        logger.info("Create znode " + path);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        // expire the ZKClient session and then call exists method for the path
        expireZooKeeperSession(client, timeout);
        final AtomicBoolean isDeleted = new AtomicBoolean(false);
        final CountDownLatch latch = new CountDownLatch(1);
        Stat stat = client.exists(path, new Watcher() {
            @Override
            public void process(WatchedEvent event) {
                if (event.getType() == Watcher.Event.EventType.NodeDeleted) {
                    isDeleted.set(true);
                    latch.countDown();
                }
            }
        });
        Assertions.assertNotNull(stat, "node with path " + path + " should exists");

        // now delete the znode and verify if the Watcher is called
        client.delete(path, stat.getVersion());
        latch.await(5000, TimeUnit.MILLISECONDS);
        Assertions.assertTrue(isDeleted.get(), "The watcher on the node should have been called");

        // calling async exists method and verifying the return values
        CountDownLatch latch2 = new CountDownLatch(1);
        final int[] rcArray = { -1 };
        final boolean[] statIsnull = { false };
        client.exists(path, null, new StatCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, Stat stat) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statIsnull[0] = (stat == null);
                cdlatch.countDown();
            }
        }, latch2);
        latch2.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.NONODE.intValue()) {
            Assertions.fail("exists call is supposed to return NONODE rcvalue, but it returned - "
                    + KeeperException.Code.get(rcArray[0]));
        }
        Assertions.assertTrue(statIsnull[0], "exists is supposed to return null for Stat,"
                + " since the node is already deleted");
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testGetSetData(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/testGetSetData";
        byte[] data = "test".getBytes();

        // create a node and call async getData method and verify its return value
        logger.info("Create znode " + path);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        CountDownLatch latch = new CountDownLatch(1);
        final Stat[] statArray = { null };
        final int[] rcArray = { -1 };
        final byte[][] dataArray = { {} };
        client.getData(path, true, new DataCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                dataArray[0] = data;
                cdLatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test1 - getData call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        Assertions.assertArrayEquals(data, dataArray[0], "Test1 - getData output - ");
        Stat stat = statArray[0];

        // expire the ZKClient session and then call async setData with new data
        expireZooKeeperSession(client, timeout);
        latch = new CountDownLatch(1);
        data = "newtest".getBytes();
        client.setData(path, data, stat.getVersion(), new StatCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, Stat stat) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                cdlatch.countDown();
            }
        }, latch);
        Assertions.assertTrue(latch.await(6000, TimeUnit.MILLISECONDS),
                "setData operation should have completed successfully");
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test2 - setData call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        stat = statArray[0];

        // call getData
        byte[] getDataRet = client.getData(path, null, stat);
        Assertions.assertArrayEquals(data, getDataRet, "Test3 - getData output - ");

        // call setdata and then async getData call
        data = "newesttest".getBytes();
        stat = client.setData(path, data, stat.getVersion());
        latch = new CountDownLatch(1);
        client.getData(path, null, new DataCallback() {
            @Override
            public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
                CountDownLatch cdLatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                statArray[0] = stat;
                dataArray[0] = data;
                cdLatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail("Test4 - getData call failed because of exception - " + KeeperException.Code.get(
                    rcArray[0]));
        }
        Assertions.assertArrayEquals(data, dataArray[0], "Test4 - getData output - ");
        stat = statArray[0];

        client.delete(path, stat.getVersion());
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testGetChildren(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(zkUtil.getZooKeeperConnectString(),
                timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        // create a root node
        String root = "/testGetChildren";
        byte[] rootData = "root".getBytes();
        logger.info("Create znode " + root);
        client.create(root, rootData, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        // create a child1 node
        String child1 = root + "/" + "child1";
        logger.info("Create znode " + child1);
        byte[] child1Data = "child1".getBytes();
        client.create(child1, child1Data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        // create a child2 node
        String child2 = root + "/" + "child2";
        logger.info("Create znode " + child2);
        byte[] child2Data = "child2".getBytes();
        client.create(child2, child2Data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        // call getChildren method and verify its return value
        Stat rootStat = new Stat();
        List<String> children = client.getChildren(root, null, rootStat);
        Assertions.assertEquals(2, children.size(), "Test1 - children size");

        // create a child3 node
        String child3 = root + "/" + "child3";
        logger.info("Create znode " + child3);
        byte[] child3Data = "child3".getBytes();
        client.create(child3, child3Data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        // call getChildren method and verify its return value
        children = client.getChildren(root, true, rootStat);
        Assertions.assertEquals(3, children.size(), "Test2 - children size");

        // call async getChildren method and verify its return value
        CountDownLatch latch = new CountDownLatch(1);
        final Stat[] statArray = { null };
        final int[] rcArray = { -1 };
        final int[] childrenCount = { 0 };
        client.getChildren(root, null, new Children2Callback() {
            @Override
            public void processResult(int rc, String path, Object ctx, List<String> children, Stat stat) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                childrenCount[0] = children.size();
                statArray[0] = stat;
                cdlatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail(
                    "Test3 - getChildren call failed because of exception - " + KeeperException.Code.get(rcArray[0]));
        }
        Assertions.assertEquals(3, childrenCount[0], "Test3 - children size");
        rootStat = statArray[0];

        // call async getChildren method and verify its return value
        latch = new CountDownLatch(1);
        client.getChildren(root, true, new Children2Callback() {
            @Override
            public void processResult(int rc, String path, Object ctx, List<String> children, Stat stat) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                childrenCount[0] = children.size();
                statArray[0] = stat;
                cdlatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail(
                    "Test4 - getChildren call failed because of exception - " + KeeperException.Code.get(rcArray[0]));
        }
        Assertions.assertEquals(3, childrenCount[0], "Test4 - children size");
        rootStat = statArray[0];

        // expire the ZKClient session and then call async setData with new data
        expireZooKeeperSession(client, timeout);

        // this is after previous session expiry. call getChildren method and verify its return value
        children = client.getChildren(root, null, rootStat);
        Assertions.assertEquals(3, children.size(), "Test5 - children size");

        // create a child4 node
        String child4 = root + "/" + "child4";
        logger.info("Create znode " + child4);
        byte[] child4Data = "child4".getBytes();
        client.create(child4, child4Data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);

        // call async getChildren method and verify its return value
        latch = new CountDownLatch(1);
        client.getChildren(root, null, new Children2Callback() {
            @Override
            public void processResult(int rc, String path, Object ctx, List<String> children, Stat stat) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                childrenCount[0] = children.size();
                statArray[0] = stat;
                cdlatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail(
                    "Test6 - getChildren call failed because of exception - " + KeeperException.Code.get(rcArray[0]));
        }
        Assertions.assertEquals(4, childrenCount[0], "Test6 - children size");
        rootStat = statArray[0];

        // expire the ZKClient session and then call async setData with new data
        expireZooKeeperSession(client, timeout);

        // call getChildren method and verify its return value
        children = client.getChildren(root, null);
        Assertions.assertEquals(4, children.size(), "Test7 - children size");

        // call getChildren method and verify its return value
        children = client.getChildren(root, true);
        Assertions.assertEquals(4, children.size(), "Test8 - children size");

        // call async getChildren method and verify its return value
        latch = new CountDownLatch(1);
        client.getChildren(root, true, new AsyncCallback.ChildrenCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx, List<String> children) {
                CountDownLatch cdlatch = (CountDownLatch) ctx;
                rcArray[0] = rc;
                childrenCount[0] = children.size();
                cdlatch.countDown();
            }
        }, latch);
        latch.await(3000, TimeUnit.MILLISECONDS);
        if (rcArray[0] != KeeperException.Code.OK.intValue()) {
            Assertions.fail(
                    "Test9 - getChildren call failed because of exception - " + KeeperException.Code.get(rcArray[0]));
        }
        Assertions.assertEquals(4, childrenCount[0], "Test9 - children size");
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testRetryOnCreatingEphemeralZnode(Class<? extends ZooKeeperCluster> zooKeeperUtilClass)
            throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(
                zkUtil.getZooKeeperConnectString(), timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/a";
        byte[] data = "test".getBytes();

        logger.info("Create znode " + path);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        logger.info("Created znode " + path);

        expireZooKeeperSession(client, timeout);
        logger.info("Create znode w/ new session : " + path);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        logger.info("Created znode w/ new session : " + path);
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testRetryAsyncOperations(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        final int timeout = 2000;
        ZooKeeperClient client = ZooKeeperClient.createConnectedZooKeeperClient(
                zkUtil.getZooKeeperConnectString(), timeout, new HashSet<Watcher>(), retryPolicy);
        Assertions.assertTrue(client.getState().isConnected(), "Client failed to connect an alive ZooKeeper.");

        String path = "/a";
        byte[] data = "test".getBytes();

        expireZooKeeperSession(client, timeout);
        logger.info("Create znode " + path);
        final CountDownLatch createLatch = new CountDownLatch(1);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT,
                new StringCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx, String name) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    createLatch.countDown();
                }
            }

        }, null);
        createLatch.await();
        logger.info("Created znode " + path);

        expireZooKeeperSession(client, timeout);
        logger.info("Create znode " + path);
        final CountDownLatch create2Latch = new CountDownLatch(1);
        client.create(path, data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT, (rc, path1, ctx, name) -> {
            if (KeeperException.Code.NODEEXISTS.intValue() == rc) {
                create2Latch.countDown();
            }
        }, null);
        create2Latch.await();
        logger.info("Created znode " + path);

        expireZooKeeperSession(client, timeout);
        logger.info("Exists znode " + path);
        final CountDownLatch existsLatch = new CountDownLatch(1);
        client.exists(path, false, new StatCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx, Stat stat) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    existsLatch.countDown();
                }
            }

        }, null);
        existsLatch.await();

        expireZooKeeperSession(client, timeout);
        final CountDownLatch getLatch = new CountDownLatch(1);
        logger.info("Get data from znode " + path);
        client.getData(path, false, new DataCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx, byte[] data, Stat stat) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    getLatch.countDown();
                }
            }

        }, null);
        getLatch.await();

        expireZooKeeperSession(client, timeout);
        logger.info("Create children under znode " + path);
        final CountDownLatch createChildLatch = new CountDownLatch(1);
        client.create(path + "/children", data, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT,
                new StringCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx, String name) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    createChildLatch.countDown();
                }
            }

        }, null);
        createChildLatch.await();

        expireZooKeeperSession(client, timeout);
        final CountDownLatch getChildLatch = new CountDownLatch(1);
        final AtomicReference<List<String>> children =
                new AtomicReference<List<String>>();
        client.getChildren(path, false, new Children2Callback() {

            @Override
            public void processResult(int rc, String path, Object ctx, List<String> childList, Stat stat) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    children.set(childList);
                    getChildLatch.countDown();
                }
            }

        }, null);
        getChildLatch.await();
        Assertions.assertNotNull(children.get());
        Assertions.assertEquals(1, children.get().size());
        Assertions.assertEquals("children", children.get().get(0));
        logger.info("Get children under znode " + path);

        expireZooKeeperSession(client, timeout);
        final CountDownLatch deleteChildLatch = new CountDownLatch(1);
        client.delete(path + "/children", -1, new VoidCallback() {

            @Override
            public void processResult(int rc, String path, Object ctx) {
                if (KeeperException.Code.OK.intValue() == rc) {
                    deleteChildLatch.countDown();
                }
            }

        }, null);
        deleteChildLatch.await();
        logger.info("Delete children from znode " + path);
    }

    @ParameterizedTest
    @MethodSource("zooKeeperUtilClasses")
    public void testAllowReadOnlyMode(Class<? extends ZooKeeperCluster> zooKeeperUtilClass) throws Exception {
        startCluster(zooKeeperUtilClass);
        if (zkUtil instanceof ZooKeeperClusterUtil) {
            System.setProperty("readonlymode.enabled", "true");
            ((ZooKeeperClusterUtil) zkUtil).enableLocalSession(true);
            zkUtil.restartCluster();
            Thread.sleep(2000);
            ((ZooKeeperClusterUtil) zkUtil).stopPeer(2);
            ((ZooKeeperClusterUtil) zkUtil).stopPeer(3);
        }

        try (ZooKeeperClient client = ZooKeeperClient.newBuilder()
                .connectString(zkUtil.getZooKeeperConnectString())
                .sessionTimeoutMs(30000)
                .watchers(new HashSet<Watcher>())
                .operationRetryPolicy(retryPolicy)
                .allowReadOnlyMode(true)
                .build()) {
            Assertions.assertTrue(client.getState().isConnected(),
                    "Client failed to connect a ZooKeeper in read-only mode.");
        } finally {
            if (zkUtil instanceof ZooKeeperClusterUtil) {
                System.setProperty("readonlymode.enabled", "false");
                ((ZooKeeperClusterUtil) zkUtil).enableLocalSession(false);
            }
        }
    }

}

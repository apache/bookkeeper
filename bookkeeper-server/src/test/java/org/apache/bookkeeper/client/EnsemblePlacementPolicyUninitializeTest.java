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
package org.apache.bookkeeper.client;

import static org.apache.bookkeeper.client.TopologyAwareEnsemblePlacementPolicy.REPP_DNS_RESOLVER_CLASS;
import static org.apache.bookkeeper.feature.SettableFeatureProvider.DISABLE_ALL;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.util.HashedWheelTimer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.net.DNSToSwitchMapping;
import org.apache.bookkeeper.net.NetworkTopology;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.BookKeeperClusterTestCase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that placement policies release the DNS resolver they create, and that closing a {@link BookKeeper} client
 * uninitializes its placement policy.
 */
public class EnsemblePlacementPolicyUninitializeTest extends BookKeeperClusterTestCase {

    /**
     * A DNS resolver that counts how many times it is closed.
     */
    public static class CloseableDNSResolver implements DNSToSwitchMapping, AutoCloseable {

        static final List<CloseableDNSResolver> INSTANCES = new CopyOnWriteArrayList<>();

        final AtomicInteger closeCount = new AtomicInteger();

        public CloseableDNSResolver() {
            INSTANCES.add(this);
        }

        @Override
        public List<String> resolve(List<String> names) {
            List<String> racks = new ArrayList<>(names.size());
            for (int i = 0; i < names.size(); i++) {
                racks.add(NetworkTopology.DEFAULT_REGION_AND_RACK);
            }
            return racks;
        }

        @Override
        public void reloadCachedMappings() {
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }

    private HashedWheelTimer timer;

    public EnsemblePlacementPolicyUninitializeTest() {
        super(0);
    }

    @BeforeEach
    public void setUpResolvers() {
        CloseableDNSResolver.INSTANCES.clear();
        timer = new HashedWheelTimer();
    }

    @AfterEach
    public void stopTimer() {
        timer.stop();
    }

    private static ClientConfiguration confWithCloseableResolver() {
        ClientConfiguration conf = new ClientConfiguration();
        conf.setProperty(REPP_DNS_RESOLVER_CLASS, CloseableDNSResolver.class.getName());
        return conf;
    }

    private void initialize(EnsemblePlacementPolicy policy, Optional<DNSToSwitchMapping> resolver) {
        policy.initialize(confWithCloseableResolver(), resolver, timer, DISABLE_ALL, NullStatsLogger.INSTANCE,
                BookieSocketAddress.LEGACY_BOOKIEID_RESOLVER);
    }

    private static CloseableDNSResolver theOnlyCreatedResolver() {
        assertEquals(1, CloseableDNSResolver.INSTANCES.size());
        return CloseableDNSResolver.INSTANCES.get(0);
    }

    @Test
    public void testRackawarePolicyClosesTheResolverItCreated() {
        RackawareEnsemblePlacementPolicy policy = new RackawareEnsemblePlacementPolicy();
        initialize(policy, Optional.empty());

        policy.uninitalize();

        assertEquals(1, theOnlyCreatedResolver().closeCount.get());
    }

    @Test
    public void testRackawarePolicyDoesNotCloseAResolverItWasGiven() {
        CloseableDNSResolver resolver = new CloseableDNSResolver();
        RackawareEnsemblePlacementPolicy policy = new RackawareEnsemblePlacementPolicy();
        initialize(policy, Optional.of(resolver));

        policy.uninitalize();

        assertEquals(0, resolver.closeCount.get());
    }

    @Test
    public void testZoneawarePolicyClosesTheResolverItCreated() {
        ZoneawareEnsemblePlacementPolicy policy = new ZoneawareEnsemblePlacementPolicy();
        initialize(policy, Optional.empty());

        policy.uninitalize();

        assertEquals(1, theOnlyCreatedResolver().closeCount.get());
    }

    @Test
    public void testZoneawarePolicyDoesNotCloseAResolverItWasGiven() {
        CloseableDNSResolver resolver = new CloseableDNSResolver();
        ZoneawareEnsemblePlacementPolicy policy = new ZoneawareEnsemblePlacementPolicy();
        initialize(policy, Optional.of(resolver));

        policy.uninitalize();

        assertEquals(0, resolver.closeCount.get());
    }

    @Test
    public void testClosingTheClientClosesTheResolverOfItsPlacementPolicy() throws Exception {
        ClientConfiguration conf = confWithCloseableResolver();
        conf.setMetadataServiceUri(zkUtil.getMetadataServiceUri());
        conf.setEnsemblePlacementPolicy(RackawareEnsemblePlacementPolicy.class);
        BookKeeper bkc = new BookKeeper(conf);
        CloseableDNSResolver resolver = theOnlyCreatedResolver();
        assertEquals(0, resolver.closeCount.get());

        bkc.close();

        assertEquals(1, resolver.closeCount.get());
    }
}

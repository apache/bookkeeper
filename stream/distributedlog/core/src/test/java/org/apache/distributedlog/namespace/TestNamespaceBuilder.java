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
package org.apache.distributedlog.namespace;

import static org.apache.distributedlog.LocalDLMEmulator.DLOG_NAMESPACE;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import org.apache.distributedlog.BKDistributedLogNamespace;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.TestDistributedLogBase;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.api.namespace.NamespaceBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Test Namespace Builder.
 */
public class TestNamespaceBuilder extends TestDistributedLogBase {

    @Test
    @Timeout(60)
    public void testEmptyBuilder() {
        assertThrows(NullPointerException.class, () -> NamespaceBuilder.newBuilder().build());
    }

    @Test
    @Timeout(60)
    public void testMissingUri() {
        assertThrows(NullPointerException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .build());
    }

    @Test
    @Timeout(60)
    public void testMissingSchemeInUri() {
        assertThrows(NullPointerException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("/test"))
                .build());
    }

    @Test
    @Timeout(60)
    public void testInvalidSchemeInUri() {
        assertThrows(IllegalArgumentException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("dist://invalid/scheme/in/uri"))
                .build());
    }

    @Test
    @Timeout(60)
    public void testInvalidSchemeCorrectBackendInUri() {
        assertThrows(IllegalArgumentException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("dist-bk://invalid/scheme/in/uri"))
                .build());
    }

    @Test
    @Timeout(60)
    public void testUnknownBackendInUri() {
        assertThrows(IllegalArgumentException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("distributedlog-unknown://invalid/scheme/in/uri"))
                .build());
    }

    @Test
    @Timeout(60)
    public void testNullStatsLogger() {
        assertThrows(NullPointerException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("distributedlog-bk://localhost/distributedlog"))
                .statsLogger(null)
                .build());
    }

    @Test
    @Timeout(60)
    public void testNullClientId() {
        assertThrows(NullPointerException.class, () -> NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("distributedlog-bk://localhost/distributedlog"))
                .clientId(null)
                .build());
    }

    @Test
    @Timeout(60)
    public void testBuildBKDistributedLogNamespace() throws Exception {
        Namespace namespace = NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("distributedlog-bk://" + zkServers + DLOG_NAMESPACE + "/bknamespace"))
                .build();
        try {
            assertTrue(namespace instanceof BKDistributedLogNamespace,
                    "distributedlog-bk:// should build bookkeeper based distributedlog namespace");
        } finally {
            namespace.close();
        }
    }

    @Test
    @Timeout(60)
    public void testBuildWhenMissingBackendInUri() throws Exception {
        Namespace namespace = NamespaceBuilder.newBuilder()
                .conf(new DistributedLogConfiguration())
                .uri(new URI("distributedlog://" + zkServers + DLOG_NAMESPACE + "/defaultnamespace"))
                .build();
        try {
            assertTrue(namespace instanceof BKDistributedLogNamespace,
                    "distributedlog:// should build bookkeeper based distributedlog namespace");
        } finally {
            namespace.close();
        }
    }
}

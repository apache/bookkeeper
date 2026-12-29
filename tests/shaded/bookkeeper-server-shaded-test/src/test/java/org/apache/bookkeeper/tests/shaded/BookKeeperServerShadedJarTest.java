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
package org.apache.bookkeeper.tests.shaded;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * Test whether the bookkeeper-server-shaded jar is generated correctly.
 */
public class BookKeeperServerShadedJarTest {

    @Test
    public void testProtobufIsNotIncluded() {
        // protobuf-java is no longer a runtime dependency after the LightProto migration
        assertThrows(ClassNotFoundException.class, () -> Class.forName("com.google.protobuf.Message"));
    }

    @Test
    public void testGuavaIsShaded() {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("com.google.common.cache.Cache"));
    }

    @Test
    public void testGuavaShadedPath() throws Exception {
        Class.forName("org.apache.bookkeeper.shaded.com.google.common.cache.Cache");
        assertTrue(true);
    }

    @Test
    public void testBookKeeperCommon() throws Exception {
        Class.forName("org.apache.bookkeeper.common.util.OrderedExecutor");
        assertTrue(true);
    }

    @Test
    public void testBookKeeperProto() throws Exception {
        Class.forName("org.apache.bookkeeper.proto.AddRequest");
        assertTrue(true);
    }

    @Test
    public void testCirceChecksum() throws Exception {
        Class.forName("com.scurrilous.circe.checksum.Crc32cIntChecksum");
        assertTrue(true);
    }
}

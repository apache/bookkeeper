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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A Jupiter subclass of BookKeeperClusterTestCase whose single test sleeps much longer than the
 * testTimeoutSecs its constructor passes. It is only run through the JUnit Platform engine API by
 * {@link BookKeeperClusterTestCaseTimeoutTest}, which sets {@link #ENABLED_PARAMETER}; it is disabled when
 * a test runner (for example surefire with a {@code -Dtest} pattern that matches every class) picks it up on
 * its own.
 */
@EnabledIf("isEnabled")
public class SleepingJupiterClusterFixture extends BookKeeperClusterTestCase {

    static final String ENABLED_PARAMETER = "bk.test.sleepingJupiterClusterFixture.enabled";
    static final int TEST_TIMEOUT_SECS = 2;
    static final long SLEEP_MILLIS = 5000;

    public SleepingJupiterClusterFixture() {
        super(0, TEST_TIMEOUT_SECS);
    }

    static boolean isEnabled(ExtensionContext context) {
        return context.getConfigurationParameter(ENABLED_PARAMETER, Boolean::parseBoolean).orElse(false);
    }

    @Test
    public void testSleepsLongerThanTestTimeoutSecs() throws InterruptedException {
        Thread.sleep(SLEEP_MILLIS);
    }
}

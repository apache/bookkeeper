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

package org.apache.bookkeeper.tools.cli.helpers;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.apache.bookkeeper.discover.RegistrationManager;
import org.junit.jupiter.api.BeforeEach;

/**
 * A test base for testing cookie commands.
 */
public class CookieCommandTestBase extends CommandTestBase {

    protected static final String INVALID_BOOKIE_ID = "127.0.0.1";
    protected static final String BOOKIE_ID = "127.0.0.1:3181";

    protected RegistrationManager rm;


    @BeforeEach
    public void setup() throws Exception {
        this.rm = mock(RegistrationManager.class);
        mockMetadataDriversWithRegistrationManager(rm);
    }

    protected void assertBookieIdMissing(String consoleOutput) {
        assertTrue(consoleOutput.contains("No bookie id or more bookie ids is specified"), consoleOutput);
    }

    protected void assertInvalidBookieId(String consoleOutput, String bookieId) {
        assertTrue(consoleOutput.contains("Invalid bookie id '" + bookieId + "'"), consoleOutput);
    }

    protected void assertOptionMissing(String consoleOutput, String option) {
        assertTrue(consoleOutput.contains("The following option is required: " + option), consoleOutput);
    }

    protected void assertPrintUsage(String consoleOutput, String usage) {
        assertTrue(consoleOutput.contains("Usage:  " + usage), consoleOutput);
    }

    protected void assertCookieFileNotExists(String consoleOutput, String cookieFile) {
        assertTrue(consoleOutput.contains("Cookie file '" + cookieFile + "' doesn't exist."), consoleOutput);
    }

}

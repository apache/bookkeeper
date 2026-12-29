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
package org.apache.bookkeeper.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.bookkeeper.bookie.ExitCode;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.server.service.BookieService;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link Main}.
 */
public class MainTest {

    @Test
    public void testGetBookieStartupExitCodeReturnsRecordedFailure() {
        BookieService bookieService = mock(BookieService.class);
        when(bookieService.getStartupExitCode()).thenReturn(ExitCode.BOOKIE_EXCEPTION);
        LifecycleComponent leading = mock(LifecycleComponent.class);
        LifecycleComponent trailing = mock(LifecycleComponent.class);
        LifecycleComponentStack stack = LifecycleComponentStack.newBuilder()
                .withName("bookie-server")
                .addComponent(leading)
                .addComponent(bookieService)
                .addComponent(trailing)
                .build();

        assertEquals(ExitCode.BOOKIE_EXCEPTION, Main.getBookieStartupExitCode(stack));
    }

    @Test
    public void testGetBookieStartupExitCodeDefaultsToOk() {
        LifecycleComponent component = mock(LifecycleComponent.class);
        LifecycleComponentStack stack = LifecycleComponentStack.newBuilder()
                .withName("bookie-server")
                .addComponent(component)
                .build();

        assertEquals(ExitCode.OK, Main.getBookieStartupExitCode(stack));
    }
}

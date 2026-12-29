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
package org.apache.bookkeeper.server.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.Thread.UncaughtExceptionHandler;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.bookie.ExitCode;
import org.apache.bookkeeper.common.allocator.ByteBufAllocatorWithOomHandler;
import org.apache.bookkeeper.common.component.ComponentInfoPublisher;
import org.apache.bookkeeper.common.component.Lifecycle;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.common.component.LifecycleListener;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.conf.TestBKConfiguration;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link BookieService} lifecycle failure propagation.
 */
public class BookieServiceTest {

    @Test
    public void testStartFailsWhenServerDoesNotRun() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(false);
        when(server.getExitCode()).thenReturn(ExitCode.BOOKIE_EXCEPTION);
        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));

        try {
            service.start();
            fail("Expected BookieService.start to fail");
        } catch (BookieService.BookieStartException e) {
            assertEquals(ExitCode.BOOKIE_EXCEPTION, e.getExitCode());
        }
        verify(server).start();
    }

    @Test
    public void testDeferredStartFailureDoesNotStartShutdownHook() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(false);
        when(server.getExitCode()).thenReturn(ExitCode.BOOKIE_EXCEPTION);
        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));
        AtomicReference<Throwable> handled = new AtomicReference<>();
        service.setExceptionHandler((t, e) -> handled.set(e));

        try {
            service.start();
            fail("Expected BookieService.start to abort the component stack");
        } catch (BookieService.BookieStartException e) {
            assertEquals(ExitCode.BOOKIE_EXCEPTION, e.getExitCode());
        }

        assertNull(handled.get(), "the deferred path must not start the lifecycle shutdown hook");
        assertEquals(ExitCode.BOOKIE_EXCEPTION, service.getStartupExitCode());
        verify(server).start();
    }

    @Test
    public void testDoStartFailureIsReportedThroughLifecycleHandler() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(false);
        when(server.getExitCode()).thenReturn(ExitCode.OK);
        doThrow(new IOException("injected")).when(server).start();
        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));
        AtomicInteger handled = new AtomicInteger();
        service.setExceptionHandler((t, e) -> handled.incrementAndGet());

        service.start();

        assertEquals(1, handled.get(), "the lifecycle handler must run exactly once");
        assertEquals(ExitCode.SERVER_EXCEPTION, service.getStartupExitCode());
        verify(server).start();
    }

    @Test
    public void testDoStartFailureAfterServerReportsRunningKeepsFailureCode() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(true);
        when(server.getExitCode()).thenReturn(ExitCode.OK);
        doThrow(new IOException("injected")).when(server).start();
        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));
        AtomicInteger handled = new AtomicInteger();
        service.setExceptionHandler((t, e) -> handled.incrementAndGet());

        service.start();

        assertEquals(1, handled.get(), "the lifecycle handler must run exactly once");
        assertEquals(ExitCode.SERVER_EXCEPTION, service.getStartupExitCode());
        verify(server).start();
    }

    @Test
    public void testStartFailureAbortsRemainingComponents() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(false);
        when(server.getExitCode()).thenReturn(ExitCode.BOOKIE_EXCEPTION);
        BookieSocketAddress address = mock(BookieSocketAddress.class);
        when(address.getPort()).thenReturn(3181);
        when(address.getHostName()).thenReturn("localhost");
        when(server.getLocalAddress()).thenReturn(address);

        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));
        AtomicBoolean trailingStarted = new AtomicBoolean(false);
        LifecycleComponent trailing = new TestLifecycleComponent(trailingStarted);
        LifecycleComponentStack stack = LifecycleComponentStack.newBuilder()
                .withName("test-stack")
                .addComponent(service)
                .addComponent(trailing)
                .build();
        AtomicReference<Throwable> handled = new AtomicReference<>();
        stack.setExceptionHandler((thread, throwable) -> handled.set(throwable));

        try {
            stack.start();
            fail("Expected the component stack to abort on a failed bookie start");
        } catch (BookieService.BookieStartException e) {
            assertEquals(ExitCode.BOOKIE_EXCEPTION, e.getExitCode());
        }

        assertNull(handled.get(), "the deferred path must not start the lifecycle shutdown hook");
        assertEquals(ExitCode.BOOKIE_EXCEPTION, service.getStartupExitCode());
        assertFalse(trailingStarted.get(), "components after a failed BookieService must not start");
    }

    private static class TestLifecycleComponent implements LifecycleComponent {
        private final AtomicBoolean started;
        private volatile Lifecycle.State state = Lifecycle.State.INITIALIZED;

        TestLifecycleComponent(AtomicBoolean started) {
            this.started = started;
        }

        @Override
        public String getName() {
            return "test-component";
        }

        @Override
        public Lifecycle.State lifecycleState() {
            return state;
        }

        @Override
        public void addLifecycleListener(LifecycleListener listener) {
        }

        @Override
        public void removeLifecycleListener(LifecycleListener listener) {
        }

        @Override
        public void publishInfo(ComponentInfoPublisher componentInfoPublisher) {
        }

        @Override
        public void start() {
            started.set(true);
            state = Lifecycle.State.STARTED;
        }

        @Override
        public void stop() {
            state = Lifecycle.State.STOPPED;
        }

        @Override
        public void close() {
            state = Lifecycle.State.CLOSED;
        }

        @Override
        public void setExceptionHandler(UncaughtExceptionHandler handler) {
        }
    }

    @Test
    public void testStartSucceedsWhenServerRuns() throws Exception {
        ServerConfiguration conf = TestBKConfiguration.newServerConfiguration();
        BookieServer server = mock(BookieServer.class);
        when(server.isRunning()).thenReturn(true);
        BookieService service = new BookieService(new BookieConfiguration(conf), server,
                NullStatsLogger.INSTANCE, mock(ByteBufAllocatorWithOomHandler.class));

        service.start();
        verify(server).start();
    }
}

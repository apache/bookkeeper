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

import static org.apache.bookkeeper.proto.BookieServer.newBookieServer;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.lang.Thread.UncaughtExceptionHandler;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.bookie.ExitCode;
import org.apache.bookkeeper.bookie.UncleanShutdownDetection;
import org.apache.bookkeeper.common.allocator.ByteBufAllocatorWithOomHandler;
import org.apache.bookkeeper.common.component.ComponentInfoPublisher;
import org.apache.bookkeeper.common.component.ComponentInfoPublisher.EndpointInfo;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.server.component.ServerLifecycleComponent;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.stats.StatsLogger;

/**
 * A {@link ServerLifecycleComponent} that starts the core bookie server.
 */

@CustomLog
public class BookieService extends ServerLifecycleComponent {
    public static final String NAME = "bookie-server";

    private final BookieServer server;
    private final ByteBufAllocatorWithOomHandler allocator;
    private volatile int startupExitCode = ExitCode.OK;
    private volatile boolean startFailedInDoStart;

    public BookieService(BookieConfiguration conf,
                         Bookie bookie,
                         StatsLogger statsLogger,
                         ByteBufAllocatorWithOomHandler allocator,
                         UncleanShutdownDetection uncleanShutdownDetection)
            throws Exception {
        super(NAME, conf, statsLogger);
        this.server = newBookieServer(conf.getServerConf(),
                                       bookie,
                                       statsLogger,
                                       allocator,
                                       uncleanShutdownDetection);
        this.allocator = allocator;
    }

    @VisibleForTesting
    BookieService(BookieConfiguration conf,
                  BookieServer server,
                  StatsLogger statsLogger,
                  ByteBufAllocatorWithOomHandler allocator) {
        super(NAME, conf, statsLogger);
        this.server = server;
        this.allocator = allocator;
    }

    @Override
    public void start() {
        try {
            super.start();
        } catch (RuntimeException e) {
            throw new BookieStartException(ExitCode.SERVER_EXCEPTION, e);
        }
        if (startFailedInDoStart) {
            // The base class already invoked the lifecycle exception handler, which starts the
            // shutdown hook; keep the established contract. Record the code independently of
            // isRunning() because the server may already report running when the failure occurs.
            startupExitCode = resolveStartupExitCode();
            return;
        }
        if (!server.isRunning()) {
            // The server returned normally without running (e.g. a deferred startup shutdown).
            // Throw synchronously so the component stack stops starting further components and
            // Main returns this code. Do not start the lifecycle shutdown hook here: the JVM
            // shutdown hook registered by ComponentStarter closes the stack when main() exits,
            // and starting it early would make Runtime.exit race an already-started hook.
            startupExitCode = resolveStartupExitCode();
            throw new BookieStartException(startupExitCode);
        }
    }

    private int resolveStartupExitCode() {
        int exitCode = server.getExitCode();
        return exitCode != ExitCode.OK ? exitCode : ExitCode.SERVER_EXCEPTION;
    }

    public int getStartupExitCode() {
        return startupExitCode;
    }

    @Override
    public void setExceptionHandler(UncaughtExceptionHandler handler) {
        super.setExceptionHandler(handler);
        server.setExceptionHandler(handler);
        allocator.setOomHandler((ex) -> {
                try {
                    log.error().exception(ex).log("Unable to allocate memory, exiting bookie");
                } finally {
                    if (uncaughtExceptionHandler != null) {
                        uncaughtExceptionHandler.uncaughtException(Thread.currentThread(), ex);
                    }
                }
            });
    }

    public BookieServer getServer() {
        return server;
    }

    @Override
    protected void doStart() {
        try {
            this.server.start();
        } catch (InterruptedException | IOException exc) {
            startFailedInDoStart = true;
            throw new RuntimeException("Failed to start bookie server", exc);
        } catch (RuntimeException | Error e) {
            startFailedInDoStart = true;
            throw e;
        }
    }

    @Override
    protected void doStop() {
        // no-op
    }

    @Override
    protected void doClose() throws IOException {
        this.server.shutdown();
    }

    /**
     * Signals that the underlying {@link BookieServer} did not reach a running state.
     */
    public static class BookieStartException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final int exitCode;

        BookieStartException(int exitCode) {
            this(exitCode, null);
        }

        BookieStartException(int exitCode, Throwable cause) {
            super("Bookie server failed to start with exit code " + exitCode, cause);
            this.exitCode = exitCode;
        }

        public int getExitCode() {
            return exitCode;
        }
    }

    @Override
    public void publishInfo(ComponentInfoPublisher componentInfoPublisher) {
        try {
            BookieSocketAddress localAddress = getServer().getLocalAddress();
            List<String> extensions = new ArrayList<>();
            if (conf.getServerConf().getTLSProviderFactoryClass() != null) {
                extensions.add("tls");
            }
            EndpointInfo endpoint = new EndpointInfo("bookie",
                    localAddress.getPort(),
                    localAddress.getHostName(),
                    "bookie-rpc", null, extensions);
            componentInfoPublisher.publishEndpoint(endpoint);

        } catch (UnknownHostException err) {
            log.error().exception(err).log("Cannot compute local address");
        }
    }

}

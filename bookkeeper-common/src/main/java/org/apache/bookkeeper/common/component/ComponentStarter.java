/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.bookkeeper.common.component;

import java.util.concurrent.CompletableFuture;
import lombok.CustomLog;
import org.apache.bookkeeper.common.concurrent.FutureUtils;

/**
 * Utils to start components.
 */
@CustomLog
public class ComponentStarter {

    static class ComponentShutdownHook implements Runnable {

        private final LifecycleComponent component;
        private final CompletableFuture<Void> future;

        ComponentShutdownHook(LifecycleComponent component,
                              CompletableFuture<Void> future) {
            this.component = component;
            this.future = future;
        }

        @Override
        public void run() {
            log.info().attr("component", component.getName()).log("Closing component in shutdown hook");
            try {
                component.close();
                log.info()
                        .attr("component", component.getName())
                        .log("Closed component in shutdown hook successfully. Exiting");
                FutureUtils.complete(future, null);
            } catch (Throwable e) {
                log.error()
                        .exception(e)
                        .attr("component", component.getName())
                        .log("Failed to close component in shutdown hook gracefully, Exiting anyway");
                future.completeExceptionally(e);
            }
        }

    }

    /**
     * Start a component and register a shutdown hook.
     *
     * <p>If the component fails to start, the failure is reported to the exception
     * handler installed by this method, which starts the shutdown hook. This method
     * waits for that hook to close the component and then rethrows the failure:
     * the component is already closed when the caller gets the exception, so the
     * caller can exit the process without cutting the shutdown short.
     *
     * @param component component to start.
     * @throws RuntimeException the unchecked failure raised by
     *                         {@link LifecycleComponent#start()}, rethrown as is
     * @throws Error the error raised by {@link LifecycleComponent#start()}, rethrown as is
     */
    public static CompletableFuture<Void> startComponent(LifecycleComponent component) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        final Thread shutdownHookThread = new Thread(
            new ComponentShutdownHook(component, future),
            "component-shutdown-thread"
        );

        // register a shutdown hook
        Runtime.getRuntime().addShutdownHook(shutdownHookThread);

        // register a component exception handler
        component.setExceptionHandler((t, e) -> {
            log.error()
                    .exception(e)
                    .attr("component", component.getName())
                    .attr("thread", t)
                    .log("Triggered exceptionHandler of Component because of Exception in Thread");
            System.err.println(e.getMessage());
            // start the shutdown hook when an uncaught exception happen in the lifecycle component.
            try {
                shutdownHookThread.start();
            } catch (IllegalThreadStateException ise) {
                // the shutdown hook thread is already running (e.g. triggered by a prior
                // exception or by the JVM shutdown sequence), so there is nothing else to do.
            }
        });

        component.publishInfo(new ComponentInfoPublisher());

        log.info().attr("component", component.getName()).log("Starting component");
        try {
            component.start();
        } catch (Throwable cause) {
            // the exception handler installed above has already started the
            // shutdown hook: wait for the components to be closed before
            // propagating, otherwise the caller could terminate the process in
            // the middle of the shutdown. join() returns immediately when the
            // hook was never started (a NEW thread is not alive).
            try {
                shutdownHookThread.join();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                cause.addSuppressed(ie);
            }
            throw cause;
        }
        log.info().attr("component", component.getName()).log("Started component");
        return future;
    }

}

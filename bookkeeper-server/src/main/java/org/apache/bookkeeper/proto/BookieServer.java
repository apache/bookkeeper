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
package org.apache.bookkeeper.proto;

import static org.apache.bookkeeper.bookie.BookKeeperServerStats.SERVER_SCOPE;
import static org.apache.bookkeeper.conf.AbstractConfiguration.PERMITTED_STARTUP_USERS;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBufAllocator;
import java.io.IOException;
import java.lang.Thread.UncaughtExceptionHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.Bookie;
import org.apache.bookkeeper.bookie.BookieCriticalThread;
import org.apache.bookkeeper.bookie.BookieException;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.ExitCode;
import org.apache.bookkeeper.bookie.UncleanShutdownDetection;
import org.apache.bookkeeper.conf.AbstractConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.processor.RequestProcessor;
import org.apache.bookkeeper.replication.ReplicationException.CompatibilityException;
import org.apache.bookkeeper.replication.ReplicationException.UnavailableException;
import org.apache.bookkeeper.server.Main;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.tls.SecurityException;
import org.apache.bookkeeper.tls.SecurityHandlerFactory;
import org.apache.bookkeeper.tls.SecurityProviderFactoryFactory;
import org.apache.zookeeper.KeeperException;

/**
 * Implements the server-side part of the BookKeeper protocol.
 *
 */
@CustomLog
public class BookieServer {
    final ServerConfiguration conf;
    BookieNettyServer nettyServer;
    private volatile boolean running = false;
    private final Bookie bookie;
    DeathWatcher deathWatcher;
    UncleanShutdownDetection uncleanShutdownDetection;

    int exitCode = ExitCode.OK;

    // request processor
    private final RequestProcessor requestProcessor;

    // Expose Stats
    private final StatsLogger statsLogger;

    // Exception handler
    private volatile UncaughtExceptionHandler uncaughtExceptionHandler = null;

    // configuration keys whose values must not be logged
    private static final Pattern SENSITIVE_KEY = Pattern.compile("password|secret|token", Pattern.CASE_INSENSITIVE);

    public BookieServer(ServerConfiguration conf,
                        Bookie bookie,
                        StatsLogger statsLogger,
                        ByteBufAllocator allocator,
                        UncleanShutdownDetection uncleanShutdownDetection)
            throws IOException, KeeperException, InterruptedException,
            BookieException, UnavailableException, CompatibilityException, SecurityException {
        this.conf = conf;
        validateUser(conf);
        log.info()
                .attr("overrides", overriddenConfig(conf))
                .log("Starting Bookie server");

        this.statsLogger = statsLogger;
        this.bookie = bookie;
        this.nettyServer = new BookieNettyServer(this.conf, null, allocator);
        this.uncleanShutdownDetection = uncleanShutdownDetection;

        final SecurityHandlerFactory shFactory;

        shFactory = SecurityProviderFactoryFactory
                .getSecurityProviderFactory(conf.getTLSProviderFactoryClass());

        this.requestProcessor = new BookieRequestProcessor(conf, bookie,
                statsLogger.scope(SERVER_SCOPE), shFactory, allocator, nettyServer.allChannels);
        this.nettyServer.setRequestProcessor(this.requestProcessor);
    }

    @VisibleForTesting
    public static BookieServer newBookieServer(ServerConfiguration conf,
                                               Bookie bookie,
                                               StatsLogger statsLogger,
                                               ByteBufAllocator allocator,
                                               UncleanShutdownDetection uncleanShutdownDetection)
            throws CompatibilityException, UnavailableException, SecurityException, IOException,
            InterruptedException, KeeperException, BookieException {
        return new BookieServer(conf, bookie, statsLogger, allocator, uncleanShutdownDetection);
    }

    /**
     * Currently the uncaught exception handler is used for DeathWatcher to notify
     * lifecycle management that a bookie is dead for some reasons.
     *
     * <p>in future, we can register this <tt>exceptionHandler</tt> to critical threads
     * so when those threads are dead, it will automatically trigger lifecycle management
     * to shutdown the process.
     */
    public void setExceptionHandler(UncaughtExceptionHandler exceptionHandler) {
        this.uncaughtExceptionHandler = exceptionHandler;
    }

    /**
     * Starts the bookie and its network server.
     *
     * <p>If any step of the startup fails, the bookie is shut down, the request
     * processor is closed, a non-{@link ExitCode#OK} exit code is recorded on
     * this server and the failure is rethrown. Callers must treat the exception
     * as a failed startup instead of a clean shutdown (see {@code Main#doMain},
     * which reports {@link #getExitCode()}), and must not assume the bookie is
     * still running.
     *
     * <p>The network server is not stopped here: it is bound when this server is
     * created, so {@link #shutdown()} must still be called to release the
     * listening port and its event loops.
     *
     * @throws InterruptedException if the network server startup is interrupted
     * @throws IOException if the bookie or the unclean shutdown detection fails
     *                     to start
     */
    public void start() throws InterruptedException, IOException {
        try {
            this.bookie.start();

            // fail fast, when bookie startup is not successful
            if (!this.bookie.isRunning()) {
                throw new IOException("Bookie failed to start, exit code: "
                        + nonOkExitCode(this.bookie.getExitCode()));
            }

            this.uncleanShutdownDetection.registerStartUp();
            this.nettyServer.start();

            running = true;
            deathWatcher = new DeathWatcher(conf);
            if (null != uncaughtExceptionHandler) {
                deathWatcher.setUncaughtExceptionHandler(uncaughtExceptionHandler);
            }
            deathWatcher.start();
        } catch (Throwable cause) {
            // Bookie#start is expected to handle its own failures via
            // shutdown(exitCode) and return; anything escaping it (an unchecked
            // exception) or failing after it (unclean shutdown detection or the
            // network server) is caught here. Record a non-OK exit code so the
            // process does not exit with OK (see Main#doMain), then release the
            // resources acquired so far.
            exitCode = nonOkExitCode(this.bookie.getExitCode());
            running = false;
            try {
                this.bookie.shutdown();
            } catch (Throwable t) {
                cause.addSuppressed(t);
            }
            try {
                this.requestProcessor.close();
            } catch (Throwable t) {
                cause.addSuppressed(t);
            }
            throw cause;
        }
    }

    private static int nonOkExitCode(int code) {
        return code != ExitCode.OK ? code : ExitCode.BOOKIE_EXCEPTION;
    }

    @VisibleForTesting
    public BookieSocketAddress getLocalAddress() throws UnknownHostException {
        return BookieImpl.getBookieAddress(conf);
    }

    @VisibleForTesting
    public BookieId getBookieId() throws UnknownHostException {
        return BookieImpl.getBookieId(conf);
    }

    @VisibleForTesting
    public Bookie getBookie() {
        return bookie;
    }

    @VisibleForTesting
    public BookieRequestProcessor getBookieRequestProcessor() {
        return (BookieRequestProcessor) requestProcessor;
    }

    /**
     * Suspend processing of requests in the bookie (for testing).
     */
    @VisibleForTesting
    public void suspendProcessing() {
        log.debug().attr("port", () -> conf.getBookiePort()).log("Suspending bookie server");
        nettyServer.suspendProcessing();
    }

    /**
     * Resume processing requests in the bookie (for testing).
     */
    @VisibleForTesting
    public void resumeProcessing() {
        log.debug().attr("port", () -> conf.getBookiePort()).log("Resuming bookie server");
        nettyServer.resumeProcessing();
    }

    public synchronized void shutdown() {
        log.info("Shutting down BookieServer");
        this.nettyServer.shutdown();
        if (!running) {
            return;
        }
        this.requestProcessor.close();
        exitCode = bookie.shutdown();
        uncleanShutdownDetection.registerCleanShutdown();
        running = false;
    }

    /**
     * Ensure the current user can start-up the process if it's restricted.
     */
    private void validateUser(ServerConfiguration conf) throws BookieException {
        if (conf.containsKey(PERMITTED_STARTUP_USERS)) {
            String currentUser = System.getProperty("user.name");
            String[] propertyValue = conf.getPermittedStartupUsers();
            for (String s : propertyValue) {
                if (s.equals(currentUser)) {
                    return;
                }
            }
            String errorMsg =
                    "System cannot start because current user isn't in permittedStartupUsers."
                            + " Current user: " + currentUser + " permittedStartupUsers: "
                            + Arrays.toString(propertyValue);
            log.error(errorMsg);
            throw new BookieException.BookieUnauthorizedAccessException(errorMsg);
        }
    }

    /**
     * Returns the entries of {@code conf} whose value differs from the built-in default, keyed by
     * configuration property name.
     *
     * <p>The defaults are not stored in the configuration but encoded in the {@link ServerConfiguration}
     * getters, so every getter is invoked on both {@code conf} and an empty configuration, recording the
     * keys it reads. When the two results differ, the recorded keys that are explicitly set in {@code conf}
     * are reported, with the value masked when the key looks like a secret. Keys that no getter reads
     * (settings of other components, or unrelated entries loaded from a shared properties file) are not
     * reported.
     *
     * <p>Since every public {@code get*}/{@code is*} getter of {@link ServerConfiguration} is invoked
     * reflectively here on each bookie start, those getters must remain side-effect free and cheap.
     */
    @VisibleForTesting
    static Map<String, Object> overriddenConfig(ServerConfiguration conf) {
        KeyRecordingConfiguration actual = new KeyRecordingConfiguration(conf);
        KeyRecordingConfiguration defaults = new KeyRecordingConfiguration(new ServerConfiguration());
        Map<String, Object> overrides = new TreeMap<>();
        for (Method getter : ServerConfiguration.class.getMethods()) {
            if (!isGetter(getter)) {
                continue;
            }
            actual.keys.clear();
            defaults.keys.clear();
            if (Objects.deepEquals(invoke(getter, actual), invoke(getter, defaults))) {
                continue;
            }
            Set<String> keys = new HashSet<>(actual.keys);
            keys.addAll(defaults.keys);
            for (String key : keys) {
                if (conf.containsKey(key)) {
                    overrides.put(key, SENSITIVE_KEY.matcher(key).find() ? "******" : conf.getProperty(key));
                }
            }
        }
        return overrides;
    }

    private static boolean isGetter(Method method) {
        return method.getParameterCount() == 0
                && !Modifier.isStatic(method.getModifiers())
                && AbstractConfiguration.class.isAssignableFrom(method.getDeclaringClass())
                && (method.getName().startsWith("get") || method.getName().startsWith("is"));
    }

    private static Object invoke(Method getter, ServerConfiguration conf) {
        try {
            return getter.invoke(conf);
        } catch (InvocationTargetException e) {
            // a getter rejecting the configured value still means the value differs from the default
            return e.getCause().getClass();
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A {@link ServerConfiguration} that reads its properties from another configuration and records the
     * keys that have been looked up.
     *
     * <p>Besides the two internal hooks, {@code getList} must be overridden because
     * {@code CompositeConfiguration} implements it (and {@code getStringArray}) by reading its child
     * configurations directly.
     */
    private static class KeyRecordingConfiguration extends ServerConfiguration {
        private final ServerConfiguration source;
        private final Set<String> keys = new HashSet<>();

        KeyRecordingConfiguration(ServerConfiguration source) {
            this.source = source;
        }

        @Override
        protected Object getPropertyInternal(String key) {
            keys.add(key);
            return source.getProperty(key);
        }

        @Override
        protected boolean containsKeyInternal(String key) {
            keys.add(key);
            return source.containsKey(key);
        }

        @Override
        public List<Object> getList(String key, List<?> defaultValue) {
            keys.add(key);
            return source.getList(key, defaultValue);
        }
    }


    public boolean isRunning() {
        return bookie.isRunning() && nettyServer.isRunning() && running;
    }

    /**
     * Whether bookie is running?
     *
     * @return true if bookie is running, otherwise return false
     */
    public boolean isBookieRunning() {
        return bookie.isRunning();
    }

    public void join() throws InterruptedException {
        bookie.join();
    }

    public int getExitCode() {
        return exitCode;
    }

    /**
     * A thread to watch whether bookie and nioserver are still alive.
     */
    private class DeathWatcher extends BookieCriticalThread {

        private final int watchInterval;

        DeathWatcher(ServerConfiguration conf) {
            super("BookieDeathWatcher-" + conf.getBookiePort());
            watchInterval = conf.getDeathWatchInterval();
            // set a default uncaught exception handler to shutdown the bookie server
            // when it notices the bookie is not running any more.
            setUncaughtExceptionHandler((thread, cause) -> {
                log.info()
                        .exception(cause)
                        .attr("threadName", thread.getName())
                    .log("BookieDeathWatcher exited loop due to uncaught exception");
                shutdown();
            });
        }

        @Override
        public void run() {
            while (true) {
                try {
                    Thread.sleep(watchInterval);
                } catch (InterruptedException ie) {
                    // do nothing
                    Thread.currentThread().interrupt();
                }
                if (!isBookieRunning()) {
                    log.info("BookieDeathWatcher noticed the bookie is not running any more, exiting the watch loop!");
                    // death watcher has noticed that bookie is not running any more
                    // throw an exception to fail the death watcher thread and it will
                    // trigger the uncaught exception handler to handle this "bookie not running" situation.
                    throw new RuntimeException("Bookie is not running any more");
                }
            }
        }
    }


    /**
     * Legacy Method to run bookie server.
     */
    public static void main(String[] args) {
        Main.main(args);
    }

    @Override
    public  String toString() {
        String addr = "UNKNOWN";
        String id = "?";
        try {
            addr = BookieImpl.getBookieAddress(conf).toString();
            id = getBookieId().toString();
        } catch (UnknownHostException e) {
            //Ignored...
        }
        return "Bookie Server listening on " + addr + " with id " + id;
    }
}

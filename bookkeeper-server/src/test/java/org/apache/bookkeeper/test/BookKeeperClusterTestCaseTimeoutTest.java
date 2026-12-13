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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.engine.JupiterTestEngine;
import org.junit.platform.engine.ConfigurationParameters;
import org.junit.platform.engine.DiscoveryFilter;
import org.junit.platform.engine.DiscoverySelector;
import org.junit.platform.engine.EngineDiscoveryRequest;
import org.junit.platform.engine.EngineExecutionListener;
import org.junit.platform.engine.ExecutionRequest;
import org.junit.platform.engine.OutputDirectoryCreator;
import org.junit.platform.engine.TestDescriptor;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.UniqueId;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.engine.support.store.Namespace;
import org.junit.platform.engine.support.store.NamespacedHierarchicalStore;

/**
 * Tests that the per-test timeout configured with the testTimeoutSecs constructor argument of
 * BookKeeperClusterTestCase also applies when the subclass runs on the JUnit 5 (Jupiter) engine.
 *
 * The timeout is only implemented with JUnit 4's @Rule Timeout, which the Jupiter engine
 * ignores, so Jupiter subclasses run their tests without any per-test timeout. See
 * apache/bookkeeper#4974.
 */
public class BookKeeperClusterTestCaseTimeoutTest {

    private static final int TEST_TIMEOUT_SECS = 2;
    private static final long SLEEP_MILLIS = 5000;

    /**
     * A Jupiter subclass of BookKeeperClusterTestCase whose single test sleeps much longer than
     * the testTimeoutSecs its constructor passes.
     */
    public static class SleepingJupiterSubclass extends BookKeeperClusterTestCase {

        public SleepingJupiterSubclass() {
            super(0, TEST_TIMEOUT_SECS);
        }

        @Test
        public void testSleepsLongerThanTestTimeoutSecs() throws InterruptedException {
            Thread.sleep(SLEEP_MILLIS);
        }
    }

    @Test
    public void testJupiterSubclassHonorsTestTimeoutSecs() throws IOException {
        JupiterTestEngine engine = new JupiterTestEngine();
        Path outputDirectoryRoot = Files.createTempDirectory("bk-cluster-timeout-test");
        ConfigurationParameters configurationParameters = new EmptyConfigurationParameters();

        TestDescriptor engineDescriptor = engine.discover(
                new SingleClassDiscoveryRequest(SleepingJupiterSubclass.class,
                        new TempDirOutputDirectoryCreator(outputDirectoryRoot)),
                UniqueId.forEngine(engine.getId()));

        List<Throwable> failures = new ArrayList<>();
        AtomicInteger testsFinished = new AtomicInteger();
        NamespacedHierarchicalStore<Namespace> sessionStore = new NamespacedHierarchicalStore<>(
                null, NamespacedHierarchicalStore.CloseAction.closeAutoCloseables());
        NamespacedHierarchicalStore<Namespace> store = sessionStore.newChild();
        engine.execute(ExecutionRequest.create(engineDescriptor, new EngineExecutionListener() {
            @Override
            public void executionFinished(TestDescriptor descriptor, TestExecutionResult result) {
                if (descriptor.isTest()) {
                    testsFinished.incrementAndGet();
                    if (result.getStatus() == TestExecutionResult.Status.FAILED) {
                        result.getThrowable().ifPresent(failures::add);
                    }
                }
            }
        }, configurationParameters, new TempDirOutputDirectoryCreator(outputDirectoryRoot), store));

        assertEquals(1, testsFinished.get(),
                "The test method of the Jupiter subclass should have been discovered and executed");
        String outcome = failures.isEmpty() ? "succeeded" : "failed with something else: " + failures;
        assertEquals(1, failures.size(),
                "testTimeoutSecs=" + TEST_TIMEOUT_SECS + " must bound each test of a Jupiter subclass of "
                        + "BookKeeperClusterTestCase: the test that sleeps " + SLEEP_MILLIS + " ms should fail "
                        + "with a timeout, but it " + outcome);
        assertTrue(isTimeoutFailure(failures.get(0)),
                "Expected a timeout failure, but the test failed with: " + failures.get(0));
    }

    private static boolean isTimeoutFailure(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            String typeName = t.getClass().getSimpleName();
            String message = t.getMessage() == null ? "" : t.getMessage();
            if (typeName.contains("Timeout") || typeName.contains("TimedOut")
                    || message.toLowerCase().contains("timed out")
                    || message.toLowerCase().contains("timeout")) {
                return true;
            }
        }
        return false;
    }

    static final class SingleClassDiscoveryRequest implements EngineDiscoveryRequest {

        private final DiscoverySelector selector;
        private final OutputDirectoryCreator outputDirectoryCreator;

        SingleClassDiscoveryRequest(Class<?> testClass, OutputDirectoryCreator outputDirectoryCreator) {
            this.selector = DiscoverySelectors.selectClass(testClass);
            this.outputDirectoryCreator = outputDirectoryCreator;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T extends DiscoverySelector> List<T> getSelectorsByType(Class<T> selectorType) {
            if (selectorType.isInstance(selector)) {
                return Collections.singletonList((T) selector);
            }
            return Collections.emptyList();
        }

        @Override
        public <T extends DiscoveryFilter<?>> List<T> getFiltersByType(Class<T> filterType) {
            return Collections.emptyList();
        }

        @Override
        public ConfigurationParameters getConfigurationParameters() {
            return new EmptyConfigurationParameters();
        }

        @Override
        public OutputDirectoryCreator getOutputDirectoryCreator() {
            return outputDirectoryCreator;
        }
    }

    static final class EmptyConfigurationParameters implements ConfigurationParameters {

        @Override
        public Optional<String> get(String key) {
            return Optional.empty();
        }

        @Override
        public Optional<Boolean> getBoolean(String key) {
            return Optional.empty();
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public Set<String> keySet() {
            return Collections.emptySet();
        }
    }

    static final class TempDirOutputDirectoryCreator implements OutputDirectoryCreator {

        private final Path rootDirectory;

        TempDirOutputDirectoryCreator(Path rootDirectory) {
            this.rootDirectory = rootDirectory;
        }

        @Override
        public Path getRootDirectory() {
            return rootDirectory;
        }

        @Override
        public Path createOutputDirectory(TestDescriptor descriptor) throws IOException {
            return Files.createTempDirectory(rootDirectory, "output");
        }
    }
}
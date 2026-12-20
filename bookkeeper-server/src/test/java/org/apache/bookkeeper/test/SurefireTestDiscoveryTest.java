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

package org.apache.bookkeeper.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Guards apache/bookkeeper#4984: every test class of this module that is meant to run on its own must
 * have a file name that Maven Surefire discovers with its default include patterns. Surefire scans the
 * test classes for file names matching one of {@code Test*}, {@code *Test}, {@code *Tests} or
 * {@code *TestCase}; a concrete test class with any other name is silently never executed by
 * {@code mvn test}, no matter which superclass it extends.
 *
 * <p>A test source is meant to run on its own when it declares a JUnit test method, the class is not
 * abstract (abstract bases are executed through their concrete subclasses) and no other test source
 * references it in code. This heuristic skips programmatically run fixtures like
 * {@link SleepingJupiterClusterFixture}, which is only executed through the JUnit Platform engine API by
 * {@link BookKeeperClusterTestCaseTimeoutTest}.
 */
public class SurefireTestDiscoveryTest {

    private static final Pattern TEST_ANNOTATION = Pattern.compile(
            "@(?:Test|ParameterizedTest|TestFactory|TestTemplate|RepeatedTest)\\b");
    // Match quoted literals too, so comment markers inside them cannot hide code.
    private static final Pattern NON_CODE = Pattern.compile(
            "//[^\\r\\n]*|/\\*(?s:.*?)\\*/|\"(?:\\\\.|[^\"\\\\])*+\"|'(?:\\\\.|[^'\\\\])*+'");
    private static final Pattern ABSTRACT_CLASS = Pattern.compile("\\babstract\\s+class\\b");

    @Test
    public void testEveryStandaloneTestClassMatchesSurefireDefaultIncludes() throws IOException {
        List<String> undiscovered = findUndiscoveredTests(findTestSourceRoot());
        assertTrue(undiscovered.isEmpty(),
                "These test classes never run under 'mvn test': their file names match none of Surefire's "
                        + "default include patterns (Test*, *Test, *Tests, *TestCase) and no other test source "
                        + "references them, so nothing executes them: " + undiscovered
                        + ". Rename them to match one of the patterns, see apache/bookkeeper#4984.");
    }

    @Test
    public void testOnlyCodeCountsForDiscovery(@TempDir Path root) throws IOException {
        Files.writeString(root.resolve("Example.java"),
                "class Example { @ParameterizedTest void run(int n) {} }");
        Files.writeString(root.resolve("Helper.java"),
                "/** @Test */ class Helper {} // Example");

        assertEquals(List.of("Example.java"), findUndiscoveredTests(root));
    }

    private static List<String> findUndiscoveredTests(Path testSourceRoot) throws IOException {
        Map<Path, String> sources = new LinkedHashMap<>();
        try (Stream<Path> walk = Files.walk(testSourceRoot)) {
            for (Path source : walk.collect(Collectors.toList())) {
                String fileName = source.getFileName().toString();
                if (fileName.endsWith(".java")) {
                    sources.put(source, NON_CODE.matcher(Files.readString(source)).replaceAll(" "));
                }
            }
        }

        List<String> undiscovered = new ArrayList<>();
        for (Map.Entry<Path, String> entry : sources.entrySet()) {
            Path source = entry.getKey();
            String content = entry.getValue();
            if (!TEST_ANNOTATION.matcher(content).find()) {
                continue;
            }
            if (ABSTRACT_CLASS.matcher(content).find()) {
                continue;
            }
            String fileName = source.getFileName().toString();
            if (matchesSurefireDefaultInclude(fileName)) {
                continue;
            }
            String simpleName = fileName.substring(0, fileName.length() - ".java".length());
            if (isReferencedByAnotherSource(sources, source, simpleName)) {
                continue;
            }
            undiscovered.add(testSourceRoot.relativize(source).toString());
        }

        return undiscovered;
    }

    private static boolean matchesSurefireDefaultInclude(String fileName) {
        return fileName.startsWith("Test")
                || fileName.endsWith("Test.java")
                || fileName.endsWith("Tests.java")
                || fileName.endsWith("TestCase.java");
    }

    private static boolean isReferencedByAnotherSource(Map<Path, String> sources, Path source, String simpleName) {
        Pattern reference = Pattern.compile("\\b" + Pattern.quote(simpleName) + "\\b");
        for (Map.Entry<Path, String> entry : sources.entrySet()) {
            if (!entry.getKey().equals(source) && reference.matcher(entry.getValue()).find()) {
                return true;
            }
        }
        return false;
    }

    private static Path findTestSourceRoot() {
        Path dir = Paths.get("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("src").resolve("test").resolve("java");
            if (Files.isDirectory(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException(
                "Could not locate the test source root from " + Paths.get("").toAbsolutePath());
    }
}

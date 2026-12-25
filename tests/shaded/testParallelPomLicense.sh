#!/usr/bin/env bash
#
# vim:et:ft=sh:sts=2:sw=2
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Run ./tests/shaded/testParallelPomLicense.sh from the root of a clean checkout.
# CI exercises the same goal during packaging. This standalone test repeats it
# because the race depends on timing. With plugin 1.6, the four modules failed
# in 11 of 20 attempts in one run. The rate varies between runs, and a full run
# can also pass by chance.

set -eu

cd "$(dirname "$0")/../.."
modules=(
    shaded/bookkeeper-server-shaded
    shaded/bookkeeper-server-tests-shaded
    shaded/distributedlog-core-shaded
    stream/clients/java/all
)
projects=$(IFS=,; echo "${modules[*]}")
files=()
repo="${MAVEN_REPO_LOCAL:-$HOME/.m2/repository}"
for module in "${modules[@]}"; do
    file="$module/dependency-reduced-pom.xml"
    if [[ -e "$file" ]]; then
        echo "Run in a clean checkout, $file already exists" >&2
        exit 1
    fi
    files+=("$file")
done
trap 'rm -f "${files[@]}"' EXIT

failures=0
for ((i=1; i<=20; i++)); do
    echo "testParallelPomLicense attempt $i"
    # Shade writes a new POM without the source POM's license comment.
    for module in "${modules[@]}"; do
        sed '/^<!--$/,/^-->$/d' "$module/pom.xml" > "$module/dependency-reduced-pom.xml"
    done
    if ! mvn -T 1C -B -nsu -Dmaven.repo.local="$repo" -Ddistributedlog \
        -pl "$projects" org.codehaus.mojo:license-maven-plugin:update-file-header@update-pom-license; then
        failures=$((failures+1))
        continue
    fi
    for file in "${files[@]}"; do
        if ! grep -q 'www.apache.org/licenses/LICENSE-2.0' "$file"; then
            echo "Missing Apache license in $file" >&2
            exit 1
        fi
    done
done
echo "testParallelPomLicense failures: $failures/20"
test "$failures" -eq 0

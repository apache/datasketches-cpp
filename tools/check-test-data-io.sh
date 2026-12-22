#!/usr/bin/env bash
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
#
# Fails if test code reads or writes binary test data without going through
# common/test/test_data_io.hpp, or if a sketch image is committed anywhere
# other than test_resources/.
#
# Cross-language snapshots belong in serialization_test_data/<lang>_generated_files/
# and historical fixtures in test_resources/. test_data_io.hpp is the only code
# that knows those locations; this check keeps it that way.
#
# Only tracked files are examined. Comment lines are ignored.
#
# Usage:  tools/check-test-data-io.sh

set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

HELPER=common/test/test_data_io.hpp
status=0

report() {
  echo "ERROR: $1"
  echo "$2" | sed 's/^/  /'
  echo
  status=1
}

test_sources=$(git ls-files '*/test/*.cpp' '*/test/*.hpp' | grep -v -x "$HELPER" || true)

# grep the test sources for a pattern, skipping lines that are // comments
scan() {
  [ -z "$test_sources" ] && return 0
  # shellcheck disable=SC2086
  grep -n -E "$1" $test_sources | grep -v -E '^[^:]+:[0-9]+:[[:space:]]*//' || true
}

hits=$(scan 'std::(i|o)?fstream|\bfopen[[:space:]]*\(|\bFILE[[:space:]]*\*')
[ -n "$hits" ] && report "test code opens files directly; use open_snapshot, read_snapshot_bytes, create_snapshot, open_test_resource or read_test_resource_bytes from $HELPER" "$hits"

hits=$(scan '_(java|cpp|go|rust)\.sk"|_generated_files|serialization_test_data|TEST_BINARY_INPUT_PATH')
[ -n "$hits" ] && report "test code builds a snapshot path itself; pass the case name without language suffix or extension to the functions in $HELPER" "$hits"

hits=$(git ls-files '*.sk' | grep -v '^test_resources/[^/]*$' || true)
[ -n "$hits" ] && report "committed sketch images must live directly in test_resources/" "$hits"

if [ "$status" -eq 0 ]; then
  echo "Test data I/O check passed."
fi
exit "$status"

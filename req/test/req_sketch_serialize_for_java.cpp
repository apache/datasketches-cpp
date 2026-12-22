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

#include <catch2/catch.hpp>
#include <req_sketch.hpp>
#include "test_data_io.hpp"

namespace datasketches {

TEST_CASE("req sketch float generate", "[serialize_for_java]") {
  const unsigned n_arr[] = {0, 1, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    req_sketch<float> sketch(12);
    for (unsigned i = 1; i <= n; ++i) sketch.update(i);
    auto os = create_snapshot("req_float_n" + std::to_string(n));
    sketch.serialize(os);
  }
}

TEST_CASE("req sketch float negative generate", "[serialize_for_java]") {
  const unsigned n_arr[] = {1, 10};
  for (const unsigned n: n_arr) {
    req_sketch<float> sketch(12);
    for (unsigned i = 1; i <= n; ++i) sketch.update(-static_cast<float>(i));
    auto os = create_snapshot("req_float_negative_n" + std::to_string(n));
    sketch.serialize(os);
  }
}

TEST_CASE("req sketch float mixed generate", "[serialize_for_java]") {
  const unsigned n_arr[] = {1, 10};
  for (const unsigned n: n_arr) {
    req_sketch<float> sketch(12);
    for (int i = -static_cast<int>(n); i <= static_cast<int>(n); ++i) sketch.update(static_cast<float>(i));
    auto os = create_snapshot("req_float_mixed_n" + std::to_string(n));
    sketch.serialize(os);
  }
}

} /* namespace datasketches */

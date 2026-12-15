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

#include <new>

#include <catch2/catch.hpp>
#include <theta_sketch.hpp>
#include "test_allocator.hpp"

namespace datasketches {

using update_theta_sketch_test_alloc = update_theta_sketch_alloc<test_allocator<uint64_t>>;

TEST_CASE("theta sketch: reset keeps the sketch valid when the allocation fails", "[theta_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  test_allocator_rejected = 0;
  {
    auto sketch = update_theta_sketch_test_alloc::builder(test_allocator<uint64_t>(0)).set_lg_k(10).build();
    const int n = 5000;
    for (int i = 0; i < n; ++i) sketch.update(i);
    const auto num_retained = sketch.get_num_retained();
    const double estimate = sketch.get_estimate();
    const long long bytes = test_allocator_total_bytes;
    REQUIRE(num_retained > 0);

    // reset() replaces the grown table with a small one; make that allocation fail
    test_allocator_max_bytes = 8;
    REQUIRE_THROWS_AS(sketch.reset(), std::bad_alloc);
    test_allocator_max_bytes = 0;
    REQUIRE(test_allocator_rejected == 1);

    // the sketch is unchanged and still usable
    REQUIRE(test_allocator_total_bytes == bytes);
    REQUIRE(sketch.get_num_retained() == num_retained);
    REQUIRE(sketch.get_estimate() == estimate);
    sketch.update(n);
    sketch.reset();
    REQUIRE(sketch.is_empty());
    REQUIRE(sketch.get_num_retained() == 0);
    sketch.update(1);
    REQUIRE(sketch.get_num_retained() == 1);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

} // namespace datasketches

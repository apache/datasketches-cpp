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
#include <theta_union.hpp>
#include <theta_intersection.hpp>
#include "test_allocator.hpp"
#include "allocation_failure_check.hpp"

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

TEST_CASE("theta sketch: update and trim when an allocation fails", "[theta_sketch]") {
  const auto rf = GENERATE(theta_constants::resize_factor::X1, theta_constants::resize_factor::X2, theta_constants::resize_factor::X8);
  const int n = 1000;
  check_allocation_failures(n + 1, true,
    [rf]() { return update_theta_sketch_test_alloc::builder(test_allocator<uint64_t>(0)).set_lg_k(5).set_resize_factor(rf).build(); },
    [&](update_theta_sketch_test_alloc& sketch, int i) { if (i < n) sketch.update(i); else sketch.trim(); },
    [](const update_theta_sketch_test_alloc& sketch) { return sketch.compact().serialize(); }
  );
}

TEST_CASE("theta set operations when an allocation fails", "[theta_sketch]") {
  std::vector<compact_theta_sketch_alloc<test_allocator<uint64_t>>> sketches;
  for (int i = 0; i < 6; ++i) {
    auto sketch = update_theta_sketch_test_alloc::builder(test_allocator<uint64_t>(0)).set_lg_k(7).build();
    const int n = i < 2 ? 100 : 500;
    for (int j = 0; j < n; ++j) sketch.update(j + i * 20);
    sketches.push_back(sketch.compact(i % 2 == 0));
  }
  const int num = static_cast<int>(sketches.size());

  SECTION("union") {
    using union_type = theta_union_alloc<test_allocator<uint64_t>>;
    check_allocation_failures(num, false,
      []() { return union_type::builder(test_allocator<uint64_t>(0)).set_lg_k(5).build(); },
      [&sketches](union_type& u, int i) { u.update(sketches[i]); },
      [](const union_type& u) { return u.get_result().serialize(); }
    );
  }

  SECTION("intersection") {
    using intersection_type = theta_intersection_alloc<test_allocator<uint64_t>>;
    check_allocation_failures(num, true,
      []() { return intersection_type(DEFAULT_SEED, test_allocator<uint64_t>(0)); },
      [&sketches](intersection_type& in, int i) { in.update(sketches[i]); },
      [](const intersection_type& in) {
        return in.has_result() ? in.get_result().serialize() : compact_theta_sketch_alloc<test_allocator<uint64_t>>::vector_bytes(test_allocator<uint8_t>(0));
      }
    );
  }
}

} // namespace datasketches

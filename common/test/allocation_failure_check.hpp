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

#ifndef ALLOCATION_FAILURE_CHECK_HPP_
#define ALLOCATION_FAILURE_CHECK_HPP_

#include <new>

#include <catch2/catch.hpp>

#include "test_allocator.hpp"

namespace datasketches {

/*
 * Applies num_steps steps to an object that uses test_allocator, and makes one allocation fail:
 * the first one in the first run, the second one in the next run, and so on.
 * The failed step is repeated, and the result must be the same as without a failure.
 * If must_be_unchanged is set, the failed step must also leave the object as it was before the step.
 *
 * make() returns a new object, step(object, i) applies one step,
 * and state(object) returns something that can be compared.
 */
template<typename Make, typename Step, typename State>
void check_allocation_failures(int num_steps, bool must_be_unchanged, Make make, Step step, State state) {
  auto state_after = [&](int num) {
    auto object = make();
    for (int i = 0; i < num; ++i) step(object, i);
    return state(object);
  };
  const auto expected = state_after(num_steps);
  const long long total_bytes = test_allocator_total_bytes;
  const long long net_allocations = test_allocator_net_allocations;
  bool failed = true;
  int num_failures = 0;
  while (failed) {
    failed = false;
    {
      auto object = make();
      test_allocator_countdown = num_failures + 1;
      for (int i = 0; i < num_steps; ++i) {
        try {
          step(object, i);
        } catch (const std::bad_alloc&) {
          failed = true;
          ++num_failures;
          CAPTURE(num_failures, i);
          const auto current = state(object); // must not throw
          if (must_be_unchanged) { REQUIRE(current == state_after(i)); }
          step(object, i);
        }
      }
      test_allocator_countdown = 0;
      CAPTURE(num_failures);
      REQUIRE(state(object) == expected);
    }
    REQUIRE(test_allocator_total_bytes == total_bytes);
    REQUIRE(test_allocator_net_allocations == net_allocations);
  }
  REQUIRE(num_failures > 0);
}

} /* namespace datasketches */

#endif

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

#include <algorithm>
#include <iostream>
#include <map>
#include <vector>

#include <catch2/catch.hpp>
#include <tuple_sketch.hpp>
#include <tuple_union.hpp>
#include <tuple_intersection.hpp>
#include <array_of_doubles_sketch.hpp>
#include <test_allocator.hpp>
#include "stream_count_check.hpp"
#include "allocation_failure_check.hpp"
#include <test_type.hpp>

namespace datasketches {

static const bool ALLOCATOR_TEST_DEBUG = false;

namespace {

struct test_type_replace_policy {
  test_type create() const { return test_type(0); }
  void update(test_type& summary, const test_type& update) const {
    if (ALLOCATOR_TEST_DEBUG) std::cerr << "policy::update lvalue begin" << std::endl;
    summary = update;
    if (ALLOCATOR_TEST_DEBUG) std::cerr << "policy::update lvalue end" << std::endl;
  }
  void update(test_type& summary, test_type&& update) const {
    if (ALLOCATOR_TEST_DEBUG) std::cerr << "policy::update rvalue begin" << std::endl;
    summary = std::move(update);
    if (ALLOCATOR_TEST_DEBUG) std::cerr << "policy::update rvalue end" << std::endl;
  }
};

} // namespace

using update_tuple_sketch_test =
    update_tuple_sketch<test_type, test_type, test_type_replace_policy, test_allocator<test_type>>;
using compact_tuple_sketch_test =
    compact_tuple_sketch<test_type, test_allocator<test_type>>;

TEST_CASE("tuple sketch with test allocator: estimation mode", "[tuple_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    auto update_sketch = update_tuple_sketch_test::builder(test_type_replace_policy(), test_allocator<test_type>(0)).build();
    for (int i = 0; i < 10000; ++i) update_sketch.update(i, 1);
    for (int i = 0; i < 10000; ++i) update_sketch.update(i, 2);
    REQUIRE(!update_sketch.is_empty());
    REQUIRE(update_sketch.is_estimation_mode());
    unsigned count = 0;
    for (const auto& entry: update_sketch) {
      REQUIRE(entry.second.get_value() == 2);
      ++count;
    }
    REQUIRE(count == update_sketch.get_num_retained());

    update_sketch.trim();
    REQUIRE(update_sketch.get_num_retained() == (1U << update_sketch.get_lg_k()));

    auto compact_sketch = update_sketch.compact();
    REQUIRE(!compact_sketch.is_empty());
    REQUIRE(compact_sketch.is_estimation_mode());
    count = 0;
    for (const auto& entry: compact_sketch) {
      REQUIRE(entry.second.get_value() == 2);
      ++count;
    }
    REQUIRE(count == update_sketch.get_num_retained());

    auto bytes = compact_sketch.serialize(0, test_type_serde());
    auto deserialized_sketch = compact_tuple_sketch_test::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED, test_type_serde(), test_allocator<test_type>(0));
    REQUIRE(deserialized_sketch.get_estimate() == compact_sketch.get_estimate());

    // update sketch copy
    if (ALLOCATOR_TEST_DEBUG) std::cout << update_sketch.to_string();
    update_tuple_sketch_test update_sketch_copy(update_sketch);
    update_sketch_copy = update_sketch;
    // update sketch move
    update_tuple_sketch_test update_sketch_moved(std::move(update_sketch_copy));
    update_sketch_moved = std::move(update_sketch);

    // compact sketch copy
    compact_tuple_sketch_test compact_sketch_copy(compact_sketch);
    compact_sketch_copy = compact_sketch;
    // compact sketch move
    compact_tuple_sketch_test compact_sketch_moved(std::move(compact_sketch_copy));
    compact_sketch_moved = std::move(compact_sketch);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}


TEST_CASE("tuple sketch: stream reader allocates as the data arrives", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<double>::builder().build();
  for (int i = 0; i < 10000; ++i) update_sketch.update(i, 1.0);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  update_sketch.compact().serialize(s);
  using compact_test_sketch = compact_tuple_sketch<double, test_allocator<double>>;
  check_stream_counts(s.str(), [](std::istream& is) {
    compact_test_sketch::deserialize(is, DEFAULT_SEED, serde<double>(), test_allocator<double>(0));
  });
}

TEST_CASE("array tuple sketch: stream reader allocates as the data arrives", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder(default_array_of_doubles_update_policy(2)).build();
  for (int i = 0; i < 10000; ++i) update_sketch.update(i, std::vector<double>{1.0, 2.0});
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  update_sketch.compact().serialize(s);
  using compact_test_sketch = compact_array_tuple_sketch<array<double, test_allocator<double>>>;
  check_stream_counts(s.str(), [](std::istream& is) {
    compact_test_sketch::deserialize(is, DEFAULT_SEED, test_allocator<double>(0));
  });
}

// the summaries allocate memory, so copying an entry can fail
using test_array = array<double, test_allocator<double>>;
using test_array_policy = default_array_tuple_update_policy<test_array>;
using update_array_test_sketch = update_array_tuple_sketch<test_array, test_array_policy, test_allocator<test_array>>;

struct test_array_sum_policy {
  void operator()(test_array& summary, const test_array& other) const {
    for (uint8_t i = 0; i < summary.size(); ++i) summary[i] += other[i];
  }
};

struct test_array_max_policy {
  void operator()(test_array& summary, const test_array& other) const {
    for (uint8_t i = 0; i < summary.size(); ++i) summary[i] = std::max(summary[i], other[i]);
  }
};

// theta, the empty flag, and the first value for each key
template<typename Sketch>
static std::map<uint64_t, double> get_state(const Sketch& sketch) {
  std::map<uint64_t, double> state;
  state[0] = sketch.is_empty() ? 1 : 0;
  state[1] = sketch.get_theta();
  for (const auto& entry: sketch) state[entry.first] = entry.second[0];
  state[2] = sketch.get_num_retained();
  return state;
}

static update_array_test_sketch make_array_sketch(uint8_t lg_k) {
  return update_array_test_sketch::builder(test_array_policy(2, test_allocator<double>(0)), test_allocator<test_array>(0))
      .set_lg_k(lg_k).build();
}

TEST_CASE("tuple sketch: update and trim when an allocation fails", "[tuple_sketch]") {
  const std::vector<double> values {1, 2};
  const int n = 150;
  check_allocation_failures(n + 1, true,
    []() { return make_array_sketch(5); },
    [&](update_array_test_sketch& sketch, int i) { if (i < n) sketch.update(i, values); else sketch.trim(); },
    [](const update_array_test_sketch& sketch) { return get_state(sketch); }
  );
}

TEST_CASE("tuple set operations when an allocation fails", "[tuple_sketch]") {
  const std::vector<double> values {1, 2};
  std::vector<compact_array_tuple_sketch<test_array, test_allocator<test_array>>> sketches;
  for (int i = 0; i < 4; ++i) {
    auto sketch = make_array_sketch(6);
    const int n = i == 0 ? 50 : 150;
    for (int j = 0; j < n; ++j) sketch.update(j + i * 10, values);
    sketches.push_back(sketch.compact(i % 2 == 0));
  }
  const int num = static_cast<int>(sketches.size());

  SECTION("union") {
    // repeating an update that was partly merged does not change a maximum
    using union_type = tuple_union<test_array, test_array_max_policy, test_allocator<test_array>>;
    check_allocation_failures(num, false,
      []() { return union_type::builder(test_array_max_policy(), test_allocator<test_array>(0)).set_lg_k(5).build(); },
      [&sketches](union_type& u, int i) { u.update(sketches[i]); },
      [](const union_type& u) { return get_state(u.get_result()); }
    );
  }

  SECTION("intersection") {
    using intersection_type = tuple_intersection<test_array, test_array_sum_policy, test_allocator<test_array>>;
    check_allocation_failures(num, true,
      []() { return intersection_type(DEFAULT_SEED, test_array_sum_policy(), test_allocator<test_array>(0)); },
      [&sketches](intersection_type& in, int i) { in.update(sketches[i]); },
      [](const intersection_type& in) { return in.has_result() ? get_state(in.get_result()) : std::map<uint64_t, double>(); }
    );
  }
}

} /* namespace datasketches */

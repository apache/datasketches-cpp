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
#include <vector>
#include <cstring>
#include <sstream>
#include <fstream>
#include <memory>
#include <type_traits>

#include "count_min.hpp"
#include "common_defs.hpp"
#include "test_allocator.hpp"
#include "stream_count_check.hpp"

namespace datasketches {

using count_min_sketch_test_alloc = count_min_sketch<uint64_t, test_allocator<uint64_t>>;
using alloc = test_allocator<uint64_t>;

TEST_CASE("CountMin sketch test allocator: serialize-deserialize empty", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint8_t n_hashes = 1;
    uint32_t n_buckets = 5;
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    count_min_sketch_test_alloc c(n_hashes, n_buckets, DEFAULT_SEED, alloc(0));
    c.serialize(s);
    count_min_sketch_test_alloc d = count_min_sketch_test_alloc::deserialize(s, DEFAULT_SEED, alloc(0)) ;
    REQUIRE(c.get_num_hashes() == d.get_num_hashes());
    REQUIRE(c.get_num_buckets() == d.get_num_buckets());
    REQUIRE(c.get_seed() == d.get_seed());
    uint64_t zero = 0;
    REQUIRE(c.get_estimate(zero) == d.get_estimate(zero));
    REQUIRE(c.get_total_weight() == d.get_total_weight());

    // Check that all entries are equal and 0
    for (auto di: d) {
      REQUIRE(di == 0);
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("CountMin sketch test allocator: serialize-deserialize non-empty", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint8_t n_hashes = 3;
    uint32_t n_buckets = 1024;
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    count_min_sketch_test_alloc c(n_hashes, n_buckets, DEFAULT_SEED, alloc(0));
    for (uint64_t i = 0; i < 10; ++i) c.update(i, 10 * i * i);
    c.serialize(s);
    count_min_sketch_test_alloc d = count_min_sketch_test_alloc::deserialize(s, DEFAULT_SEED, alloc(0));
    REQUIRE(c.get_num_hashes() == d.get_num_hashes());
    REQUIRE(c.get_num_buckets() == d.get_num_buckets());
    REQUIRE(c.get_seed() == d.get_seed());
    REQUIRE(c.get_total_weight() == d.get_total_weight());
    for (uint64_t i = 0; i < 10; ++i) {
      REQUIRE(c.get_estimate(i) == d.get_estimate(i));
    }

    auto c_it = c.begin();
    auto d_it = d.begin();
    while (c_it != c.end()) {
      REQUIRE(*c_it == *d_it);
      ++c_it;
      ++d_it;
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("CountMin sketch test allocator: bytes serialize-deserialize empty", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint8_t n_hashes = 3;
    uint32_t n_buckets = 32;
    count_min_sketch_test_alloc c(n_hashes, n_buckets, DEFAULT_SEED, alloc(0));
    auto bytes = c.serialize();

    REQUIRE_THROWS_AS(count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED-1, alloc(0)), std::invalid_argument);
    auto d = count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED, alloc(0));
    REQUIRE(c.get_num_hashes() == d.get_num_hashes());
    REQUIRE(c.get_num_buckets() == d.get_num_buckets());
    REQUIRE(c.get_seed() == d.get_seed());
    uint64_t zero = 0;
    REQUIRE(c.get_estimate(zero) == d.get_estimate(zero));
    REQUIRE(c.get_total_weight() == d.get_total_weight());

    // Check that all entries are equal and 0
    for (auto di: d) {
      REQUIRE(di == 0);
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("CountMin sketch test allocator: bytes serialize-deserialize non-empty", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint8_t n_hashes = 5;
    uint32_t n_buckets = 64;
    count_min_sketch_test_alloc c(n_hashes, n_buckets, DEFAULT_SEED, alloc(0));
    for (uint64_t i = 0; i < 10; ++i) c.update(i, 10 * i * i);

    auto bytes = c.serialize();
    REQUIRE_THROWS_AS(count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED-1, alloc(0)), std::invalid_argument);
    auto d = count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED, alloc(0));

    REQUIRE(c.get_num_hashes() == d.get_num_hashes());
    REQUIRE(c.get_num_buckets() == d.get_num_buckets());
    REQUIRE(c.get_seed() == d.get_seed());
    REQUIRE(c.get_total_weight() == d.get_total_weight());

    // Check that all entries are equal
    auto c_it = c.begin();
    auto d_it = d.begin();
    while (c_it != c.end()) {
      REQUIRE(*c_it == *d_it);
      ++c_it;
      ++d_it;
    }

    // Check that the estimates agree
    for (uint64_t i = 0; i < 10; ++i) {
      REQUIRE(c.get_estimate(i) == d.get_estimate(i));
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("CountMin sketch test allocator: hash seeds use the sketch's allocator", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    const uint8_t n_hashes = 5;
    const uint32_t n_buckets = 100;
    const long long sketch_bytes = n_hashes * n_buckets * sizeof(uint64_t) + n_hashes * sizeof(uint64_t);
    count_min_sketch_test_alloc c(n_hashes, n_buckets, DEFAULT_SEED, alloc(0));
    // an empty sketch holds only the hash seeds; the first update allocates the counters
    REQUIRE(test_allocator_total_bytes == static_cast<long long>(n_hashes * sizeof(uint64_t)));
    c.update(uint64_t(1));
    // the counters and the hash seeds, all through the sketch's allocator
    REQUIRE(test_allocator_total_bytes == sketch_bytes);
    count_min_sketch_test_alloc copy(c);
    REQUIRE(test_allocator_total_bytes == 2 * sketch_bytes);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("CountMin sketch: a table the image does not hold is not allocated", "[cm_sketch_alloc]") {
  count_min_sketch_test_alloc c(3, 64, DEFAULT_SEED, alloc(0));
  for (uint64_t i = 0; i < 10; ++i) c.update(i);
  auto bytes = c.serialize();
  // 3 rows of 300 million buckets is below the limit of 2^30 counters, and about 7 GB
  const uint32_t num_buckets = 300000000;
  std::memcpy(bytes.data() + 8, &num_buckets, sizeof(num_buckets));
  test_allocator_limit limit(64LL << 20);

  SECTION("from bytes") {
    REQUIRE_THROWS_AS(count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED, alloc(0)),
        std::out_of_range);
  }
  SECTION("from a stream") {
    std::istringstream is(std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size()), std::ios::binary);
    REQUIRE_THROWS_AS(count_min_sketch_test_alloc::deserialize(is, DEFAULT_SEED, alloc(0)), std::runtime_error);
  }
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("CountMin sketch: stream reader allocates as the data arrives", "[cm_sketch_alloc]") {
  count_min_sketch_test_alloc c(3, 64, DEFAULT_SEED, alloc(0));
  for (uint64_t i = 0; i < 10; ++i) c.update(i);
  std::stringstream ss;
  c.serialize(ss);
  check_stream_counts(ss.str(), [](std::istream& is) {
    count_min_sketch_test_alloc::deserialize(is, DEFAULT_SEED, alloc(0));
  });
}

TEST_CASE("CountMin sketch test allocator: an empty sketch allocates no table", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  {
    // the largest table the parameters allow: 127 rows, just under 2^30 cells (8 GB)
    const uint8_t num_hashes = 127;
    const uint32_t num_buckets = ((1 << 30) - 1) / num_hashes;
    count_min_sketch_test_alloc sketch(num_hashes, num_buckets, DEFAULT_SEED, alloc(0));
    REQUIRE(test_allocator_total_bytes < (1 << 20));
    REQUIRE(sketch.begin() == sketch.end());
    REQUIRE(sketch.get_estimate(uint64_t(1)) == 0);
    REQUIRE(sketch.get_upper_bound(uint64_t(1)) == 0);
    REQUIRE(sketch.get_lower_bound(uint64_t(1)) == 0);

    // an empty image declares the table and carries none: reading it allocates none
    const auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == 16);
    auto from_bytes = count_min_sketch_test_alloc::deserialize(bytes.data(), bytes.size(), DEFAULT_SEED, alloc(0));
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    auto from_stream = count_min_sketch_test_alloc::deserialize(s, DEFAULT_SEED, alloc(0));
    REQUIRE(test_allocator_total_bytes < (1 << 20));
    for (const auto* read: {&from_bytes, &from_stream}) {
      REQUIRE(read->is_empty());
      REQUIRE(read->get_num_buckets() == num_buckets);
      REQUIRE(read->get_estimate(uint64_t(1)) == 0);
      REQUIRE(read->serialize() == bytes);
    }
    REQUIRE(test_allocator_total_bytes < (1 << 20));
  }
  REQUIRE(test_allocator_total_bytes == 0);
}

TEST_CASE("CountMin sketch test allocator: an empty sketch read back behaves as a new one", "[cm_sketch_alloc]") {
  test_allocator_total_bytes = 0;
  {
    const uint8_t num_hashes = 3;
    const uint32_t num_buckets = 64;
    const size_t table_bytes = num_hashes * num_buckets * sizeof(uint64_t);
    count_min_sketch_test_alloc empty(num_hashes, num_buckets, DEFAULT_SEED, alloc(0));
    const auto empty_bytes = empty.serialize();
    auto read = [&empty_bytes]() {
      return count_min_sketch_test_alloc::deserialize(empty_bytes.data(), empty_bytes.size(), DEFAULT_SEED, alloc(0));
    };
    count_min_sketch_test_alloc full(num_hashes, num_buckets, DEFAULT_SEED, alloc(0));
    for (uint64_t i = 0; i < 100; ++i) full.update(i, i + 1);
    const auto full_bytes = full.serialize();
    auto check_same = [&full_bytes, &full](const count_min_sketch_test_alloc& sketch) {
      REQUIRE(sketch.serialize() == full_bytes);
      for (uint64_t i = 0; i < 200; ++i) REQUIRE(sketch.get_estimate(i) == full.get_estimate(i));
    };

    // updates allocate the table
    auto updated = read();
    for (uint64_t i = 0; i < 100; ++i) updated.update(i, i + 1);
    check_same(updated);
    REQUIRE(std::distance(updated.begin(), updated.end()) == num_hashes * num_buckets);

    // a non-empty sketch merged into an empty one
    auto merged_into_empty = read();
    const long long before = test_allocator_total_bytes;
    merged_into_empty.merge(full);
    REQUIRE(test_allocator_total_bytes - before == static_cast<long long>(table_bytes));
    check_same(merged_into_empty);

    // an empty sketch merged into a non-empty one, and into an empty one
    auto target = full;
    target.merge(read());
    check_same(target);
    auto both_empty = read();
    const long long before_empty = test_allocator_total_bytes;
    both_empty.merge(read());
    REQUIRE(test_allocator_total_bytes == before_empty);
    REQUIRE(both_empty.is_empty());
    REQUIRE(both_empty.serialize() == empty_bytes);
    REQUIRE(both_empty.begin() == both_empty.end());
  }
  REQUIRE(test_allocator_total_bytes == 0);
}

namespace {

// counts the bytes it holds in its own counter, and is replaced by the source's allocator in a container copy assignment
template<typename T>
struct propagating_allocator {
  using value_type = T;
  using propagate_on_container_copy_assignment = std::true_type;
  explicit propagating_allocator(long long* bytes): bytes_(bytes) {}
  template<typename U> propagating_allocator(const propagating_allocator<U>& other): bytes_(other.bytes_) {}
  T* allocate(size_t n) {
    T* p = std::allocator<T>().allocate(n);
    *bytes_ += static_cast<long long>(n * sizeof(T));
    return p;
  }
  void deallocate(T* p, size_t n) {
    *bytes_ -= static_cast<long long>(n * sizeof(T));
    std::allocator<T>().deallocate(p, n);
  }
  template<typename U> bool operator==(const propagating_allocator<U>& other) const { return bytes_ == other.bytes_; }
  template<typename U> bool operator!=(const propagating_allocator<U>& other) const { return bytes_ != other.bytes_; }
  long long* bytes_;
};

} // namespace

TEST_CASE("CountMin sketch: merge into an empty sketch keeps its own allocator", "[cm_sketch_alloc]") {
  using sketch_type = count_min_sketch<uint64_t, propagating_allocator<uint64_t>>;
  long long target_bytes = 0;
  long long source_bytes = 0;
  {
    sketch_type target(3, 64, DEFAULT_SEED, propagating_allocator<uint64_t>(&target_bytes));
    sketch_type source(3, 64, DEFAULT_SEED, propagating_allocator<uint64_t>(&source_bytes));
    source.update(uint64_t(1), 5);
    const long long target_before = target_bytes;
    const long long source_before = source_bytes;
    target.merge(source);
    REQUIRE(target.get_estimate(uint64_t(1)) == 5);
    REQUIRE(target_bytes - target_before == static_cast<long long>(3 * 64 * sizeof(uint64_t)));
    REQUIRE(source_bytes == source_before);
  }
  REQUIRE(target_bytes == 0);
  REQUIRE(source_bytes == 0);
}

} // namespace datasketches

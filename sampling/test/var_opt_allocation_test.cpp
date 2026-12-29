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

#include <var_opt_sketch.hpp>
#include <var_opt_union.hpp>
#include <test_type.hpp>
#include <test_allocator.hpp>
#include "stream_count_check.hpp"

#include <catch2/catch.hpp>

#include <sstream>

namespace datasketches {

using var_opt_test_sketch = var_opt_sketch<test_type, test_allocator<test_type>>;
using var_opt_test_union = var_opt_union<test_type, test_allocator<test_type>>;
using alloc = test_allocator<test_type>;

TEST_CASE("varopt allocation test", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    var_opt_test_sketch sk1(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < 100; ++i) sk1.update(i);
    auto bytes1 = sk1.serialize(0, test_type_serde());
    auto sk2 = var_opt_test_sketch::deserialize(bytes1.data(), bytes1.size(), test_type_serde(), 0);

    std::stringstream ss;
    sk1.serialize(ss, test_type_serde());
    auto sk3 = var_opt_test_sketch::deserialize(ss, test_type_serde(), alloc(0));

    var_opt_test_union u1(10, 0);
    u1.update(sk1);
    u1.update(sk2);
    u1.update(sk3);

    auto bytes2 = u1.serialize(0, test_type_serde());
    auto u2 = var_opt_test_union::deserialize(bytes2.data(), bytes2.size(), test_type_serde(), 0);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE( "varopt union: move", "[var_opt_union][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint32_t n = 20;
    uint32_t k = 5;
    var_opt_test_union u(k, 0);
    var_opt_test_sketch sk1(k, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    var_opt_test_sketch sk2(k, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);

    // move updates
    for (int i = 0; i < (int) n; ++i) {
      sk1.update(i);
      sk2.update(-i);
    }
    REQUIRE(sk1.get_n() == n);
    REQUIRE(sk2.get_n() == n);

    // move unions
    u.update(std::move(sk2));
    u.update(std::move(sk1));
    REQUIRE(u.get_result().get_n() == 2 * n);

    // move constructor
    var_opt_test_union u2(std::move(u));
    REQUIRE(u2.get_result().get_n() == 2 * n);

    // move assignment
    var_opt_test_union u3(k, 0);
    u3 = std::move(u2);
    REQUIRE(u3.get_result().get_n() == 2 * n);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}


TEST_CASE("varopt: stream reader allocates as the data arrives", "[var_opt_sketch]") {
  for (int n: {5, 100}) { // warmup and full
    CAPTURE(n);
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < n; ++i) sketch.update(i, 1.0 + i);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s, test_type_serde());
    check_stream_counts(s.str(), [](std::istream& is) { var_opt_test_sketch::deserialize(is, test_type_serde(), alloc(0)); });
    var_opt_test_union u(10, 0);
    u.update(sketch);
    std::stringstream su(std::ios::in | std::ios::out | std::ios::binary);
    u.serialize(su, test_type_serde());
    check_stream_counts(su.str(), [](std::istream& is) { var_opt_test_union::deserialize(is, test_type_serde(), alloc(0)); });
  }
  // a consistent warmup header with h = n = 2^24 and no weights or items in the stream
  var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
  for (int i = 0; i < 5; ++i) sketch.update(i, 1.0 + i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s, test_type_serde());
  std::string image = s.str().substr(0, 24);
  const uint32_t k = 1 << 30;
  const uint64_t n = 1 << 24;
  const uint32_t h = 1 << 24;
  std::memcpy(&image[4], &k, sizeof(k));
  std::memcpy(&image[8], &n, sizeof(n));
  std::memcpy(&image[16], &h, sizeof(h));
  test_allocator_limit limit(64LL << 20);
  std::istringstream is(image, std::ios::in | std::ios::binary);
  REQUIRE_THROWS(var_opt_test_sketch::deserialize(is, test_type_serde(), alloc(0)));
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("varopt: bytes reader allocates no more than the image holds", "[var_opt_sketch]") {
  for (int n: {5, 100}) { // warmup and full
    CAPTURE(n);
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < n; ++i) sketch.update(i, 1.0 + i);
    const auto sketch_bytes = sketch.serialize(0, test_type_serde());
    check_byte_counts(std::vector<uint8_t>(sketch_bytes.begin(), sketch_bytes.end()), [](const uint8_t* data, size_t size) {
      var_opt_test_sketch::deserialize(data, size, test_type_serde(), alloc(0));
    });
    var_opt_test_union u(10, 0);
    u.update(sketch);
    const auto union_bytes = u.serialize(0, test_type_serde());
    check_byte_counts(std::vector<uint8_t>(union_bytes.begin(), union_bytes.end()), [](const uint8_t* data, size_t size) {
      var_opt_test_union::deserialize(data, size, test_type_serde(), alloc(0));
    });
  }
  // a consistent full-mode header with h + r = k = 2^28 + h, and the original items only
  var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
  for (int i = 0; i < 100; ++i) sketch.update(i, 1.0 + i);
  auto bytes = sketch.serialize(0, test_type_serde());
  uint32_t h;
  std::memcpy(&h, &bytes[16], sizeof(h));
  const uint32_t r = 1 << 28;
  const uint32_t k = h + r;
  const uint64_t n = uint64_t(1) << 40; // full mode needs n > k
  std::memcpy(&bytes[4], &k, sizeof(k));
  std::memcpy(&bytes[8], &n, sizeof(n));
  std::memcpy(&bytes[20], &r, sizeof(r));
  test_allocator_limit limit(64LL << 20);
  REQUIRE_THROWS_AS(var_opt_test_sketch::deserialize(bytes.data(), bytes.size(), test_type_serde(), alloc(0)),
      std::out_of_range);
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("varopt union: the marks of a gadget that fails to deserialize are freed with their size",
    "[var_opt_union]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    // a union of 5 items with k = 10 holds a gadget in warmup mode, with marks
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < 5; ++i) sketch.update(i, 1.0 + i);
    var_opt_test_union u(10, 0);
    u.update(sketch);
    auto bytes = u.serialize(0, test_type_serde());
    // cut the last item short: the marks are allocated before the items fail to read
    bytes.resize(bytes.size() - 1);
    REQUIRE_THROWS(var_opt_test_union::deserialize(bytes.data(), bytes.size(), test_type_serde(), alloc(0)));
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("varopt: reset after deserialize", "[var_opt_sketch][var_opt_union]") {
  // the arrays of a small deserialized sketch can be smaller than those of a new one
  for (int n: {1, 5, 20, 200}) {
    CAPTURE(n);
    test_allocator_total_bytes = 0;
    test_allocator_net_allocations = 0;
    {
      var_opt_test_sketch sketch(100, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
      for (int i = 0; i < n; ++i) sketch.update(i, 1.0 + i);
      const auto sketch_bytes = sketch.serialize(0, test_type_serde());
      auto sketch2 = var_opt_test_sketch::deserialize(sketch_bytes.data(), sketch_bytes.size(), test_type_serde(), 0);
      sketch2.reset();
      REQUIRE(sketch2.is_empty());
      for (int i = 0; i < 300; ++i) sketch2.update(i, 1.0);
      REQUIRE(sketch2.get_n() == 300);
      REQUIRE(sketch2.get_num_samples() == 100);

      var_opt_test_union u(100, 0);
      u.update(sketch);
      const auto union_bytes = u.serialize(0, test_type_serde());
      auto u2 = var_opt_test_union::deserialize(union_bytes.data(), union_bytes.size(), test_type_serde(), 0);
      u2.reset();
      REQUIRE(u2.get_result().is_empty());
      u2.update(sketch2);
      REQUIRE(u2.get_result().get_n() == 300);
      REQUIRE(u2.get_result().get_num_samples() == 100);
    }
    REQUIRE(test_allocator_total_bytes == 0);
    REQUIRE(test_allocator_net_allocations == 0);
  }
}

namespace {

struct vo_alloc_control {
  long count;
  long fail_at;
  vo_alloc_control(): count(0), fail_at(-1) {}
  void arm(long at) { count = 0; fail_at = at; }
  void disarm() { fail_at = -1; }
};

template<typename T>
struct vo_failing_allocator: test_allocator<T> {
  vo_alloc_control* control;
  template<typename U> struct rebind { typedef vo_failing_allocator<U> other; };
  explicit vo_failing_allocator(vo_alloc_control& c): test_allocator<T>(0), control(&c) {}
  template<typename U>
  vo_failing_allocator(const vo_failing_allocator<U>& other): test_allocator<T>(0), control(other.control) {}
  T* allocate(std::size_t n, const T* hint = nullptr) {
    if (control->fail_at >= 0 && control->count++ == control->fail_at) throw std::bad_alloc();
    return test_allocator<T>::allocate(n, hint);
  }
};

template<typename T, typename U>
bool operator==(const vo_failing_allocator<T>& a, const vo_failing_allocator<U>& b) { return a.control == b.control; }
template<typename T, typename U>
bool operator!=(const vo_failing_allocator<T>& a, const vo_failing_allocator<U>& b) { return !(a == b); }

long vo_moves_allowed = -1;
long vo_move_live = 0;
long vo_move_invalid_dtors = 0;

struct vo_throwing_move_item {
  static const uint32_t MAGIC = 0x5A5A5A5Au;
  uint32_t magic;
  int* value;

  explicit vo_throwing_move_item(int v): magic(MAGIC), value(test_allocator<int>(0).allocate(1)) {
    *value = v;
    ++vo_move_live;
  }
  vo_throwing_move_item(const vo_throwing_move_item& other): magic(MAGIC), value(test_allocator<int>(0).allocate(1)) {
    *value = *other.value;
    ++vo_move_live;
  }
  vo_throwing_move_item(vo_throwing_move_item&& other): magic(0), value(nullptr) {
    if (vo_moves_allowed == 0) throw std::runtime_error("move failed");
    if (vo_moves_allowed > 0) --vo_moves_allowed;
    value = other.value;
    other.value = nullptr;
    magic = MAGIC;
    ++vo_move_live;
  }
  vo_throwing_move_item& operator=(const vo_throwing_move_item& other) {
    if (this != &other) {
      if (value == nullptr) value = test_allocator<int>(0).allocate(1);
      *value = *other.value;
    }
    return *this;
  }
  vo_throwing_move_item& operator=(vo_throwing_move_item&& other) {
    if (this != &other) {
      if (vo_moves_allowed == 0) throw std::runtime_error("move assign failed");
      if (vo_moves_allowed > 0) --vo_moves_allowed;
      std::swap(value, other.value);
    }
    return *this;
  }
  ~vo_throwing_move_item() {
    if (magic != MAGIC) ++vo_move_invalid_dtors;
    magic = 0;
    if (value != nullptr) {
      test_allocator<int>(0).deallocate(value, 1);
      value = nullptr;
    }
    --vo_move_live;
  }
};

using vo_failing_sketch = var_opt_sketch<std::string, vo_failing_allocator<std::string>>;
using vo_failing_union = var_opt_union<std::string, vo_failing_allocator<std::string>>;
using vo_throwing_sketch = var_opt_sketch<vo_throwing_move_item, test_allocator<vo_throwing_move_item>>;

} // namespace

TEST_CASE("varopt allocation: failure in allocate_data_arrays", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    vo_alloc_control control;
    const vo_failing_allocator<std::string> fa(control);

    // Sketch allocates data_ and weights_ (2 allocations)
    bool completed = false;
    for (long fail_at = 0; !completed; ++fail_at) {
      CAPTURE(fail_at);
      control.arm(fail_at);
      try {
        vo_failing_sketch sk(64, resize_factor::X2, fa);
        completed = true;
        REQUIRE(fail_at == 2);
      } catch (const std::bad_alloc&) {}
      control.disarm();
    }

    // Union gadget allocates data_, weights_, and marks_ (3 allocations)
    completed = false;
    for (long fail_at = 0; !completed; ++fail_at) {
      CAPTURE(fail_at);
      control.arm(fail_at);
      try {
        vo_failing_union u(64, fa);
        completed = true;
        REQUIRE(fail_at == 3);
      } catch (const std::bad_alloc&) {}
      control.disarm();
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("varopt allocation: failure in reset keeps sketch unchanged and usable", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    vo_alloc_control control;
    const vo_failing_allocator<std::string> fa(control);
    const int counts[] = {25, 100}; // warmup grown (>16) and full mode (>k)
    for (size_t ci = 0; ci < 2; ++ci) {
      const int n = counts[ci];
      bool completed = false;
      for (long fail_at = 0; !completed; ++fail_at) {
        CAPTURE(n, fail_at);
        vo_failing_sketch sk(64, resize_factor::X2, fa);
        for (int i = 0; i < n; ++i) sk.update(std::string(32, 'a') + std::to_string(i), 1.0 + i);
        const uint64_t n_before = sk.get_n();
        const uint32_t samples_before = sk.get_num_samples();
        const auto bytes_before = sk.serialize();

        control.arm(fail_at);
        try {
          sk.reset();
          completed = true;
          REQUIRE(fail_at == 2);
          REQUIRE(sk.is_empty());
        } catch (const std::bad_alloc&) {
          control.disarm();
          REQUIRE(sk.get_n() == n_before);
          REQUIRE(sk.get_num_samples() == samples_before);
          REQUIRE(sk.serialize() == bytes_before);
          // Sketch remains usable and can still be updated and reset
          sk.update(std::string(32, 'b'), 2.0);
          REQUIRE(sk.get_n() == n_before + 1);
          sk.reset();
          REQUIRE(sk.is_empty());
        }
        control.disarm();
      }
    }

    // Union gadget reset (rf=X8, k=256 starts at 32 and grows to 257 -> 3 allocations: data_, weights_, marks_)
    bool completed = false;
    for (long fail_at = 0; !completed; ++fail_at) {
      CAPTURE(fail_at);
      vo_failing_union u(256, fa);
      vo_failing_sketch sk(256, resize_factor::X2, fa);
      for (int i = 0; i < 300; ++i) sk.update(std::string(32, 'c') + std::to_string(i), 1.0 + i);
      u.update(sk);
      const uint64_t n_before = u.get_result().get_n();

      control.arm(fail_at);
      try {
        u.reset();
        control.disarm();
        completed = true;
        REQUIRE(fail_at == 3);
        REQUIRE(u.get_result().is_empty());
      } catch (const std::bad_alloc&) {
        control.disarm();
        REQUIRE(u.get_result().get_n() == n_before);
        u.reset();
        REQUIRE(u.get_result().is_empty());
      }
      control.disarm();
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("varopt allocation: failure in grow_data_arrays", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    vo_alloc_control control;
    const vo_failing_allocator<std::string> fa(control);

    // Sketch warmup growth (initial alloc = 16, 17th item triggers grow_data_arrays)
    bool completed = false;
    for (long fail_at = 0; !completed; ++fail_at) {
      CAPTURE(fail_at);
      vo_failing_sketch sk(64, resize_factor::X2, fa);
      for (int i = 0; i < 16; ++i) sk.update(std::string(32, 'a') + std::to_string(i), 1.0);
      const uint64_t n_before = sk.get_n();
      const auto bytes_before = sk.serialize();

      control.arm(fail_at);
      try {
        sk.update(std::string(32, 'z'), 1.0);
        completed = true;
        REQUIRE(fail_at == 2);
        REQUIRE(sk.get_n() == n_before + 1);
      } catch (const std::bad_alloc&) {
        control.disarm();
        REQUIRE(sk.get_n() == n_before);
        REQUIRE(sk.get_num_samples() == 16);
        REQUIRE(sk.serialize() == bytes_before);
        sk.update(std::string(32, 'z'), 1.0);
        REQUIRE(sk.get_n() == n_before + 1);
      }
      control.disarm();
    }

    // Union gadget warmup growth (rf=X8, k=256 starts at 32 -> 33rd item triggers 3 allocations: data_, weights_, marks_)
    completed = false;
    for (long fail_at = 0; !completed; ++fail_at) {
      CAPTURE(fail_at);
      vo_failing_union u(256, fa);
      vo_failing_sketch sk1(256, resize_factor::X2, fa);
      for (int i = 0; i < 32; ++i) sk1.update(std::string(32, 'a') + std::to_string(i), 1.0);
      u.update(sk1);

      vo_failing_sketch sk2(256, resize_factor::X2, fa);
      sk2.update(std::string(32, 'z'), 1.0);

      control.arm(fail_at);
      try {
        u.update(sk2);
        control.disarm();
        completed = true;
        REQUIRE(fail_at == 3);
        REQUIRE(u.get_result().get_num_samples() == 33);
      } catch (const std::bad_alloc&) {
        control.disarm();
        REQUIRE(u.get_result().get_num_samples() == 32);
        u.update(sk2);
        REQUIRE(u.get_result().get_num_samples() == 33);
      }
      control.disarm();
    }
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("varopt allocation: throwing move in grow_data_arrays", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  vo_move_live = 0;
  vo_move_invalid_dtors = 0;

  bool completed = false;
  for (long fail_at = 0; !completed; ++fail_at) {
    CAPTURE(fail_at);
    {
      vo_moves_allowed = -1;
      vo_throwing_sketch sk(64, resize_factor::X2, test_allocator<vo_throwing_move_item>(0));
      for (int i = 0; i < 16; ++i) sk.update(vo_throwing_move_item(i), 1.0);
      vo_throwing_move_item next(16);
      vo_moves_allowed = fail_at;
      try {
        sk.update(next, 1.0);
        completed = true;
        REQUIRE(fail_at == 16);
      } catch (const std::runtime_error&) {}
      vo_moves_allowed = -1;
    }
    REQUIRE(vo_move_live == 0);
    REQUIRE(vo_move_invalid_dtors == 0);
    REQUIRE(test_allocator_total_bytes == 0);
    REQUIRE(test_allocator_net_allocations == 0);
  }
}

}

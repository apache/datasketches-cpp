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
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "frequent_items_sketch.hpp"
#include "test_allocator.hpp"

namespace datasketches {

// MSVC debug strings allocate a helper object through their allocator, even in their noexcept move,
// so failing those allocations would terminate
#if !(defined(_MSC_VER) && _ITERATOR_DEBUG_LEVEL > 0)

namespace {

// After arm(n), allocation number n (counting from 0) throws std::bad_alloc.
// After arm_size(bytes), the first allocation of that many bytes throws.
struct allocation_control {
  long count = 0;
  long fail_at = -1;
  size_t fail_size = 0;
  void arm(long at) { count = 0; fail_at = at; }
  void arm_size(size_t bytes) { fail_size = bytes; }
  void disarm() { fail_at = -1; fail_size = 0; }
};

template<typename T>
struct failing_allocator: test_allocator<T> {
  allocation_control* control;
  template<typename U> struct rebind { using other = failing_allocator<U>; };
  explicit failing_allocator(allocation_control& c): test_allocator<T>(0), control(&c) {}
  template<typename U>
  failing_allocator(const failing_allocator<U>& other): test_allocator<T>(0), control(other.control) {}
  T* allocate(std::size_t n, const T* hint = nullptr) {
    if (control->fail_at >= 0 && control->count++ == control->fail_at) throw std::bad_alloc();
    if (control->fail_size != 0 && n * sizeof(T) == control->fail_size) {
      control->fail_size = 0;
      throw std::bad_alloc();
    }
    return test_allocator<T>::allocate(n, hint);
  }
};

template<typename T, typename U>
bool operator==(const failing_allocator<T>& a, const failing_allocator<U>& b) { return a.control == b.control; }
template<typename T, typename U>
bool operator!=(const failing_allocator<T>& a, const failing_allocator<U>& b) { return !(a == b); }

// the items allocate through the same allocation_control, so copying an item into the sketch can fail too
using item_type = std::basic_string<char, std::char_traits<char>, failing_allocator<char>>;

struct item_hash {
  size_t operator()(const item_type& item) const {
    return std::hash<std::string>()(std::string(item.data(), item.size()));
  }
};

// serialize only: enough to compare sketches by their bytes
struct item_serde {
  size_t size_of_item(const item_type& item) const { return sizeof(uint32_t) + item.size(); }
  size_t serialize(void* ptr, size_t capacity, const item_type* items, unsigned num) const {
    char* p = static_cast<char*>(ptr);
    for (unsigned i = 0; i < num; ++i) {
      if (size_of_item(items[i]) > capacity - (p - static_cast<char*>(ptr))) throw std::out_of_range("capacity");
      const uint32_t size = static_cast<uint32_t>(items[i].size());
      std::memcpy(p, &size, sizeof(size));
      std::memcpy(p + sizeof(size), items[i].data(), size);
      p += sizeof(size) + size;
    }
    return p - static_cast<char*>(ptr);
  }
};

using sketch_type = frequent_items_sketch<item_type, uint64_t, item_hash, std::equal_to<item_type>,
    failing_allocator<item_type>>;

item_type make_item(int i, allocation_control& control) {
  // longer than the small string buffer, so that copying the item allocates
  const std::string s = std::string(32, 'x') + std::to_string(i);
  return item_type(s.data(), s.size(), failing_allocator<char>(control));
}

sketch_type make_sketch(uint8_t lg_max, uint8_t lg_start, int first, int count, allocation_control& control) {
  sketch_type sketch(lg_max, lg_start, std::equal_to<item_type>(), failing_allocator<item_type>(control));
  for (int i = first; i < first + count; ++i) sketch.update(make_item(i, control), i % 3 + 1);
  return sketch;
}

std::vector<uint8_t> bytes(const sketch_type& sketch) {
  const auto bytes = sketch.serialize(0, item_serde());
  return std::vector<uint8_t>(bytes.begin(), bytes.end());
}

// disarms the control, then checks that the sketch still updates, queries and serializes
// (the query and the serialization read every key, including a slot left with no key)
void check_usable(sketch_type& sketch, allocation_control& control) {
  control.disarm();
  const uint64_t total_weight = sketch.get_total_weight();
  const item_type item = make_item(-1, control);
  sketch.update(item, 5);
  REQUIRE(sketch.get_total_weight() == total_weight + 5);
  REQUIRE(sketch.get_estimate(item) >= 5);
  REQUIRE(sketch.get_frequent_items(NO_FALSE_POSITIVES).size() <= sketch.get_num_active_items());
  REQUIRE(bytes(sketch).size() > 0);
}

// a failed merge keeps the error bound of both sketches, and counts each item it took once
void check_failed_merge(const sketch_type& target, uint64_t min_error, bool may_have_purged) {
  REQUIRE(target.get_maximum_error() >= min_error);
  if (may_have_purged) return;
  // with no purge, the weights in the map add up to the total weight
  uint64_t sum = 0;
  for (const auto& row: target.get_frequent_items(NO_FALSE_POSITIVES, 0)) sum += row.get_lower_bound();
  REQUIRE(sum == target.get_total_weight());
}

// Fails each allocation of an update in turn, until the update completes.
// Checks that a failed update leaves the sketch unchanged, and that the update can then be retried.
// Returns the number of allocations of a successful update.
template<bool move_item>
long check_update_failures(uint8_t lg_max, uint8_t lg_start, int count) {
  allocation_control control;
  sketch_type expected = make_sketch(lg_max, lg_start, 0, count, control);
  expected.update(make_item(count, control), 7);
  for (long fail_at = 0; ; ++fail_at) {
    sketch_type sketch = make_sketch(lg_max, lg_start, 0, count, control);
    const auto bytes_before = bytes(sketch);
    item_type item = make_item(count, control);
    control.arm(fail_at);
    try {
      if (move_item) sketch.update(std::move(item), 7); else sketch.update(item, 7);
      control.disarm();
      REQUIRE(bytes(sketch) == bytes(expected));
      return fail_at;
    } catch (const std::bad_alloc&) {
      control.disarm();
      REQUIRE(bytes(sketch) == bytes_before);
      sketch.update(make_item(count, control), 7);
      REQUIRE(bytes(sketch) == bytes(expected));
    }
  }
}

// a key that counts destructions of keys whose copy never finished
struct guarded_key {
  static constexpr uint64_t MAGIC = 0x5afe5afe5afe5afeULL;
  static long bad_destructions;
  item_type value;
  uint64_t magic;
  guarded_key(const item_type& v): value(v), magic(MAGIC) {}
  guarded_key(item_type&& v): value(std::move(v)), magic(MAGIC) {}
  guarded_key(const guarded_key& o): value(o.value), magic(MAGIC) {}
  ~guarded_key() { if (magic != MAGIC) ++bad_destructions; magic = 0; }
  guarded_key& operator=(const guarded_key&) = delete;
};
long guarded_key::bad_destructions = 0;

struct guarded_hash {
  size_t operator()(const guarded_key& k) const { return item_hash()(k.value); }
};
struct guarded_equal {
  bool operator()(const guarded_key& a, const guarded_key& b) const { return a.value == b.value; }
};
using guarded_sketch = frequent_items_sketch<guarded_key, uint64_t, guarded_hash, guarded_equal,
    failing_allocator<guarded_key>>;

guarded_sketch make_guarded_sketch(uint8_t lg_max, int count, allocation_control& control) {
  guarded_sketch sketch(lg_max, 3, guarded_equal(), failing_allocator<guarded_key>(control));
  for (int i = 0; i < count; ++i) sketch.update(guarded_key(make_item(i, control)), i % 3 + 1);
  return sketch;
}

} // namespace

TEST_CASE("frequent items: allocation failure in a constructor, copy or assignment", "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  allocation_control control;
  long failures_tested = 0;
  for (long fail_at = 0; ; ++fail_at) {
    control.arm(fail_at);
    try {
      sketch_type sketch(6, 3, std::equal_to<item_type>(), failing_allocator<item_type>(control));
      control.disarm();
      break;
    } catch (const std::bad_alloc&) {
      REQUIRE(test_allocator_net_allocations == 0);
      ++failures_tested;
    }
  }
  // the 3 arrays of the map
  REQUIRE(failures_tested == 3);

  {
    control.disarm();
    const int num_items = 20;
    const sketch_type source = make_sketch(6, 3, 0, num_items, control);
    const auto source_bytes = bytes(source);
    const long long net_allocations = test_allocator_net_allocations;
    failures_tested = 0;
    for (long fail_at = 0; ; ++fail_at) {
      control.arm(fail_at);
      try {
        sketch_type copy(source);
        control.disarm();
        REQUIRE(bytes(copy) == source_bytes);
        break;
      } catch (const std::bad_alloc&) {
        control.disarm();
        REQUIRE(test_allocator_net_allocations == net_allocations);
        REQUIRE(bytes(source) == source_bytes);
        ++failures_tested;
      }
    }
    // the 3 arrays of the map and the items
    REQUIRE(failures_tested == 3 + num_items);

    failures_tested = 0;
    for (long fail_at = 0; ; ++fail_at) {
      sketch_type target = make_sketch(6, 3, 100, 5, control);
      const auto target_bytes = bytes(target);
      control.arm(fail_at);
      try {
        target = source;
        control.disarm();
        REQUIRE(bytes(target) == source_bytes);
        break;
      } catch (const std::bad_alloc&) {
        control.disarm();
        REQUIRE(bytes(target) == target_bytes);
        check_usable(target, control);
        ++failures_tested;
      }
    }
    REQUIRE(failures_tested == 3 + num_items);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("frequent items: a failed update leaves the sketch unchanged", "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  // (lg_max, count): a new item without a resize, a new item that grows the map from 8 to 16 slots,
  // and a new item that makes the map purge at its maximum size
  for (const auto& c: {std::make_pair(6, 2), std::make_pair(6, 6), std::make_pair(3, 6)}) {
    CAPTURE(c.first, c.second);
    REQUIRE(check_update_failures<false>(c.first, 3, c.second) > 0);
    // a moved item allocates only when the map grows, so this may test no failure
    check_update_failures<true>(c.first, 3, c.second);
  }
  // lvalue: the item copy and the 3 arrays of the larger map. rvalue: the 3 arrays
  REQUIRE(check_update_failures<false>(6, 3, 6) == 4);
  REQUIRE(check_update_failures<true>(6, 3, 6) == 3);
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("frequent items: a failed merge leaves the sketch usable", "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  allocation_control control;
  // into a map that grows, and into a map that purges at its maximum size
  for (uint8_t lg_max: {6, 4}) {
    CAPTURE(lg_max);
    const sketch_type source = make_sketch(lg_max, 3, 5, 30, control);
    const auto source_bytes = bytes(source);
    const bool purges = lg_max == 4;
    if (purges) REQUIRE(source.get_maximum_error() > 0);
    long failures_tested = 0;
    for (long fail_at = 0; ; ++fail_at) {
      sketch_type target = make_sketch(lg_max, 3, 0, 10, control);
      const uint64_t min_error = target.get_maximum_error() + source.get_maximum_error();
      control.arm(fail_at);
      try {
        target.merge(source);
        control.disarm();
        break;
      } catch (const std::bad_alloc&) {
        control.disarm();
        check_failed_merge(target, min_error, purges);
        check_usable(target, control);
        REQUIRE(bytes(source) == source_bytes);
        ++failures_tested;
      }
    }
    REQUIRE(failures_tested > 0);
    failures_tested = 0;
    for (long fail_at = 0; ; ++fail_at) {
      sketch_type target = make_sketch(lg_max, 3, 0, 10, control);
      const uint64_t min_error = target.get_maximum_error() + source.get_maximum_error();
      sketch_type moved_source(source);
      control.arm(fail_at);
      try {
        target.merge(std::move(moved_source));
        control.disarm();
        break;
      } catch (const std::bad_alloc&) {
        control.disarm();
        check_failed_merge(target, min_error, purges);
        check_usable(target, control);
        ++failures_tested;
      }
    }
    // a grow allocates, a purge moves keys without allocating
    if (purges) REQUIRE(failures_tested == 0); else REQUIRE(failures_tested > 0);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

// a key whose copy throws after a given number of copies
struct limited_copy_key {
  static long copies_left;
  int value;
  limited_copy_key(int v): value(v) {}
  limited_copy_key(const limited_copy_key& o): value(o.value) {
    if (copies_left-- <= 0) throw std::runtime_error("no copies left");
  }
  limited_copy_key& operator=(const limited_copy_key&) = default;
  bool operator==(const limited_copy_key& o) const { return value == o.value; }
};
long limited_copy_key::copies_left = 0;

struct limited_copy_key_hash {
  size_t operator()(const limited_copy_key& key) const { return std::hash<int>()(key.value); }
};

TEST_CASE("frequent items: after a failed merge the error is not above the total weight", "[frequent_items_sketch]") {
  using sketch_t = frequent_items_sketch<limited_copy_key, uint64_t, limited_copy_key_hash>;
  const bool move = GENERATE(false, true);
  const int target_items = GENERATE(0, 2);
  limited_copy_key::copies_left = std::numeric_limits<long>::max();
  sketch_t source(3);
  for (int i = 0; i < 100; ++i) source.update(i < 90 ? i : 1000 + i % 3, i < 90 ? 1 : 10);
  REQUIRE(source.get_maximum_error() > 0);
  const long num_items = source.get_num_active_items();
  REQUIRE(num_items > 1);

  for (long num_copies = 0; num_copies <= num_items; ++num_copies) {
    CAPTURE(move, target_items, num_copies);
    limited_copy_key::copies_left = std::numeric_limits<long>::max();
    sketch_t target(6);
    for (int i = 0; i < target_items; ++i) target.update(-1 - i, 5);
    const uint64_t weight_before = target.get_total_weight();
    sketch_t other(source);
    limited_copy_key::copies_left = num_copies;
    if (num_copies == num_items) {
      if (move) target.merge(std::move(other)); else target.merge(other);
      REQUIRE(target.get_total_weight() == weight_before + source.get_total_weight());
    } else {
      if (move) REQUIRE_THROWS_AS(target.merge(std::move(other)), std::runtime_error);
      else REQUIRE_THROWS_AS(target.merge(other), std::runtime_error);
      REQUIRE(target.get_total_weight() < weight_before + source.get_total_weight());
    }
    REQUIRE_FALSE(target.is_empty());
    REQUIRE(target.get_num_active_items() == static_cast<uint32_t>(target_items + num_copies));
    REQUIRE(target.get_maximum_error() == source.get_maximum_error());
    // the counts and the error together are not above the total weight
    uint64_t sum = target.get_maximum_error();
    limited_copy_key::copies_left = std::numeric_limits<long>::max();
    for (const auto& row: target.get_frequent_items(NO_FALSE_NEGATIVES, 0)) sum += row.get_lower_bound();
    REQUIRE(sum <= target.get_total_weight());
  }
}

TEST_CASE("frequent items: merge with itself", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch(3);
  for (int i = 0; i < 100; ++i) sketch.update(i < 90 ? i : 1000 + i % 3, i < 90 ? 1 : 10);
  const uint64_t weight = sketch.get_total_weight();
  const uint64_t error = sketch.get_maximum_error();
  REQUIRE(error > 0);
  sketch.merge(sketch);
  REQUIRE(sketch.get_total_weight() == 2 * weight);
  REQUIRE(sketch.get_maximum_error() == 2 * error);
}

TEST_CASE("frequent items: a key whose copy throws is not destroyed", "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  guarded_key::bad_destructions = 0;
  allocation_control control;
  {
    const guarded_sketch source = make_guarded_sketch(6, 20, control);
    long failures_tested = 0;
    for (long fail_at = 0; ; ++fail_at) {
      control.arm(fail_at);
      try {
        guarded_sketch copy(source);
        control.disarm();
        break;
      } catch (const std::bad_alloc&) {
        control.disarm();
        ++failures_tested;
      }
    }
    REQUIRE(failures_tested > 0);
  }
  REQUIRE(guarded_key::bad_destructions == 0);
  // lg_max 6 only: with no move constructor, the resize copies the keys. A purge would copy them too,
  // and a failed copy there is not handled.
  long failures_tested = 0;
  for (long fail_at = 0; ; ++fail_at) {
    guarded_sketch sketch = make_guarded_sketch(6, 6, control);
    const uint64_t total_weight = sketch.get_total_weight();
    // an lvalue, so that the map copies the key and the copy can fail
    const guarded_key key(make_item(100, control));
    control.arm(fail_at);
    try {
      sketch.update(key, 7);
      control.disarm();
      REQUIRE(sketch.get_estimate(key) == 7);
      break;
    } catch (const std::bad_alloc&) {
      control.disarm();
      REQUIRE(sketch.get_num_active_items() == 6);
      REQUIRE(sketch.get_total_weight() == total_weight);
      REQUIRE(sketch.get_estimate(key) == 0);
      for (int i = 0; i < 6; ++i) REQUIRE(sketch.get_estimate(guarded_key(make_item(i, control))) == static_cast<uint64_t>(i % 3 + 1));
      ++failures_tested;
    }
  }
  REQUIRE(failures_tested > 0);
  REQUIRE(guarded_key::bad_destructions == 0);
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

// also passes on master: guards that these updates stay free of allocations
TEST_CASE("frequent items: an update that needs no allocation succeeds when every allocation fails",
    "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  allocation_control control;
  {
    // 3 is already in the sketch
    sketch_type expected = make_sketch(6, 3, 0, 5, control);
    sketch_type sketch = make_sketch(6, 3, 0, 5, control);
    const item_type fresh = make_item(50, control);
    const item_type key = make_item(3, control);
    expected.update(key, 4);
    control.arm(0);
    sketch.update(fresh, 0); // zero weight returns before the map and copies nothing
    sketch.update(key, 4); // the key is found, so the map copies nothing
    control.disarm();
    REQUIRE(bytes(sketch) == bytes(expected));
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("frequent items: a failed sort buffer allocation throws and leaves the sketch unchanged",
    "[frequent_items_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  allocation_control control;
  {
    sketch_type sketch = make_sketch(8, 3, 0, 100, control);
    const auto bytes_before = bytes(sketch);
    // the sort buffer holds half of the 100 rows
    const size_t buffer_bytes = 50 * sizeof(sketch_type::row);
    control.arm_size(buffer_bytes);
    REQUIRE_THROWS_AS(sketch.get_frequent_items(NO_FALSE_POSITIVES, 0), std::bad_alloc);
    control.arm_size(buffer_bytes);
    REQUIRE_THROWS_AS(sketch.to_string(true), std::bad_alloc);
    control.disarm();
    REQUIRE(bytes(sketch) == bytes_before);
    REQUIRE(sketch.get_frequent_items(NO_FALSE_POSITIVES, 0).size() == 100);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

#endif

namespace {

// const members make copy and move assignment unusable, like std::pmr::polymorphic_allocator
template<typename T>
struct non_assignable_allocator {
  using value_type = T;
  const int tag = 0;
  non_assignable_allocator() = default;
  template<typename U> non_assignable_allocator(const non_assignable_allocator<U>&) {}
  T* allocate(std::size_t n) { return std::allocator<T>().allocate(n); }
  void deallocate(T* p, std::size_t n) { std::allocator<T>().deallocate(p, n); }
};
template<typename T, typename U>
bool operator==(const non_assignable_allocator<T>&, const non_assignable_allocator<U>&) { return true; }
template<typename T, typename U>
bool operator!=(const non_assignable_allocator<T>&, const non_assignable_allocator<U>&) { return false; }

struct non_assignable_equal {
  const int tag = 0;
  bool operator()(int a, int b) const { return a == b; }
};

} // namespace

// also passes on master: guards resize() against assigning the map
TEST_CASE("frequent items: a non-assignable allocator and equality functor", "[frequent_items_sketch]") {
  using sketch = frequent_items_sketch<int, uint64_t, std::hash<int>, non_assignable_equal,
      non_assignable_allocator<int>>;
  // the map grows from 8 to 256 slots, so resize() runs
  sketch s(10, 3, non_assignable_equal(), non_assignable_allocator<int>());
  for (int i = 0; i < 100; ++i) s.update(i);
  REQUIRE(s.get_num_active_items() == 100);
  REQUIRE(s.get_total_weight() == 100);
  REQUIRE(s.get_estimate(42) == 1);

  sketch other(10, 3, non_assignable_equal(), non_assignable_allocator<int>());
  for (int i = 50; i < 150; ++i) other.update(i);
  sketch moved(other);
  s.merge(other);
  s.merge(std::move(moved));
  REQUIRE(s.get_num_active_items() == 150);
  REQUIRE(s.get_total_weight() == 300);
  REQUIRE(s.get_estimate(42) == 1);
  REQUIRE(s.get_estimate(60) == 3);
  REQUIRE(s.get_estimate(120) == 2);
}

} /* namespace datasketches */

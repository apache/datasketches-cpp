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

#ifndef KLL_SKETCH_IMPL_HPP_
#define KLL_SKETCH_IMPL_HPP_

#include <iostream>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <type_traits>

#include "conditional_forward.hpp"
#include "count_zeros.hpp"
#include "memory_operations.hpp"
#include "kll_helper.hpp"

namespace datasketches {

template<typename T, typename C, typename A>
kll_sketch<T, C, A>::kll_sketch(uint16_t k, const C& comparator, const A& allocator):
comparator_(comparator),
allocator_(allocator),
k_(k),
m_(kll_constants::DEFAULT_M),
min_k_(k),
num_levels_(1),
is_level_zero_sorted_(false),
n_(0),
levels_(2, 0, allocator),
items_(nullptr),
items_size_(RESIZE_FACTOR == resize_factor::X1 ? k_ : std::min(k_, kll_constants::DEFAULT_K)),
min_item_(),
max_item_(),
sorted_view_(nullptr)
{
  if (k < kll_constants::MIN_K || k > kll_constants::MAX_K) {
    throw std::invalid_argument("K must be >= " + std::to_string(kll_constants::MIN_K) + " and <= "
        + std::to_string(kll_constants::MAX_K) + ": " + std::to_string(k));
  }
  levels_[0] = levels_[1] = items_size_;
  // items_ is allocated by the first update or merge: many sketches (e.g. per-group aggregation states)
  // stay empty or are only ever merged into
}

template<typename T, typename C, typename A>
kll_sketch<T, C, A>::kll_sketch(const kll_sketch& other):
comparator_(other.comparator_),
allocator_(other.allocator_),
k_(other.k_),
m_(other.m_),
min_k_(other.min_k_),
num_levels_(other.num_levels_),
is_level_zero_sorted_(other.is_level_zero_sorted_),
n_(other.n_),
levels_(other.levels_),
items_(nullptr),
items_size_(other.items_size_),
min_item_(other.min_item_),
max_item_(other.max_item_),
sorted_view_(nullptr)
{
  copy_items(other);
}

template<typename T, typename C, typename A>
kll_sketch<T, C, A>::kll_sketch(kll_sketch&& other) noexcept:
comparator_(std::move(other.comparator_)),
allocator_(std::move(other.allocator_)),
k_(other.k_),
m_(other.m_),
min_k_(other.min_k_),
num_levels_(other.num_levels_),
is_level_zero_sorted_(other.is_level_zero_sorted_),
n_(other.n_),
levels_(std::move(other.levels_)),
items_(other.items_),
items_size_(other.items_size_),
min_item_(std::move(other.min_item_)),
max_item_(std::move(other.max_item_)),
sorted_view_(nullptr)
{
  other.items_ = nullptr;
}

template<typename T, typename C, typename A>
kll_sketch<T, C, A>& kll_sketch<T, C, A>::operator=(const kll_sketch& other) {
  kll_sketch copy(other);
  std::swap(comparator_, copy.comparator_);
  std::swap(allocator_, copy.allocator_);
  std::swap(k_, copy.k_);
  std::swap(m_, copy.m_);
  std::swap(min_k_, copy.min_k_);
  std::swap(num_levels_, copy.num_levels_);
  std::swap(is_level_zero_sorted_, copy.is_level_zero_sorted_);
  std::swap(n_, copy.n_);
  std::swap(levels_, copy.levels_);
  std::swap(items_, copy.items_);
  std::swap(items_size_, copy.items_size_);
  std::swap(min_item_, copy.min_item_);
  std::swap(max_item_, copy.max_item_);
  reset_sorted_view();
  return *this;
}

template<typename T, typename C, typename A>
kll_sketch<T, C, A>& kll_sketch<T, C, A>::operator=(kll_sketch&& other) {
  std::swap(comparator_, other.comparator_);
  std::swap(allocator_, other.allocator_);
  std::swap(k_, other.k_);
  std::swap(m_, other.m_);
  std::swap(min_k_, other.min_k_);
  std::swap(num_levels_, other.num_levels_);
  std::swap(is_level_zero_sorted_, other.is_level_zero_sorted_);
  std::swap(n_, other.n_);
  std::swap(levels_, other.levels_);
  std::swap(items_, other.items_);
  std::swap(items_size_, other.items_size_);
  std::swap(min_item_, other.min_item_);
  std::swap(max_item_, other.max_item_);
  reset_sorted_view();
  return *this;
}

template<typename T, typename C, typename A>
kll_sketch<T, C, A>::~kll_sketch() {
  destroy_items();
  reset_sorted_view();
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::reset() {
  *this = kll_sketch(k_, comparator_, allocator_);
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::destroy_items() {
  if (items_ != nullptr) {
    const uint32_t begin = levels_[0];
    const uint32_t end = levels_[num_levels_];
    for (uint32_t i = begin; i < end; i++) items_[i].~T();
    allocator_.deallocate(items_, items_size_);
    items_ = nullptr;
  }
}

template<typename T, typename C, typename A>
template<typename TT, typename CC, typename AA>
kll_sketch<T, C, A>::kll_sketch(const kll_sketch<TT, CC, AA>& other, const C& comparator, const A& allocator):
comparator_(comparator),
allocator_(allocator),
k_(other.k_),
m_(other.m_),
min_k_(other.min_k_),
num_levels_(other.num_levels_),
is_level_zero_sorted_(other.is_level_zero_sorted_),
n_(other.n_),
levels_(other.levels_, allocator_),
items_(nullptr),
items_size_(other.items_size_),
min_item_(other.min_item_),
max_item_(other.max_item_),
sorted_view_(nullptr)
{
  static_assert(
    std::is_constructible<T, TT>::value,
    "Type converting constructor requires new type to be constructible from existing type"
  );
  copy_items(other);
  try {
    check_sorting();
  } catch (...) {
    destroy_items(); // the destructor doesn't run if a constructor throws
    throw;
  }
}

template<typename T, typename C, typename A>
template<typename FwdT>
void kll_sketch<T, C, A>::update(FwdT&& item) {
  if (!check_update_item(item)) { return; }
  check_n_increase(1);
  allocate_items(); // first, so that a failure leaves the sketch unchanged
  reset_sorted_view(); // before any change, so that a failed copy can't leave a stale view
  update_min_max(static_cast<const T&>(item)); // min and max are always copies
  insert_level_zero(std::forward<FwdT>(item));
}

template<typename T, typename C, typename A>
template<typename FwdT>
void kll_sketch<T, C, A>::insert_level_zero(FwdT&& item) {
  if (levels_[0] == 0) {
    // item can refer into items_, and growing or compacting can destroy it
    T copy(convert_arg<T>(std::forward<FwdT>(item)));
    allocate_items();
    if (items_size_ < k_) {
      grow_items(std::min<uint32_t>(items_size_ << static_cast<uint8_t>(RESIZE_FACTOR), k_));
    } else {
      compress_while_updating();
    }
    new (&items_[levels_[0] - 1]) T(std::move(copy));
    n_++;
    is_level_zero_sorted_ = false;
    --levels_[0];
  } else {
    // construct the item before counting it, so that a failed copy leaves the sketch unchanged
    new (&items_[levels_[0] - 1]) T(convert_arg<T>(std::forward<FwdT>(item)));
    internal_update();
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_n_increase(uint64_t increase) const {
  if (n_ > kll_constants::MAX_N || increase > kll_constants::MAX_N - n_) {
    throw std::overflow_error("n would exceed 2^63 - 1");
  }
}

template<typename T, typename C, typename A>
template<typename FwdT>
void kll_sketch<T, C, A>::update(FwdT&& item, uint64_t weight) {
  if (!check_update_item(item)) { return; }
  if (weight == 0) throw std::invalid_argument("weight must be at least 1");
  if (weight > kll_constants::MAX_WEIGHT) {
    throw std::invalid_argument("weight must be less than 2^61: " + std::to_string(weight));
  }
  check_n_increase(weight);
  if (weight == 1) {
    update(std::forward<FwdT>(item));
    return;
  }
  allocate_items(); // first, so that a failure leaves the sketch unchanged
  reset_sorted_view(); // before any change, so that a failed copy can't leave a stale view
  if (weight < levels_[0]) { // fits into level zero without compaction
    update_min_max(static_cast<const T&>(item));
    // each copy is counted only once it is constructed, so a failed copy leaves a valid sketch
    for (uint64_t i = 1; i < weight; ++i) insert_level_zero(static_cast<const T&>(item));
    insert_level_zero(std::forward<FwdT>(item));
  } else {
    merge(kll_sketch(k_, static_cast<const T&>(item), weight, comparator_, allocator_));
  }
}

// An item at level h carries weight 2^h, so one copy of the item at each level
// whose bit is set in the weight is an exact sketch of that many copies.
// The weight is less than 2^61, so this needs at most 61 levels.
template<typename T, typename C, typename A>
kll_sketch<T, C, A>::kll_sketch(uint16_t k, const T& item, uint64_t weight, const C& comparator, const A& allocator):
comparator_(comparator),
allocator_(allocator),
k_(k),
m_(kll_constants::DEFAULT_M),
min_k_(k),
num_levels_(static_cast<uint8_t>(64 - count_leading_zeros_in_u64(weight))),
is_level_zero_sorted_(true),
n_(weight),
levels_(num_levels_ + 1, 0, allocator),
items_(nullptr),
items_size_(0),
min_item_(item),
max_item_(item),
sorted_view_(nullptr)
{
  for (uint8_t level = 0; level < num_levels_; ++level) {
    levels_[level + 1] = levels_[level] + static_cast<uint32_t>((weight >> level) & 1);
  }
  items_size_ = levels_[num_levels_];
  items_ = allocator_.allocate(items_size_);
  // the destructor doesn't run if a constructor throws, so release the items here
  uint32_t num_constructed = 0;
  try {
    for (; num_constructed < items_size_; ++num_constructed) new (&items_[num_constructed]) T(item);
  } catch (...) {
    for (uint32_t i = 0; i < num_constructed; ++i) items_[i].~T();
    allocator_.deallocate(items_, items_size_);
    throw;
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::update_min_max(const T& item) {
  if (is_empty()) {
    min_item_.emplace(item);
    max_item_.emplace(item);
  } else {
    if (comparator_(item, *min_item_)) *min_item_ = item;
    if (comparator_(*max_item_, item)) *max_item_ = item;
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::reserve() {
  if (items_ == nullptr) {
    // nothing is stored yet, so the buffer can start at its full size
    items_ = allocator_.allocate(k_);
    items_size_ = k_;
    levels_[0] = levels_[1] = k_;
  } else if (num_levels_ == 1 && items_size_ < k_) {
    grow_items(k_); // the buffer is still growing: grow it to its full size in one step
    reset_sorted_view(); // the cached view points into the old buffer
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::allocate_items() {
  if (items_ == nullptr) items_ = allocator_.allocate(items_size_);
}

template<typename T, typename C, typename A>
template<typename O>
void kll_sketch<T, C, A>::copy_items(const O& other) {
  if (other.items_ == nullptr) return;
  allocate_items();
  auto i = levels_[0];
  try {
    for (; i < levels_[num_levels_]; ++i) new (&items_[i]) T(convert_arg<T>(other.items_[i]));
  } catch (...) {
    // the destructor doesn't run if a constructor throws, so release the items here
    for (auto j = levels_[0]; j < i; ++j) items_[j].~T();
    allocator_.deallocate(items_, items_size_);
    items_ = nullptr;
    throw;
  }
}

template<typename T, typename C, typename A>
T* kll_sketch<T, C, A>::item_ptr(uint32_t index) const {
  return items_ == nullptr ? nullptr : items_ + index;
}

template<typename T, typename C, typename A>
uint32_t kll_sketch<T, C, A>::internal_update() {
  allocate_items();
  if (levels_[0] == 0) {
    if (items_size_ < k_) {
      grow_items(std::min<uint32_t>(items_size_ << static_cast<uint8_t>(RESIZE_FACTOR), k_));
    } else {
      compress_while_updating();
    }
  }
  n_++;
  is_level_zero_sorted_ = false;
  return --levels_[0];
}

template<typename T, typename C, typename A>
template<typename FwdSk>
void kll_sketch<T, C, A>::merge(FwdSk&& other) {
  if (this == &other) { throw std::invalid_argument("A sketch cannot merge with itself."); }
  if (other.is_empty()) { return; }
  if (m_ != other.m_) {
    throw std::invalid_argument("incompatible M: " + std::to_string(m_) + " and " + std::to_string(other.m_));
  }
  check_n_increase(other.n_);
  allocate_items(); // the higher levels are merged into items_ even if other's level zero is empty
  reset_sorted_view(); // before any change, so that a failed copy can't leave a stale view
  if (is_empty()) {
    min_item_.emplace(conditional_forward<FwdSk>(*other.min_item_));
    max_item_.emplace(conditional_forward<FwdSk>(*other.max_item_));
  } else {
    if (comparator_(*other.min_item_, *min_item_)) *min_item_ = conditional_forward<FwdSk>(*other.min_item_);
    if (comparator_(*max_item_, *other.max_item_)) *max_item_ = conditional_forward<FwdSk>(*other.max_item_);
  }
  const uint64_t final_n = n_ + other.n_;
  for (uint32_t i = other.levels_[0]; i < other.levels_[1]; i++) {
    insert_level_zero(conditional_forward<FwdSk>(other.items_[i]));
  }
  if (other.num_levels_ >= 2) { merge_higher_levels(std::forward<FwdSk>(other), final_n); }
  n_ = final_n;
  if (other.is_estimation_mode()) { min_k_ = std::min(min_k_, other.min_k_); }
  assert_correct_total_weight();
}

template<typename T, typename C, typename A>
bool kll_sketch<T, C, A>::is_empty() const {
  return n_ == 0;
}

template<typename T, typename C, typename A>
uint16_t kll_sketch<T, C, A>::get_k() const {
  return k_;
}

template<typename T, typename C, typename A>
uint64_t kll_sketch<T, C, A>::get_n() const {
  return n_;
}

template<typename T, typename C, typename A>
uint32_t kll_sketch<T, C, A>::get_num_retained() const {
  return levels_[num_levels_] - levels_[0];
}

template<typename T, typename C, typename A>
bool kll_sketch<T, C, A>::is_estimation_mode() const {
  return num_levels_ > 1;
}

template<typename T, typename C, typename A>
T kll_sketch<T, C, A>::get_min_item() const {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  return *min_item_;
}

template<typename T, typename C, typename A>
T kll_sketch<T, C, A>::get_max_item() const {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  return *max_item_;
}

template<typename T, typename C, typename A>
C kll_sketch<T, C, A>::get_comparator() const {
  return comparator_;
}

template<typename T, typename C, typename A>
A kll_sketch<T, C, A>::get_allocator() const {
  return allocator_;
}

template<typename T, typename C, typename A>
double kll_sketch<T, C, A>::get_rank(const T& item, bool inclusive) const {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  setup_sorted_view();
  return sorted_view_->get_rank(item, inclusive);
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::get_PMF(const T* split_points, uint32_t size, bool inclusive) const -> vector_double {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  setup_sorted_view();
  return sorted_view_->get_PMF(split_points, size, inclusive);
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::get_CDF(const T* split_points, uint32_t size, bool inclusive) const -> vector_double {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  setup_sorted_view();
  return sorted_view_->get_CDF(split_points, size, inclusive);
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::get_quantile(double rank, bool inclusive) const -> quantile_return_type {
  if (is_empty()) { throw std::runtime_error("operation is undefined for an empty sketch"); }
  check_normalized_rank(rank);
  // may have a side effect of sorting level zero if needed
  setup_sorted_view();
  return sorted_view_->get_quantile(rank, inclusive);
}

template<typename T, typename C, typename A>
double kll_sketch<T, C, A>::get_rank_lower_bound(double rank) const {
  check_normalized_rank(rank);
  return std::max(0.0, rank - get_normalized_rank_error(false));
}

template<typename T, typename C, typename A>
double kll_sketch<T, C, A>::get_rank_upper_bound(double rank) const {
  check_normalized_rank(rank);
  return std::min(1.0, rank + get_normalized_rank_error(false));
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::get_quantile_lower_bound(double rank) const -> quantile_return_type {
  return get_quantile(get_rank_lower_bound(rank));
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::get_quantile_upper_bound(double rank) const -> quantile_return_type {
  return get_quantile(get_rank_upper_bound(rank));
}

template<typename T, typename C, typename A>
double kll_sketch<T, C, A>::get_normalized_rank_error(bool pmf) const {
  return get_normalized_rank_error(min_k_, pmf);
}

// implementation for fixed-size arithmetic types (integral and floating point)
template<typename T, typename C, typename A>
template<typename TT, typename SerDe, typename std::enable_if<std::is_arithmetic<TT>::value, int>::type>
size_t kll_sketch<T, C, A>::get_serialized_size_bytes(const SerDe&) const {
  if (is_empty()) { return EMPTY_SIZE_BYTES; }
  if (num_levels_ == 1 && get_num_retained() == 1) {
    return DATA_START_SINGLE_ITEM + sizeof(TT);
  }
  // the last integer in the levels_ array is not serialized because it can be derived
  return DATA_START + num_levels_ * sizeof(uint32_t) + (get_num_retained() + 2) * sizeof(TT);
}

// implementation for all other types
template<typename T, typename C, typename A>
template<typename TT, typename SerDe, typename std::enable_if<!std::is_arithmetic<TT>::value, int>::type>
size_t kll_sketch<T, C, A>::get_serialized_size_bytes(const SerDe& sd) const {
  if (is_empty()) { return EMPTY_SIZE_BYTES; }
  if (num_levels_ == 1 && get_num_retained() == 1) {
    return DATA_START_SINGLE_ITEM + sd.size_of_item(items_[levels_[0]]);
  }
  // the last integer in the levels_ array is not serialized because it can be derived
  size_t size = DATA_START + num_levels_ * sizeof(uint32_t);
  size += sd.size_of_item(*min_item_);
  size += sd.size_of_item(*max_item_);
  for (auto it: *this) size += sd.size_of_item(it.first);
  return size;
}

// implementation for fixed-size arithmetic types (integral and floating point)
template<typename T, typename C, typename A>
template<typename TT, typename std::enable_if<std::is_arithmetic<TT>::value, int>::type>
size_t kll_sketch<T, C, A>::get_max_serialized_size_bytes(uint16_t k, uint64_t n) {
  const uint8_t num_levels = kll_helper::ub_on_num_levels(n);
  const uint32_t max_num_retained = kll_helper::compute_total_capacity(k, kll_constants::DEFAULT_M, num_levels);
  // the last integer in the levels_ array is not serialized because it can be derived
  return DATA_START + num_levels * sizeof(uint32_t) + (max_num_retained + 2) * sizeof(TT);
}

// implementation for all other types
template<typename T, typename C, typename A>
template<typename TT, typename std::enable_if<!std::is_arithmetic<TT>::value, int>::type>
size_t kll_sketch<T, C, A>::get_max_serialized_size_bytes(uint16_t k, uint64_t n, size_t max_item_size_bytes) {
  const uint8_t num_levels = kll_helper::ub_on_num_levels(n);
  const uint32_t max_num_retained = kll_helper::compute_total_capacity(k, kll_constants::DEFAULT_M, num_levels);
  // the last integer in the levels_ array is not serialized because it can be derived
  return DATA_START + num_levels * sizeof(uint32_t) + (max_num_retained + 2) * max_item_size_bytes;
}

template<typename T, typename C, typename A>
template<typename SerDe>
void kll_sketch<T, C, A>::serialize(std::ostream& os, const SerDe& sd) const {
  const bool is_single_item = n_ == 1;
  const uint8_t preamble_ints(is_empty() || is_single_item ? PREAMBLE_INTS_SHORT : PREAMBLE_INTS_FULL);
  write(os, preamble_ints);
  const uint8_t serial_version(is_single_item ? SERIAL_VERSION_2 : SERIAL_VERSION_1);
  write(os, serial_version);
  const uint8_t family(FAMILY);
  write(os, family);
  const uint8_t flags_byte(
      (is_empty() ? 1 << flags::IS_EMPTY : 0)
    | (is_level_zero_sorted_ ? 1 << flags::IS_LEVEL_ZERO_SORTED : 0)
    | (is_single_item ? 1 << flags::IS_SINGLE_ITEM : 0)
  );
  write(os, flags_byte);
  write(os, k_);
  write(os, m_);
  const uint8_t unused = 0;
  write(os, unused);
  if (is_empty()) return;
  if (!is_single_item) {
    write(os, n_);
    write(os, min_k_);
    write(os, num_levels_);
    write(os, unused);
    if (num_levels_ == 1 && items_size_ < k_) {
      write(os, levels_[0] + (k_ - items_size_));
    } else {
      write(os, levels_.data(), sizeof(levels_[0]) * num_levels_);
    }
    sd.serialize(os, &*min_item_, 1);
    sd.serialize(os, &*max_item_, 1);
  }
  sd.serialize(os, &items_[levels_[0]], get_num_retained());
}

template<typename T, typename C, typename A>
template<typename SerDe>
auto kll_sketch<T, C, A>::serialize(unsigned header_size_bytes, const SerDe& sd) const -> vector_bytes {
  const bool is_single_item = n_ == 1;
  const size_t size = header_size_bytes + get_serialized_size_bytes(sd);
  vector_bytes bytes(size, 0, allocator_);
  uint8_t* ptr = bytes.data() + header_size_bytes;
  const uint8_t* end_ptr = bytes.data() + size;
  const uint8_t preamble_ints(is_empty() || is_single_item ? PREAMBLE_INTS_SHORT : PREAMBLE_INTS_FULL);
  ptr += copy_to_mem(preamble_ints, ptr);
  const uint8_t serial_version(is_single_item ? SERIAL_VERSION_2 : SERIAL_VERSION_1);
  ptr += copy_to_mem(serial_version, ptr);
  const uint8_t family(FAMILY);
  ptr += copy_to_mem(family, ptr);
  const uint8_t flags_byte(
      (is_empty() ? 1 << flags::IS_EMPTY : 0)
    | (is_level_zero_sorted_ ? 1 << flags::IS_LEVEL_ZERO_SORTED : 0)
    | (is_single_item ? 1 << flags::IS_SINGLE_ITEM : 0)
  );
  ptr += copy_to_mem(flags_byte, ptr);
  ptr += copy_to_mem(k_, ptr);
  ptr += copy_to_mem(m_, ptr);
  ptr += sizeof(uint8_t); // unused
  if (!is_empty()) {
    if (!is_single_item) {
      ptr += copy_to_mem(n_, ptr);
      ptr += copy_to_mem(min_k_, ptr);
      ptr += copy_to_mem(num_levels_, ptr);
      ptr += sizeof(uint8_t); // unused
      if (num_levels_ == 1 && items_size_ < k_) {
        ptr += copy_to_mem(levels_[0] + (k_ - items_size_), ptr);
      } else {
        ptr += copy_to_mem(levels_.data(), ptr, sizeof(levels_[0]) * num_levels_);
      }
      ptr += sd.serialize(ptr, end_ptr - ptr, &*min_item_, 1);
      ptr += sd.serialize(ptr, end_ptr - ptr, &*max_item_, 1);
    }
    const size_t bytes_remaining = end_ptr - ptr;
    ptr += sd.serialize(ptr, bytes_remaining, &items_[levels_[0]], get_num_retained());
  }
  const size_t delta = ptr - bytes.data();
  if (delta != size) throw std::logic_error("serialized size mismatch: " + std::to_string(delta)
      + " != " + std::to_string(size));
  return bytes;
}

template<typename T, typename C, typename A>
template<typename SerDe>
kll_sketch<T, C, A> kll_sketch<T, C, A>::deserialize(std::istream& is, const SerDe& sd,
    const C& comparator, const A& allocator) {
  const auto preamble_ints = read<uint8_t>(is);
  const auto serial_version = read<uint8_t>(is);
  const auto family_id = read<uint8_t>(is);
  const auto flags_byte = read<uint8_t>(is);
  const auto k = read<uint16_t>(is);
  const auto m = read<uint8_t>(is);
  read<uint8_t>(is); // skip unused byte

  check_k(k);
  check_m(m);
  check_preamble_ints(preamble_ints, flags_byte);
  check_serial_version(serial_version);
  check_family_id(family_id);

  if (!is.good()) throw std::runtime_error("error reading from std::istream");
  const bool is_empty(flags_byte & (1 << flags::IS_EMPTY));
  if (is_empty) return kll_sketch(k, comparator, allocator);

  uint64_t n;
  uint16_t min_k;
  uint8_t num_levels;
  const bool is_single_item(flags_byte & (1 << flags::IS_SINGLE_ITEM)); // used in serial version 2
  if (is_single_item) {
    n = 1;
    min_k = k;
    num_levels = 1;
  } else {
    n = read<uint64_t>(is);
    min_k = read<uint16_t>(is);
    num_levels = read<uint8_t>(is);
    read<uint8_t>(is); // skip unused byte
    check_num_levels(num_levels);
  }
  vector_u32 levels(num_levels + 1, 0, allocator);
  const uint32_t capacity(kll_helper::compute_total_capacity(k, m, num_levels));
  if (is_single_item) {
    levels[0] = capacity - 1;
  } else {
    // the last integer in levels_ is not serialized because it can be derived
    read(is, levels.data(), sizeof(levels[0]) * num_levels);
    if (!is.good()) throw std::runtime_error("error reading from std::istream");
  }
  levels[num_levels] = capacity;
  check_levels(levels);
  check_n(n, levels);
  optional<T> min_item;
  optional<T> max_item;
  if (!is_single_item) {
    // Space to deserialize min and max.
    // serde::deserialize expects allocated but not initialized storage.
    typename std::aligned_storage<sizeof(T), alignof(T)>::type tmp_storage;
    T* tmp = reinterpret_cast<T*>(&tmp_storage);

    sd.deserialize(is, tmp, 1);
    // serde call did not throw, repackage and cleanup
    min_item.emplace(std::move(*tmp));
    tmp->~T();
    sd.deserialize(is, tmp, 1);
    // serde call did not throw, repackage and cleanup
    max_item.emplace(std::move(*tmp));
    tmp->~T();
  }
  A alloc(allocator);
  auto items_buffer_deleter = [capacity, &alloc](T* ptr) { alloc.deallocate(ptr, capacity); };
  std::unique_ptr<T, decltype(items_buffer_deleter)> items_buffer(alloc.allocate(capacity), items_buffer_deleter);
  const auto num_items = levels[num_levels] - levels[0];
  sd.deserialize(is, &items_buffer.get()[levels[0]], num_items);
  // serde call did not throw, repackage with destrtuctors
  std::unique_ptr<T, items_deleter> items(items_buffer.release(), items_deleter(levels[0], capacity, allocator));
  const bool is_level_zero_sorted = (flags_byte & (1 << flags::IS_LEVEL_ZERO_SORTED)) > 0;
  if (is_single_item) {
    min_item.emplace(items.get()[levels[0]]);
    max_item.emplace(items.get()[levels[0]]);
  }
  if (!is.good())
    throw std::runtime_error("error reading from std::istream");
  return kll_sketch(k, min_k, n, num_levels, std::move(levels), std::move(items), capacity,
      std::move(min_item), std::move(max_item), is_level_zero_sorted, comparator);
}

template<typename T, typename C, typename A>
template<typename SerDe>
kll_sketch<T, C, A> kll_sketch<T, C, A>::deserialize(const void* bytes, size_t size, const SerDe& sd,
    const C& comparator, const A& allocator) {
  ensure_minimum_memory(size, 8);
  const char* ptr = static_cast<const char*>(bytes);
  uint8_t preamble_ints;
  ptr += copy_from_mem(ptr, preamble_ints);
  uint8_t serial_version;
  ptr += copy_from_mem(ptr, serial_version);
  uint8_t family_id;
  ptr += copy_from_mem(ptr, family_id);
  uint8_t flags_byte;
  ptr += copy_from_mem(ptr, flags_byte);
  uint16_t k;
  ptr += copy_from_mem(ptr, k);
  uint8_t m;
  ptr += copy_from_mem(ptr, m);
  ptr += sizeof(uint8_t); // skip unused byte

  check_k(k);
  check_m(m);
  check_preamble_ints(preamble_ints, flags_byte);
  check_serial_version(serial_version);
  check_family_id(family_id);
  ensure_minimum_memory(size, preamble_ints * sizeof(uint32_t));

  const bool is_empty(flags_byte & (1 << flags::IS_EMPTY));
  if (is_empty) return kll_sketch(k, comparator, allocator);

  uint64_t n;
  uint16_t min_k;
  uint8_t num_levels;
  const bool is_single_item(flags_byte & (1 << flags::IS_SINGLE_ITEM)); // used in serial version 2
  const char* end_ptr = static_cast<const char*>(bytes) + size;
  if (is_single_item) {
    n = 1;
    min_k = k;
    num_levels = 1;
  } else {
    ptr += copy_from_mem(ptr, n);
    ptr += copy_from_mem(ptr, min_k);
    ptr += copy_from_mem(ptr, num_levels);
    ptr += sizeof(uint8_t); // skip unused byte
    check_num_levels(num_levels);
  }
  vector_u32 levels(num_levels + 1, 0, allocator);
  const uint32_t capacity(kll_helper::compute_total_capacity(k, m, num_levels));
  if (is_single_item) {
    levels[0] = capacity - 1;
  } else {
    // the last integer in levels_ is not serialized because it can be derived
    ensure_minimum_memory(size, (ptr - static_cast<const char*>(bytes)) + sizeof(levels[0]) * num_levels);
    ptr += copy_from_mem(ptr, levels.data(), sizeof(levels[0]) * num_levels);
  }
  levels[num_levels] = capacity;
  check_levels(levels);
  check_n(n, levels);
  optional<T> min_item;
  optional<T> max_item;
  if (!is_single_item) {
    // Space to deserialize min and max.
    // serde::deserialize expects allocated but not initialized storage.
    typename std::aligned_storage<sizeof(T), alignof(T)>::type tmp_storage;
    T* tmp = reinterpret_cast<T*>(&tmp_storage);

    ptr += sd.deserialize(ptr, end_ptr - ptr, tmp, 1);
    // serde call did not throw, repackage and cleanup
    min_item.emplace(std::move(*tmp));
    tmp->~T();
    ptr += sd.deserialize(ptr, end_ptr - ptr, tmp, 1);
    // serde call did not throw, repackage and cleanup
    max_item.emplace(std::move(*tmp));
    tmp->~T();
  }
  A alloc(allocator);
  auto items_buffer_deleter = [capacity, &alloc](T* ptr) { alloc.deallocate(ptr, capacity); };
  std::unique_ptr<T, decltype(items_buffer_deleter)> items_buffer(alloc.allocate(capacity), items_buffer_deleter);
  const auto num_items = levels[num_levels] - levels[0];
  ptr += sd.deserialize(ptr, end_ptr - ptr, &items_buffer.get()[levels[0]], num_items);
  // serde call did not throw, repackage with destrtuctors
  std::unique_ptr<T, items_deleter> items(items_buffer.release(), items_deleter(levels[0], capacity, allocator));
  const size_t delta = ptr - static_cast<const char*>(bytes);
  if (delta != size) throw std::logic_error("deserialized size mismatch: " + std::to_string(delta) + " != " + std::to_string(size));
  const bool is_level_zero_sorted = (flags_byte & (1 << flags::IS_LEVEL_ZERO_SORTED)) > 0;
  if (is_single_item) {
    min_item.emplace(items.get()[levels[0]]);
    max_item.emplace(items.get()[levels[0]]);
  }
  return kll_sketch(k, min_k, n, num_levels, std::move(levels), std::move(items), capacity,
      std::move(min_item), std::move(max_item), is_level_zero_sorted, comparator);
}

/*
 * Gets the normalized rank error given k and pmf.
 * k - the configuration parameter
 * pmf - if true, returns the "double-sided" normalized rank error for the get_PMF() function.
 * Otherwise, it is the "single-sided" normalized rank error for all the other queries.
 * Constants were derived as the best fit to 99 percentile empirically measured max error in thousands of trials
 */
template<typename T, typename C, typename A>
double kll_sketch<T, C, A>::get_normalized_rank_error(uint16_t k, bool pmf) {
  return pmf
      ? 2.446 / pow(k, 0.9433)
      : 2.296 / pow(k, 0.9723);
}

template<typename T, typename C, typename A>
uint16_t kll_sketch<T, C, A>::get_k_from_epsilon(double epsilon, bool pmf) {
  if (!(epsilon > 0 && epsilon <= 1)) { // this also rejects NaN
    throw std::invalid_argument("epsilon must be > 0 and <= 1: " + std::to_string(epsilon));
  }
  // the inverse of get_normalized_rank_error()
  const double exact_k = pmf
      ? std::pow(2.446 / epsilon, 1 / 0.9433)
      : std::pow(2.296 / epsilon, 1 / 0.9723);
  if (exact_k >= kll_constants::MAX_K) return kll_constants::MAX_K;
  // the nearest integer if within 1 ppm of it, otherwise the next one
  const double nearest = std::round(exact_k);
  const uint16_t k = static_cast<uint16_t>(std::abs(nearest - exact_k) < 1e-6 ? nearest : std::ceil(exact_k));
  return std::max(k, kll_constants::MIN_K);
}

// for deserialization
template<typename T, typename C, typename A>
kll_sketch<T, C, A>::kll_sketch(uint16_t k, uint16_t min_k, uint64_t n, uint8_t num_levels, vector_u32&& levels,
    std::unique_ptr<T, items_deleter> items, uint32_t items_size, optional<T>&& min_item,
    optional<T>&& max_item, bool is_level_zero_sorted, const C& comparator):
comparator_(comparator),
allocator_(levels.get_allocator()),
k_(k),
m_(kll_constants::DEFAULT_M),
min_k_(min_k),
num_levels_(num_levels),
is_level_zero_sorted_(is_level_zero_sorted),
n_(n),
levels_(std::move(levels)),
items_(items.release()),
items_size_(items_size),
min_item_(std::move(min_item)),
max_item_(std::move(max_item)),
sorted_view_(nullptr)
{}

// The following code is only valid in the special case of exactly reaching capacity while updating.
// It cannot be used while merging, while reducing k, or anything else.
template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::compress_while_updating(void) {
  const uint8_t level = find_level_to_compact();

  // It is important to add the new top level right here. Be aware that this operation
  // grows the buffer and shifts the data and also the boundaries of the data and grows the
  // levels array and increments num_levels_
  if (level == (num_levels_ - 1)) {
    add_empty_top_level_to_completely_full_sketch();
  }

  const uint32_t raw_beg = levels_[level];
  const uint32_t raw_lim = levels_[level + 1];
  // +2 is OK because we already added a new top level if necessary
  const uint32_t pop_above = levels_[level + 2] - raw_lim;
  const uint32_t raw_pop = raw_lim - raw_beg;
  const bool odd_pop = kll_helper::is_odd(raw_pop);
  const uint32_t adj_beg = odd_pop ? raw_beg + 1 : raw_beg;
  const uint32_t adj_pop = odd_pop ? raw_pop - 1 : raw_pop;
  const uint32_t half_adj_pop = adj_pop / 2;
  const uint32_t destroy_beg = levels_[0];

  // level zero might not be sorted, so we must sort it if we wish to compact it
  // sort_level_zero() is not used here because of the adjustment for odd number of items
  if ((level == 0) && !is_level_zero_sorted_) {
    std::sort(items_ + adj_beg, items_ + adj_beg + adj_pop, comparator_);
  }
  if (pop_above == 0) {
    kll_helper::randomly_halve_up(items_, adj_beg, adj_pop);
  } else {
    kll_helper::randomly_halve_down(items_, adj_beg, adj_pop);
    kll_helper::merge_sorted_arrays<T, C>(items_, adj_beg, half_adj_pop, raw_lim, pop_above, adj_beg + half_adj_pop, comparator_);
  }
  levels_[level + 1] -= half_adj_pop; // adjust boundaries of the level above
  if (odd_pop) {
    levels_[level] = levels_[level + 1] - 1; // the current level now contains one item
    if (levels_[level] != raw_beg) items_[levels_[level]] = std::move(items_[raw_beg]); // namely this leftover guy
  } else {
    levels_[level] = levels_[level + 1]; // the current level is now empty
  }

  // verify that we freed up half_adj_pop array slots just below the current level
  if (levels_[level] != (raw_beg + half_adj_pop)) throw std::logic_error("compaction error");

  // finally, we need to shift up the data in the levels below
  // so that the freed-up space can be used by level zero
  if (level > 0) {
    const uint32_t amount = raw_beg - levels_[0];
    std::move_backward(items_ + levels_[0], items_ + levels_[0] + amount, items_ + levels_[0] + half_adj_pop + amount);
    for (uint8_t lvl = 0; lvl < level; lvl++) levels_[lvl] += half_adj_pop;
  }
  for (uint32_t i = 0; i < half_adj_pop; i++) items_[i + destroy_beg].~T();
}

template<typename T, typename C, typename A>
uint8_t kll_sketch<T, C, A>::find_level_to_compact() const {
  uint8_t level = 0;
  while (true) {
    if (level >= num_levels_) throw std::logic_error("capacity calculation error");
    const uint32_t pop = levels_[level + 1] - levels_[level];
    const uint32_t cap = kll_helper::level_capacity(k_, num_levels_, level, m_);
    if (pop >= cap) {
      return level;
    }
    level++;
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::add_empty_top_level_to_completely_full_sketch() {
  const uint32_t cur_total_cap = levels_[num_levels_];

  // make sure that we are following a certain growth scheme
  if (levels_[0] != 0) throw std::logic_error("full sketch expected");
  if (items_size_ != cur_total_cap) throw std::logic_error("current capacity mismatch");

  // note that merging MIGHT over-grow levels_, in which case we might not have to grow it here
  const uint8_t new_levels_size = num_levels_ + 2;
  if (levels_.size() < new_levels_size) {
    levels_.reserve(new_levels_size);
  }

  const uint32_t delta_cap = kll_helper::level_capacity(k_, num_levels_ + 1, 0, m_);
  const uint32_t new_total_cap = cur_total_cap + delta_cap;

  // move (and shift) the current data into the new buffer
  auto buf_deleter = [this, new_total_cap](T* ptr) { allocator_.deallocate(ptr, new_total_cap); };
  std::unique_ptr<T, decltype(buf_deleter)> new_buf(allocator_.allocate(new_total_cap), buf_deleter);
  kll_helper::move_construct<T>(items_, 0, cur_total_cap, new_buf.get(), delta_cap, true);
  allocator_.deallocate(items_, items_size_);
  items_ = new_buf.release();
  items_size_ = new_total_cap;

  if (levels_.size() < new_levels_size) {
    levels_.resize(new_levels_size); // within reserved capacity
  }

  // this loop includes the old "extra" index at the top
  for (uint8_t i = 0; i <= num_levels_; i++) {
    levels_[i] += delta_cap;
  }

  if (levels_[num_levels_] != new_total_cap) throw std::logic_error("new capacity mismatch");

  num_levels_++;
  levels_[num_levels_] = new_total_cap; // initialize the new "extra" index at the top
}

// Grows the items buffer of a one-level sketch when it is full and smaller than k.
// Compaction starts only when the buffer is full at k items, so growing does not change the result.
template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::grow_items(uint32_t new_size) {
  const uint32_t delta = new_size - items_size_;
  auto items_deleter = [this, new_size](T* ptr) { allocator_.deallocate(ptr, new_size); };
  std::unique_ptr<T, decltype(items_deleter)> new_items(allocator_.allocate(new_size), items_deleter);
  kll_helper::move_construct<T>(items_, levels_[0], levels_[1], new_items.get(), levels_[0] + delta, true);
  allocator_.deallocate(items_, items_size_);
  items_ = new_items.release();
  items_size_ = new_size;
  levels_[0] += delta;
  levels_[1] += delta;
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::sort_level_zero() {
  if (!is_level_zero_sorted_) {
    std::sort(item_ptr(levels_[0]), item_ptr(levels_[1]), comparator_);
    is_level_zero_sorted_ = true;
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_sorting() const {
  // not checking level 0
  for (uint8_t level = 1; level < num_levels_; ++level) {
    const auto from = item_ptr(levels_[level]);
    const auto to = item_ptr(levels_[level + 1]);
    if (!std::is_sorted(from, to, comparator_)) {
      throw std::logic_error("levels must be sorted");
    }
  }
}

template<typename T, typename C, typename A>
quantiles_sorted_view<T, C, A> kll_sketch<T, C, A>::get_sorted_view() const {
  const_cast<kll_sketch*>(this)->sort_level_zero(); // allow this side effect
  quantiles_sorted_view<T, C, A> view(get_num_retained(), comparator_, allocator_);
  if (is_empty()) return view;
  if (!is_min_retained()) view.add_min(*min_item_);
  for (uint8_t level = 0; level < num_levels_; ++level) {
    const auto from = item_ptr(levels_[level]);
    const auto to = item_ptr(levels_[level + 1]); // exclusive
    view.add(from, to, 1ULL << level);
  }
  view.convert_to_cummulative(*max_item_);
  return view;
}

template<typename T, typename C, typename A>
template<typename O>
void kll_sketch<T, C, A>::merge_higher_levels(O&& other, uint64_t final_n) {
  const uint32_t tmp_num_items = get_num_retained() + other.get_num_retained_above_level_zero();
  A alloc(allocator_);
  auto tmp_items_deleter = [tmp_num_items, &alloc](T* ptr) { alloc.deallocate(ptr, tmp_num_items); }; // no destructor needed
  const std::unique_ptr<T, decltype(tmp_items_deleter)> workbuf(allocator_.allocate(tmp_num_items), tmp_items_deleter);
  const uint8_t ub = kll_helper::ub_on_num_levels(final_n);
  const size_t work_levels_size = ub + 2; // ub+1 does not work
  vector_u32 worklevels(work_levels_size, 0, allocator_);
  vector_u32 outlevels(work_levels_size, 0, allocator_);

  const uint8_t provisional_num_levels = std::max(num_levels_, other.num_levels_);

  // Allocate everything the merge needs before any item is moved out of this sketch,
  // so that an allocation failure leaves this sketch valid.
  // The level sizes after compression depend only on the level sizes before it.
  worklevels[0] = 0;
  worklevels[1] = safe_level_size(0); // the level zero items of other were already inserted into this
  for (uint8_t lvl = 1; lvl < provisional_num_levels; lvl++) {
    worklevels[lvl + 1] = worklevels[lvl] + safe_level_size(lvl) + other.safe_level_size(lvl);
  }
  const kll_helper::compress_result predicted = kll_helper::predict_compress(k_, m_, provisional_num_levels,
      worklevels.data(), outlevels.data());
  // ub can sometimes be much bigger
  if (predicted.final_num_levels > ub) throw std::logic_error("merge error");
  auto new_items_deleter = [&predicted, &alloc](T* ptr) { alloc.deallocate(ptr, predicted.final_capacity); }; // holds no items
  std::unique_ptr<T, decltype(new_items_deleter)> new_items(
      predicted.final_capacity != items_size_ ? allocator_.allocate(predicted.final_capacity) : nullptr, new_items_deleter);
  const size_t new_levels_size = predicted.final_num_levels + 1;
  levels_.reserve(new_levels_size);

  populate_work_arrays(std::forward<O>(other), workbuf.get(), worklevels.data(), provisional_num_levels);

  const kll_helper::compress_result result = kll_helper::general_compress<T, C>(k_, m_, provisional_num_levels, workbuf.get(),
      worklevels.data(), outlevels.data(), is_level_zero_sorted_, comparator_);
  if (result.final_num_levels != predicted.final_num_levels || result.final_capacity != predicted.final_capacity
      || result.final_num_items != predicted.final_num_items) {
    throw std::logic_error("merge error: compression does not match the prediction");
  }

  // now we need to transfer the results back into "this" sketch
  if (new_items) {
    allocator_.deallocate(items_, items_size_);
    items_size_ = result.final_capacity;
    items_ = new_items.release();
  }
  const uint32_t free_space_at_bottom = result.final_capacity - result.final_num_items;
  kll_helper::move_construct<T>(workbuf.get(), outlevels[0], outlevels[0] + result.final_num_items, items_, free_space_at_bottom, true);

  if (levels_.size() < new_levels_size) {
    levels_.resize(new_levels_size); // within the reserved capacity
  }
  const uint32_t offset = free_space_at_bottom - outlevels[0];
  for (uint8_t lvl = 0; lvl < levels_.size(); lvl++) { // includes the "extra" index
    levels_[lvl] = outlevels[lvl] + offset;
  }
  num_levels_ = result.final_num_levels;
}

// This leaves items_ uninitialized (all objects moved out and destroyed).
// worklevels must already hold the level boundaries in workbuf.
// The items of other are copied (or moved) first, the only step that can fail on a throwing copy:
// if one throws, the copies made are destroyed and this sketch is unchanged.
// After that, the items of this sketch are only moved.
template<typename T, typename C, typename A>
template<typename FwdSk>
void kll_sketch<T, C, A>::populate_work_arrays(FwdSk&& other, T* workbuf, const uint32_t* worklevels, uint8_t provisional_num_levels) {
  // the level zero items of other were already inserted into this
  // each level of other goes after the items of this sketch at that level
  uint8_t lvl = 1;
  uint32_t num_constructed = 0; // at level lvl
  try {
    for (; lvl < provisional_num_levels; ++lvl) {
      const uint32_t other_pop = other.safe_level_size(lvl);
      const uint32_t dst = worklevels[lvl] + safe_level_size(lvl);
      for (num_constructed = 0; num_constructed < other_pop; ++num_constructed) {
        new (&workbuf[dst + num_constructed]) T(conditional_forward<FwdSk>(other.items_[other.levels_[lvl] + num_constructed]));
      }
    }
  } catch (...) {
    for (uint8_t l = 1; l <= lvl && l < provisional_num_levels; ++l) {
      const uint32_t dst = worklevels[l] + safe_level_size(l);
      const uint32_t count = l < lvl ? other.safe_level_size(l) : num_constructed;
      for (uint32_t i = 0; i < count; ++i) workbuf[dst + i].~T();
    }
    throw;
  }

  kll_helper::move_construct<T>(items_, levels_[0], levels_[1], workbuf, 0, true);
  for (lvl = 1; lvl < provisional_num_levels; ++lvl) {
    const uint32_t self_pop = safe_level_size(lvl);
    if (self_pop > 0) {
      kll_helper::merge_sorted_arrays_into_gap<T, C>(items_, levels_[lvl], self_pop, workbuf, worklevels[lvl],
          other.safe_level_size(lvl), comparator_);
    }
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::assert_correct_total_weight() const {
  const uint64_t total(kll_helper::sum_the_sample_weights(num_levels_, levels_.data()));
  if (total != n_) {
    throw std::logic_error("Total weight does not match N");
  }
}

template<typename T, typename C, typename A>
uint32_t kll_sketch<T, C, A>::safe_level_size(uint8_t level) const {
  if (level >= num_levels_) return 0;
  return levels_[level + 1] - levels_[level];
}

template<typename T, typename C, typename A>
uint32_t kll_sketch<T, C, A>::get_num_retained_above_level_zero() const {
  if (num_levels_ == 1) return 0;
  return levels_[num_levels_] - levels_[1];
}

template<typename T, typename C, typename A>
bool kll_sketch<T, C, A>::is_min_retained() const {
  for (uint8_t level = 0; level < num_levels_; ++level) {
    const bool level_is_nonempty = levels_[level] < levels_[level + 1];
    if (level_is_nonempty) { // the if exists to skip a potentially expensive comparator run
      // min_item_ is the smallest item of the stream, so min_item_ <= item,
      // and !(min_item_ < item) means that item == min_item_
      if (!comparator_(*min_item_, items_[levels_[level]])) return true;
    }
  }
  return false;
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_k(uint16_t k) {
  if (k < kll_constants::MIN_K) {
    throw std::invalid_argument("Possible corruption: K must be >= " + std::to_string(kll_constants::MIN_K)
        + ": " + std::to_string(k));
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_m(uint8_t m) {
  if (m != kll_constants::DEFAULT_M) {
    throw std::invalid_argument("Possible corruption: M must be " + std::to_string(kll_constants::DEFAULT_M)
        + ": " + std::to_string(m));
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_preamble_ints(uint8_t preamble_ints, uint8_t flags_byte) {
  const bool is_empty(flags_byte & (1 << flags::IS_EMPTY));
  const bool is_single_item(flags_byte & (1 << flags::IS_SINGLE_ITEM));
  if (is_empty || is_single_item) {
    if (preamble_ints != PREAMBLE_INTS_SHORT) {
      throw std::invalid_argument("Possible corruption: preamble ints must be "
          + std::to_string(PREAMBLE_INTS_SHORT) + " for an empty or single item sketch: " + std::to_string(preamble_ints));
    }
  } else {
    if (preamble_ints != PREAMBLE_INTS_FULL) {
      throw std::invalid_argument("Possible corruption: preamble ints must be "
          + std::to_string(PREAMBLE_INTS_FULL) + " for a sketch with more than one item: " + std::to_string(preamble_ints));
    }
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_serial_version(uint8_t serial_version) {
  if (serial_version != SERIAL_VERSION_1 && serial_version != SERIAL_VERSION_2) {
    throw std::invalid_argument("Possible corruption: serial version mismatch: expected "
        + std::to_string(SERIAL_VERSION_1) + " or " + std::to_string(SERIAL_VERSION_2)
        + ", got " + std::to_string(serial_version));
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_family_id(uint8_t family_id) {
  if (family_id != FAMILY) {
    throw std::invalid_argument("Possible corruption: family mismatch: expected "
        + std::to_string(FAMILY) + ", got " + std::to_string(family_id));
  }
}

// a sketch that is not empty retains at least one item and has n from 1 to kll_constants::MAX_N,
// the cap that update() and merge() keep. Compaction keeps the total weight, so n is exactly the sum
// of the retained items' weights, which are 2^level (the same invariant that merge() asserts).
// Level sizes are below 2^32 and n below 2^63, so the sum is compared without forming it
template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_n(uint64_t n, const vector_u32& levels) {
  if (levels.back() == levels.front()) {
    throw std::invalid_argument("Possible corruption: a sketch that is not empty retains no items");
  }
  if (n == 0 || n > kll_constants::MAX_N) {
    throw std::invalid_argument("Possible corruption: n must be from 1 to 2^63 - 1: " + std::to_string(n));
  }
  const auto mismatch = [n]() {
    return std::invalid_argument("Possible corruption: n " + std::to_string(n)
        + " does not match the total weight of the retained items");
  };
  uint64_t remaining = n;
  for (size_t lvl = 0; lvl + 1 < levels.size(); ++lvl) {
    const uint64_t size = levels[lvl + 1] - levels[lvl];
    if (size == 0) continue;
    // at most 61 levels (see kll_helper::int_cap_aux), but the shifts below need lvl < 64
    if (lvl >= 63 || size > (remaining >> lvl)) throw mismatch(); // the weights exceed n
    remaining -= size << lvl;
  }
  if (remaining != 0) throw mismatch(); // the weights fall short of n
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_num_levels(uint8_t num_levels) {
  if (num_levels == 0) {
    throw std::invalid_argument("Possible corruption: number of levels must be > 0");
  }
}

// The last entry is the capacity. Each level must start at or after the previous one,
// so every level lies within the items buffer.
template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::check_levels(const vector_u32& levels) {
  for (size_t i = 1; i < levels.size(); ++i) {
    if (levels[i - 1] > levels[i]) {
      throw std::invalid_argument("Possible corruption: levels[" + std::to_string(i - 1) + "] = "
          + std::to_string(levels[i - 1]) + " > levels[" + std::to_string(i) + "] = " + std::to_string(levels[i]));
    }
  }
}

template <typename T, typename C, typename A>
string<A> kll_sketch<T, C, A>::to_string(bool print_levels, bool print_items) const {
  // Using a temporary stream for implementation here does not comply with AllocatorAwareContainer requirements.
  // The stream does not support passing an allocator instance, and alternatives are complicated.
  std::ostringstream os;
  os << "### KLL sketch summary:" << std::endl;
  os << "   K              : " << k_ << std::endl;
  os << "   min K          : " << min_k_ << std::endl;
  os << "   M              : " << (unsigned int) m_ << std::endl;
  os << "   N              : " << n_ << std::endl;
  os << "   Epsilon        : " << std::setprecision(3) << get_normalized_rank_error(false) * 100 << "%" << std::endl;
  os << "   Epsilon PMF    : " << get_normalized_rank_error(true) * 100 << "%" << std::endl;
  os << "   Empty          : " << (is_empty() ? "true" : "false") << std::endl;
  os << "   Estimation mode: " << (is_estimation_mode() ? "true" : "false") << std::endl;
  os << "   Levels         : " << (unsigned int) num_levels_ << std::endl;
  os << "   Sorted         : " << (is_level_zero_sorted_ ? "true" : "false") << std::endl;
  // a buffer still growing to k items shows the capacity of a full one
  os << "   Capacity items : " << std::max<uint32_t>(items_size_, k_) << std::endl;
  os << "   Retained items : " << get_num_retained() << std::endl;
  if (!is_empty()) {
    os << "   Min item      : " << *min_item_ << std::endl;
    os << "   Max item      : " << *max_item_ << std::endl;
  }
  os << "### End sketch summary" << std::endl;

  if (print_levels) {
    os << "### KLL sketch levels:" << std::endl;
    os << "   index: nominal capacity, actual size" << std::endl;
    for (uint8_t i = 0; i < num_levels_; i++) {
      os << "   " << (unsigned int) i << ": " << kll_helper::level_capacity(k_, num_levels_, i, m_) << ", " << safe_level_size(i) << std::endl;
    }
    os << "### End sketch levels" << std::endl;
  }

  if (print_items) {
    os << "### KLL sketch data:" << std::endl;
    uint8_t level = 0;
    while (level < num_levels_) {
      const uint32_t from_index = levels_[level];
      const uint32_t to_index = levels_[level + 1]; // exclusive
      if (from_index < to_index) {
        os << " level " << (unsigned int) level << ":" << std::endl;
      }
      for (uint32_t i = from_index; i < to_index; i++) {
        os << "   " << items_[i] << std::endl;
      }
      level++;
    }
    os << "### End sketch data" << std::endl;
  }
  return string<A>(os.str().c_str(), allocator_);
}

template <typename T, typename C, typename A>
typename kll_sketch<T, C, A>::const_iterator kll_sketch<T, C, A>::begin() const {
  return kll_sketch<T, C, A>::const_iterator(items_, levels_.data(), num_levels_);
}

template <typename T, typename C, typename A>
typename kll_sketch<T, C, A>::const_iterator kll_sketch<T, C, A>::end() const {
  return kll_sketch<T, C, A>::const_iterator(nullptr, levels_.data(), num_levels_);
}

template<typename T, typename C, typename A>
class kll_sketch<T, C, A>::items_deleter {
  public:
  items_deleter(uint32_t start, uint32_t num, const A& allocator):
    allocator_(allocator), start_(start), num_(num) {}
  void operator() (T* ptr) {
    if (ptr != nullptr) {
      for (uint32_t i = start_; i < num_; ++i) ptr[i].~T();
      allocator_.deallocate(ptr, num_);
    }
  }
  private:
  A allocator_;
  uint32_t start_;
  uint32_t num_;
};

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::setup_sorted_view() const {
  if (sorted_view_ == nullptr) {
    using AllocSortedView = typename std::allocator_traits<A>::template rebind_alloc<quantiles_sorted_view<T, C, A>>;
    AllocSortedView alloc(allocator_);
    auto* ptr = alloc.allocate(1);
    try {
      sorted_view_ = new (ptr) quantiles_sorted_view<T, C, A>(get_sorted_view());
    } catch (...) {
      alloc.deallocate(ptr, 1);
      throw;
    }
  }
}

template<typename T, typename C, typename A>
void kll_sketch<T, C, A>::reset_sorted_view() {
  if (sorted_view_ != nullptr) {
    sorted_view_->~quantiles_sorted_view();
    using AllocSortedView = typename std::allocator_traits<A>::template rebind_alloc<quantiles_sorted_view<T, C, A>>;
    AllocSortedView(allocator_).deallocate(sorted_view_, 1);
    sorted_view_ = nullptr;
  }
}

// kll_sketch::const_iterator implementation

template<typename T, typename C, typename A>
kll_sketch<T, C, A>::const_iterator::const_iterator(const T* items, const uint32_t* levels, const uint8_t num_levels):
items(items), levels(levels), num_levels(num_levels), index(items == nullptr ? levels[num_levels] : levels[0]), level(items == nullptr ? num_levels : 0), weight(1)
{
  // start at the first non-empty level: level zero can be empty after a merge
  while (level < num_levels && levels[level] == levels[level + 1]) {
    ++level;
    weight *= 2;
  }
}

template<typename T, typename C, typename A>
typename kll_sketch<T, C, A>::const_iterator& kll_sketch<T, C, A>::const_iterator::operator++() {
  ++index;
  if (index == levels[level + 1]) { // go to the next non-empty level
    do {
      ++level;
      weight *= 2;
    } while (level < num_levels && levels[level] == levels[level + 1]);
  }
  return *this;
}

template<typename T, typename C, typename A>
typename kll_sketch<T, C, A>::const_iterator kll_sketch<T, C, A>::const_iterator::operator++(int) {
  const_iterator tmp(*this);
  operator++();
  return tmp;
}

template<typename T, typename C, typename A>
bool kll_sketch<T, C, A>::const_iterator::operator==(const const_iterator& other) const {
  return index == other.index;
}

template<typename T, typename C, typename A>
bool kll_sketch<T, C, A>::const_iterator::operator!=(const const_iterator& other) const {
  return !operator==(other);
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::const_iterator::operator*() const -> reference {
  return value_type(items[index], weight);
}

template<typename T, typename C, typename A>
auto kll_sketch<T, C, A>::const_iterator::operator->() const -> pointer {
  return **this;
}

} /* namespace datasketches */

#endif

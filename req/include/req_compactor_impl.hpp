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

#ifndef REQ_COMPACTOR_IMPL_HPP_
#define REQ_COMPACTOR_IMPL_HPP_

#include <stdexcept>
#include <cmath>
#include <algorithm>

#include "count_zeros.hpp"
#include "conditional_forward.hpp"
#include "common_defs.hpp"

namespace datasketches {

template<typename T, typename C, typename A>
req_compactor<T, C, A>::req_compactor(bool hra, uint8_t lg_weight, uint32_t section_size,
    const C& comparator, const A& allocator, bool sorted):
comparator_(comparator),
allocator_(allocator),
lg_weight_(lg_weight),
hra_(hra),
coin_(false),
sorted_(sorted),
section_size_raw_(static_cast<float>(section_size)),
section_size_(section_size),
num_sections_(req_constants::INIT_NUM_SECTIONS),
state_(0),
num_items_(0),
capacity_(0),
items_(nullptr) // allocated on first use, see reserve()
{}

template<typename T, typename C, typename A>
req_compactor<T, C, A>::~req_compactor() {
  destroy_items();
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::destroy_items() {
  if (items_ != nullptr) {
    for (auto it = begin(); it != end(); ++it) (*it).~T();
    allocator_.deallocate(items_, capacity_);
    items_ = nullptr;
  }
}

template<typename T, typename C, typename A>
template<typename O>
void req_compactor<T, C, A>::copy_items(const O& other) {
  if (other.items_ == nullptr) return;
  items_ = allocator_.allocate(capacity_);
  const uint32_t from = hra_ ? capacity_ - num_items_ : 0;
  const uint32_t to = hra_ ? capacity_ : num_items_;
  uint32_t i = from;
  try {
    for (; i < to; ++i) new (items_ + i) T(convert_arg<T>(other.items_[i]));
  } catch (...) {
    // the destructor doesn't run if a constructor throws, so release the items here
    for (uint32_t j = from; j < i; ++j) items_[j].~T();
    allocator_.deallocate(items_, capacity_);
    items_ = nullptr;
    throw;
  }
}

template<typename T, typename C, typename A>
req_compactor<T, C, A>::req_compactor(const req_compactor& other):
comparator_(other.comparator_),
allocator_(other.allocator_),
lg_weight_(other.lg_weight_),
hra_(other.hra_),
coin_(other.coin_),
sorted_(other.sorted_),
section_size_raw_(other.section_size_raw_),
section_size_(other.section_size_),
num_sections_(other.num_sections_),
state_(other.state_),
num_items_(other.num_items_),
capacity_(other.capacity_),
items_(nullptr)
{
  copy_items(other);
}

template<typename T, typename C, typename A>
req_compactor<T, C, A>::req_compactor(req_compactor&& other) noexcept :
comparator_(std::move(other.comparator_)),
allocator_(std::move(other.allocator_)),
lg_weight_(other.lg_weight_),
hra_(other.hra_),
coin_(other.coin_),
sorted_(other.sorted_),
section_size_raw_(other.section_size_raw_),
section_size_(other.section_size_),
num_sections_(other.num_sections_),
state_(other.state_),
num_items_(other.num_items_),
capacity_(other.capacity_),
items_(other.items_)
{
  other.items_ = nullptr;
  other.capacity_ = 0;
  other.num_items_ = 0;
}

template<typename T, typename C, typename A>
req_compactor<T, C, A>& req_compactor<T, C, A>::operator=(const req_compactor& other) {
  req_compactor copy(other);
  std::swap(comparator_, copy.comparator_);
  std::swap(allocator_, copy.allocator_);
  std::swap(lg_weight_, copy.lg_weight_);
  std::swap(hra_, copy.hra_);
  std::swap(coin_, copy.coin_);
  std::swap(sorted_, copy.sorted_);
  std::swap(section_size_raw_, copy.section_size_raw_);
  std::swap(section_size_, copy.section_size_);
  std::swap(num_sections_, copy.num_sections_);
  std::swap(state_, copy.state_);
  std::swap(num_items_, copy.num_items_);
  std::swap(capacity_, copy.capacity_);
  std::swap(items_, copy.items_);
  return *this;
}

template<typename T, typename C, typename A>
req_compactor<T, C, A>& req_compactor<T, C, A>::operator=(req_compactor&& other) {
  std::swap(comparator_, other.comparator_);
  std::swap(allocator_, other.allocator_);
  std::swap(lg_weight_, other.lg_weight_);
  std::swap(hra_, other.hra_);
  std::swap(coin_, other.coin_);
  std::swap(sorted_, other.sorted_);
  std::swap(section_size_raw_, other.section_size_raw_);
  std::swap(section_size_, other.section_size_);
  std::swap(num_sections_, other.num_sections_);
  std::swap(state_, other.state_);
  std::swap(num_items_, other.num_items_);
  std::swap(capacity_, other.capacity_);
  std::swap(items_, other.items_);
  return *this;
}

template<typename T, typename C, typename A>
template<typename TT, typename CC, typename AA>
req_compactor<T, C, A>::req_compactor(const req_compactor<TT, CC, AA>& other, const C& comparator, const A& allocator):
comparator_(comparator),
allocator_(allocator),
lg_weight_(other.lg_weight_),
hra_(other.hra_),
coin_(other.coin_),
sorted_(other.sorted_),
section_size_raw_(other.section_size_raw_),
section_size_(other.section_size_),
num_sections_(other.num_sections_),
state_(other.state_),
num_items_(other.num_items_),
capacity_(other.capacity_),
items_(nullptr)
{
  copy_items(other);
  // the destructor doesn't run if a constructor throws, and the comparator may throw too
  bool items_sorted = true;
  try {
    items_sorted = !sorted_ || std::is_sorted(begin(), end(), comparator_);
  } catch (...) {
    destroy_items();
    throw;
  }
  if (!items_sorted) {
    destroy_items();
    throw std::logic_error("items must be sorted");
  }
}

template<typename T, typename C, typename A>
bool req_compactor<T, C, A>::is_sorted() const {
  return sorted_;
}

template<typename T, typename C, typename A>
uint32_t req_compactor<T, C, A>::get_num_items() const {
  return num_items_;
}

template<typename T, typename C, typename A>
uint32_t req_compactor<T, C, A>::get_nom_capacity() const {
  return req_constants::MULTIPLIER * num_sections_ * section_size_;
}

template<typename T, typename C, typename A>
uint8_t req_compactor<T, C, A>::get_lg_weight() const {
  return lg_weight_;
}

template<typename T, typename C, typename A>
uint64_t req_compactor<T, C, A>::compute_weight(const T& item, bool inclusive) const {
  if (!sorted_) const_cast<req_compactor*>(this)->sort(); // allow sorting as a side effect
  auto it = inclusive ?
      std::upper_bound(begin(), end(), item, comparator_) :
      std::lower_bound(begin(), end(), item, comparator_);
  return std::distance(begin(), it) << lg_weight_;
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::reserve() {
  if (items_ == nullptr) grow(2 * get_nom_capacity());
}

template<typename T, typename C, typename A>
template<typename FwdT>
void req_compactor<T, C, A>::append(FwdT&& item) {
  reserve();
  if (num_items_ == capacity_) {
    // the item may be one of the items of this compactor, which growing destroys,
    // so build it first; a failed copy then leaves the compactor as it was
    T copy(std::forward<FwdT>(item));
    grow(capacity_ + get_nom_capacity());
    const uint32_t i = hra_ ? capacity_ - num_items_ - 1 : num_items_;
    new (items_ + i) T(std::move(copy));
  } else {
    const uint32_t i = hra_ ? capacity_ - num_items_ - 1 : num_items_;
    new (items_ + i) T(std::forward<FwdT>(item));
  }
  ++num_items_;
  if (num_items_ > 1) sorted_ = false;
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::grow(uint32_t new_capacity) {
  T* new_items = allocator_.allocate(new_capacity);
  uint32_t new_i = hra_ ? new_capacity - num_items_ : 0;
  for (auto it = begin(); it != end(); ++it, ++new_i) {
    new (new_items + new_i) T(std::move(*it));
    (*it).~T();
  }
  if (items_ != nullptr) allocator_.deallocate(items_, capacity_);
  items_ = new_items;
  capacity_ = new_capacity;
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::ensure_space(uint32_t num) {
  if (num == 0) return; // nothing to add, so an empty compactor stays unallocated
  reserve();
  if (num_items_ + num > capacity_) grow(num_items_ + num + get_nom_capacity());
}

template<typename T, typename C, typename A>
const T* req_compactor<T, C, A>::begin() const {
  return items_ + (hra_ ? capacity_ - num_items_ : 0);
}

template<typename T, typename C, typename A>
const T* req_compactor<T, C, A>::end() const {
  return items_ + (hra_ ? capacity_ : num_items_);
}

template<typename T, typename C, typename A>
T* req_compactor<T, C, A>::begin() {
  return items_ + (hra_ ? capacity_ - num_items_ : 0);
}

template<typename T, typename C, typename A>
T* req_compactor<T, C, A>::end() {
  return items_ + (hra_ ? capacity_ : num_items_);
}

template<typename T, typename C, typename A>
template<typename FwdC>
void req_compactor<T, C, A>::merge(FwdC&& other) {
  merge_prepare(std::forward<FwdC>(other));
  merge_commit(other);
}

template<typename T, typename C, typename A>
bool req_compactor<T, C, A>::merged_sections(const req_compactor& other, sections& s) const {
  const uint64_t new_state = state_ | other.state_;
  s = get_sections();
  bool more_sections = false;
  while (next_sections(new_state, s)) more_sections = true;
  return more_sections;
}

template<typename T, typename C, typename A>
T* req_compactor<T, C, A>::merge_destination(uint32_t num) {
  return hra_ ? begin() - num : end();
}

template<typename T, typename C, typename A>
template<typename FwdC>
void req_compactor<T, C, A>::merge_prepare(FwdC&& other) {
  // TODO: swap if other is larger?
  if (lg_weight_ != other.lg_weight_) throw std::logic_error("weight mismatch");
  const uint32_t num = other.get_num_items();
  sections new_sections;
  const bool more_sections = merged_sections(other, new_sections);

  // the capacity the sections and the items need, grown the same way as before this was done up front;
  // growing moves the items but changes nothing else
  uint32_t new_capacity = capacity_;
  if (more_sections && new_capacity < 2 * new_sections.nom_capacity()) new_capacity = 2 * new_sections.nom_capacity();
  if (num > 0) {
    if (new_capacity == 0) new_capacity = 2 * new_sections.nom_capacity(); // as reserve() would
    if (num_items_ + num > new_capacity) new_capacity = num_items_ + num + new_sections.nom_capacity();
  }
  if (new_capacity != capacity_) grow(new_capacity);

  // copy (or move) the items of other into the free space; if a copy throws, destroy the copies
  T* from = merge_destination(num);
  uint32_t i = 0;
  try {
    auto other_it = other.begin();
    for (; i < num; ++i, ++other_it) new (from + i) T(conditional_forward<FwdC>(*other_it));
  } catch (...) {
    for (uint32_t j = 0; j < i; ++j) from[j].~T();
    throw;
  }
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::merge_commit(const req_compactor& other) {
  const uint32_t num = other.get_num_items();
  const uint32_t old_num = num_items_;
  const bool was_sorted = sorted_;
  T* from = merge_destination(num);
  T* old_first = hra_ ? from + num : items_;
  sections new_sections;
  if (merged_sections(other, new_sections)) set_sections(new_sections);
  state_ |= other.state_;
  // the copies belong to this compactor from here on, so that a comparator that throws leaks nothing
  num_items_ += num;
  sorted_ = false;
  if (!was_sorted) std::sort(old_first, old_first + old_num, comparator_);
  if (!other.sorted_) std::sort(from, from + num, comparator_);
  if (old_num > 0 && num > 0) std::inplace_merge(begin(), hra_ ? from + num : old_first + old_num, end(), comparator_);
  sorted_ = true;
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::merge_abort(const req_compactor& other) {
  const uint32_t num = other.get_num_items();
  T* from = merge_destination(num);
  for (uint32_t i = 0; i < num; ++i) from[i].~T();
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::sort() {
  if (!sorted_) {
    std::sort(begin(), end(), comparator_);
    sorted_ = true;
  }
}

template<typename T, typename C, typename A>
std::pair<uint32_t, uint32_t> req_compactor<T, C, A>::compact(req_compactor& next) {
  const uint32_t starting_nom_capacity = get_nom_capacity();
  // choose a part of the buffer to compact
  const uint32_t secs_to_compact = std::min<uint32_t>(count_trailing_zeros_in_u64(~state_) + 1, num_sections_);
  auto compaction_range = compute_compaction_range(secs_to_compact);
  if (compaction_range.second - compaction_range.first < 2) throw std::logic_error("compaction range error");
  const auto num = (compaction_range.second - compaction_range.first) / 2;

  // allocate first, so that a failure changes nothing: space in the next level,
  // and the growth that more sections need once the state advances
  next.ensure_space(num);
  sections new_sections = get_sections();
  const bool more_sections = next_sections(state_ + 1, new_sections);
  if (more_sections && capacity_ < 2 * new_sections.nom_capacity()) grow(2 * new_sections.nom_capacity());

  if ((state_ & 1) == 1) { coin_ = !coin_; } // for odd flip coin;
  else { coin_ = random_utils::random_bit(); } // random coin flip

  auto next_middle = hra_ ? next.begin() : next.end();
  auto next_empty = hra_ ? next.begin() - num : next.end();
  promote_evens_or_odds(begin() + compaction_range.first, begin() + compaction_range.second, coin_, next_empty);
  next.num_items_ += num;
  std::inplace_merge(next.begin(), next_middle, next.end(), comparator_);
  for (size_t i = compaction_range.first; i < compaction_range.second; ++i) (*(begin() + i)).~T();
  num_items_ -= compaction_range.second - compaction_range.first;

  ++state_;
  if (more_sections) set_sections(new_sections);
  return std::pair<uint32_t, uint32_t>(
    num,
    get_nom_capacity() - starting_nom_capacity
  );
}

template<typename T, typename C, typename A>
auto req_compactor<T, C, A>::get_sections() const -> sections {
  return sections{section_size_raw_, section_size_, num_sections_};
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::set_sections(const sections& s) {
  section_size_raw_ = s.size_raw;
  section_size_ = s.size;
  num_sections_ = s.num;
}

template<typename T, typename C, typename A>
bool req_compactor<T, C, A>::next_sections(uint64_t state, sections& s) {
  const float ssr = s.size_raw / sqrtf(2);
  const uint32_t ne = nearest_even(ssr);
  if (s.num <= 32 // at most 48 sections, so the shift below stays in range
      && state >= static_cast<uint64_t>(1ULL << (s.num - 1))
      && s.size > req_constants::MIN_K
      && ne >= req_constants::MIN_K) {
    s.size_raw = ssr;
    s.size = ne;
    s.num <<= 1;
    return true;
  }
  return false;
}

template<typename T, typename C, typename A>
std::pair<uint32_t, uint32_t> req_compactor<T, C, A>::compute_compaction_range(uint32_t secs_to_compact) const {
  uint32_t non_compact = get_nom_capacity() / 2 + (num_sections_ - secs_to_compact) * section_size_;
  // make compacted region even
  if (((num_items_ - non_compact) & 1) == 1) ++non_compact;
  const uint32_t low = hra_ ? 0 : non_compact;
  const uint32_t high = hra_ ? num_items_ - non_compact : num_items_;
  return std::pair<uint32_t, uint32_t>(low, high);
}

template<typename T, typename C, typename A>
uint32_t req_compactor<T, C, A>::nearest_even(float value) {
  return static_cast<uint32_t>(round(value / 2)) << 1;
}

template<typename T, typename C, typename A>
void req_compactor<T, C, A>::check_header(uint16_t k, uint8_t level, uint8_t lg_weight, float section_size_raw,
    uint8_t num_sections) {
  // the sketch creates the compactor at level h with lg_weight h
  if (lg_weight != level) {
    throw std::invalid_argument("Possible corruption: compactor " + std::to_string(level) + " has lg_weight "
        + std::to_string(lg_weight));
  }
  // the section size starts at k and shrinks to no less than MIN_K
  // (the first check is false for NaN and keeps nearest_even() in range)
  const uint32_t section_size = (section_size_raw > 0 && section_size_raw <= k + 1) ? nearest_even(section_size_raw) : 0;
  if (section_size < req_constants::MIN_K || section_size > k) {
    throw std::invalid_argument("Possible corruption: section size " + std::to_string(section_size_raw)
        + " is out of range for k " + std::to_string(k));
  }
  // the number of sections starts at 3 and doubles, and must keep 1 << (num_sections - 1) defined
  // the limit uses the raw section size: when that has shrunk to 3, the even section size is 4 and can exceed it
  const uint32_t rounded_section_size = static_cast<uint32_t>(round(section_size_raw));
  if (num_sections < 1 || num_sections > 64 || rounded_section_size * num_sections > static_cast<uint32_t>(k) * k) {
    throw std::invalid_argument("Possible corruption: number of sections " + std::to_string(num_sections)
        + " is out of range for section size " + std::to_string(section_size_raw) + " and k " + std::to_string(k));
  }
}

template<typename T, typename C, typename A>
template<typename InIter, typename OutIter>
void req_compactor<T, C, A>::promote_evens_or_odds(InIter from, InIter to, bool odds, OutIter dst) {
  if (from == to) return;
  InIter i = from;
  if (odds) ++i;
  while (i != to) {
    new (dst) T(std::move(*i));
    ++dst;
    ++i;
    if (i == to) break;
    ++i;
  }
}

// implementation for fixed-size arithmetic types (integral and floating point)
template<typename T, typename C, typename A>
template<typename S, typename TT, typename std::enable_if<std::is_arithmetic<TT>::value, int>::type>
size_t req_compactor<T, C, A>::get_serialized_size_bytes(const S&) const {
  return sizeof(state_) + sizeof(section_size_raw_) + sizeof(lg_weight_) + sizeof(num_sections_) +
      sizeof(uint16_t) + // padding
      sizeof(uint32_t) + // num_items
      sizeof(TT) * num_items_;
}

// implementation for all other types
template<typename T, typename C, typename A>
template<typename S, typename TT, typename std::enable_if<!std::is_arithmetic<TT>::value, int>::type>
size_t req_compactor<T, C, A>::get_serialized_size_bytes(const S& serde) const {
  size_t size = sizeof(state_) + sizeof(section_size_raw_) + sizeof(lg_weight_) + sizeof(num_sections_) +
      sizeof(uint16_t) + // padding
      sizeof(uint32_t); // num_items
  for (auto it = begin(); it != end(); ++it) size += serde.size_of_item(*it);
  return size;
}

template<typename T, typename C, typename A>
template<typename S>
void req_compactor<T, C, A>::serialize(std::ostream& os, const S& serde) const {
  write(os, state_);
  write(os, section_size_raw_);
  write(os, lg_weight_);
  write(os, num_sections_);
  const uint16_t padding = 0;
  write(os, padding);
  write(os, num_items_);
  if (num_items_ > 0) serde.serialize(os, begin(), num_items_); // an empty compactor may have no storage
}

template<typename T, typename C, typename A>
template<typename S>
size_t req_compactor<T, C, A>::serialize(void* dst, size_t capacity, const S& serde) const {
  uint8_t* ptr = static_cast<uint8_t*>(dst);
  const uint8_t* end_ptr = ptr + capacity;
  ptr += copy_to_mem(state_, ptr);
  ptr += copy_to_mem(section_size_raw_, ptr);
  ptr += copy_to_mem(lg_weight_, ptr);
  ptr += copy_to_mem(num_sections_, ptr);
  const uint16_t padding = 0;
  ptr += copy_to_mem(padding, ptr);
  ptr += copy_to_mem(num_items_, ptr);
  if (num_items_ > 0) ptr += serde.serialize(ptr, end_ptr - ptr, begin(), num_items_); // an empty compactor may have no storage
  return ptr - static_cast<uint8_t*>(dst);
}

template<typename T, typename C, typename A>
template<typename S>
req_compactor<T, C, A> req_compactor<T, C, A>::deserialize(std::istream& is, const S& serde,
    const C& comparator, const A& allocator, bool sorted, bool hra, uint16_t k, uint8_t level) {
  auto state = read<decltype(state_)>(is);
  auto section_size_raw = read<decltype(section_size_raw_)>(is);
  auto lg_weight = read<decltype(lg_weight_)>(is);
  auto num_sections = read<decltype(num_sections_)>(is);
  read<uint16_t>(is); // padding
  auto num_items = read<uint32_t>(is);
  if (!is.good()) throw std::runtime_error("error reading from std::istream");
  check_header(k, level, lg_weight, section_size_raw, num_sections);
  auto items = deserialize_items(is, serde, allocator, num_items);
  return req_compactor(hra, lg_weight, sorted, section_size_raw, num_sections, state, std::move(items), num_items,
      comparator, allocator);
}

template<typename T, typename C, typename A>
template<typename S>
req_compactor<T, C, A> req_compactor<T, C, A>::deserialize(std::istream& is, const S& serde,
    const C& comparator, const A& allocator, bool sorted, uint16_t k, uint8_t num_items, bool hra) {
  auto items = deserialize_items(is, serde, allocator, num_items);
  return req_compactor(hra, 0, sorted, k, req_constants::INIT_NUM_SECTIONS, 0, std::move(items), num_items,
      comparator, allocator);
}

template<typename T, typename C, typename A>
template<typename S>
auto req_compactor<T, C, A>::deserialize_items(std::istream& is, const S& serde, const A& allocator, uint32_t num)
-> std::unique_ptr<T, items_deleter> {
  // num is not trusted until the items arrive: read them into a vector that grows as they do,
  // then move them into storage of the exact size
  std::vector<T, A> read_items(allocator);
  deserialize_in_chunks(is, serde, read_items, num);
  if (!is.good()) throw std::runtime_error("error reading from std::istream");
  A alloc(allocator);
  // an empty compactor has no storage
  std::unique_ptr<T, items_deleter> items(num > 0 ? alloc.allocate(num) : nullptr, items_deleter(allocator, false, num));
  uint32_t i = 0;
  try {
    for (; i < num; ++i) new (items.get() + i) T(std::move(read_items[i]));
  } catch (...) {
    for (uint32_t j = 0; j < i; ++j) items.get()[j].~T();
    throw;
  }
  items.get_deleter().set_destroy(true);
  return items;
}

template<typename T, typename C, typename A>
template<typename S>
std::pair<req_compactor<T, C, A>, size_t> req_compactor<T, C, A>::deserialize(const void* bytes, size_t size,
    const S& serde, const C& comparator, const A& allocator, bool sorted, bool hra, uint16_t k, uint8_t level) {
  ensure_minimum_memory(size, sizeof(state_) + sizeof(section_size_raw_) + sizeof(lg_weight_) + sizeof(num_sections_)
      + sizeof(uint16_t) + sizeof(num_items_));
  const char* ptr = static_cast<const char*>(bytes);
  const char* end_ptr = static_cast<const char*>(bytes) + size;

  uint64_t state;
  ptr += copy_from_mem(ptr, state);
  float section_size_raw;
  ptr += copy_from_mem(ptr, section_size_raw);
  uint8_t lg_weight;
  ptr += copy_from_mem(ptr, lg_weight);
  uint8_t num_sections;
  ptr += copy_from_mem(ptr, num_sections);
  ptr += 2; // padding
  uint32_t num_items;
  ptr += copy_from_mem(ptr, num_items);
  check_header(k, level, lg_weight, section_size_raw, num_sections);
  auto pair = deserialize_items(ptr, end_ptr - ptr, serde, allocator, num_items);
  ptr += pair.second;
  return std::pair<req_compactor, size_t>(
      req_compactor(hra, lg_weight, sorted, section_size_raw, num_sections, state, std::move(pair.first), num_items,
          comparator, allocator),
      ptr - static_cast<const char*>(bytes)
  );
}

template<typename T, typename C, typename A>
template<typename S>
std::pair<req_compactor<T, C, A>, size_t> req_compactor<T, C, A>::deserialize(const void* bytes, size_t size,
    const S& serde, const C& comparator, const A& allocator, bool sorted, uint16_t k, uint8_t num_items, bool hra) {
  auto pair = deserialize_items(bytes, size, serde, allocator, num_items);
  return std::pair<req_compactor, size_t>(
      req_compactor(hra, 0, sorted, k, req_constants::INIT_NUM_SECTIONS, 0, std::move(pair.first), num_items,
          comparator, allocator),
      pair.second
  );
}

template<typename T, typename C, typename A>
template<typename S>
auto req_compactor<T, C, A>::deserialize_items(const void* bytes, size_t size, const S& serde, const A& allocator, uint32_t num)
-> std::pair<std::unique_ptr<T, items_deleter>, size_t> {
  const char* ptr = static_cast<const char*>(bytes);
  const char* end_ptr = static_cast<const char*>(bytes) + size;
  // Every serialized item takes at least one byte, so the image cannot hold more items than it has bytes.
  // Checking this before allocating keeps a short image from asking for a large allocation.
  ensure_minimum_memory(size, num);
  A alloc(allocator);
  // an empty compactor has no storage
  std::unique_ptr<T, items_deleter> items(num > 0 ? alloc.allocate(num) : nullptr, items_deleter(allocator, false, num));
  if (num > 0) ptr += serde.deserialize(ptr, end_ptr - ptr, items.get(), num);
  // serde did not throw, enable destructors
  items.get_deleter().set_destroy(true);
  return std::pair<std::unique_ptr<T, items_deleter>, size_t>(
      std::move(items),
      ptr - static_cast<const char*>(bytes)
  );
}


template<typename T, typename C, typename A>
req_compactor<T, C, A>::req_compactor(bool hra, uint8_t lg_weight, bool sorted, float section_size_raw, uint8_t num_sections,
    uint64_t state, std::unique_ptr<T, items_deleter> items, uint32_t num_items, const C& comparator, const A& allocator):
comparator_(comparator),
allocator_(allocator),
lg_weight_(lg_weight),
hra_(hra),
coin_(random_utils::random_bit()),
sorted_(sorted),
section_size_raw_(section_size_raw),
section_size_(nearest_even(section_size_raw)),
num_sections_(num_sections),
state_(state),
num_items_(num_items),
capacity_(num_items),
items_(items.release())
{}

template<typename T, typename C, typename A>
class req_compactor<T, C, A>::items_deleter {
  public:
  items_deleter(const A& allocator, bool destroy, size_t num): allocator_(allocator), destroy_(destroy), num_(num) {}
  void operator() (T* ptr) {
    if (ptr != nullptr) {
      if (destroy_) {
        for (size_t i = 0; i < num_; ++i) {
          ptr[i].~T();
        }
      }
      allocator_.deallocate(ptr, num_);
    }
  }
  void set_destroy(bool destroy) { destroy_ = destroy; }
  private:
  A allocator_;
  bool destroy_;
  size_t num_;
};

} /* namespace datasketches */

#endif

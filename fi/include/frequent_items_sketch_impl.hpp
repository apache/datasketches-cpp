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

#ifndef FREQUENT_ITEMS_SKETCH_IMPL_HPP_
#define FREQUENT_ITEMS_SKETCH_IMPL_HPP_

#include <algorithm>
#include <cstring>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "memory_operations.hpp"

namespace datasketches {

// clang++ seems to require this declaration for CMAKE_BUILD_TYPE='Debug"
template<typename T, typename W, typename H, typename E, typename A>
const uint8_t frequent_items_sketch<T, W, H, E, A>::LG_MIN_MAP_SIZE;

template<typename T, typename W, typename H, typename E, typename A>
frequent_items_sketch<T, W, H, E, A>::frequent_items_sketch(uint8_t lg_max_map_size, uint8_t lg_start_map_size,
    const E& equal, const A& allocator):
total_weight(0),
offset(0),
map(
  std::max(lg_start_map_size, frequent_items_sketch::LG_MIN_MAP_SIZE),
  std::max(lg_max_map_size, frequent_items_sketch::LG_MIN_MAP_SIZE),
  equal,
  allocator
)
{
  if (lg_start_map_size > lg_max_map_size) { throw std::invalid_argument("starting size must not be greater than maximum size"); }
}

template<typename T, typename W, typename H, typename E, typename A>
frequent_items_sketch<T, W, H, E, A>& frequent_items_sketch<T, W, H, E, A>::operator=(const frequent_items_sketch& other) {
  // map first: its copy can throw, and the weights must not change then
  map = other.map;
  total_weight = other.total_weight;
  offset = other.offset;
  return *this;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::update(const T& item, W weight) {
  check_weight(weight);
  if (weight == 0) { return; }
  offset += map.adjust_or_insert(item, weight);
  total_weight += weight;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::update(T&& item, W weight) {
  check_weight(weight);
  if (weight == 0) { return; }
  offset += map.adjust_or_insert(std::move(item), weight);
  total_weight += weight;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::merge(const frequent_items_sketch& other) {
  if (other.is_empty()) { return; }
  const W merged_total_weight = total_weight + other.get_total_weight(); // for correction at the end
  // before the loop, so that the error bound still holds if an update throws, and is not above the
  // total weight; the weight is first, because other can be this sketch
  total_weight += other.offset;
  offset += other.offset;
  for (auto it: other.map) {
    update(it.first, it.second);
  }
  total_weight = merged_total_weight;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::merge(frequent_items_sketch&& other) {
  if (other.is_empty()) { return; }
  const W merged_total_weight = total_weight + other.get_total_weight(); // for correction at the end
  // before the loop, so that the error bound still holds if an update throws, and is not above the
  // total weight; the weight is first, because other can be this sketch
  total_weight += other.offset;
  offset += other.offset;
  for (auto it: other.map) {
    update(std::move(it.first), it.second);
  }
  total_weight = merged_total_weight;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::reset() {
  map = reverse_purge_hash_map<T, W, H, E, A>(LG_MIN_MAP_SIZE, map.get_lg_max_size(), map.get_equal(), map.get_allocator());
  total_weight = 0;
  offset = 0;
}

template<typename T, typename W, typename H, typename E, typename A>
bool frequent_items_sketch<T, W, H, E, A>::is_empty() const {
  // a purge may clear all counters while offset and total_weight remain non-zero;
  // emptiness must mean "no observations", not "no retained items"
  return total_weight == 0;
}

template<typename T, typename W, typename H, typename E, typename A>
uint32_t frequent_items_sketch<T, W, H, E, A>::get_num_active_items() const {
  return map.get_num_active();
}

template<typename T, typename W, typename H, typename E, typename A>
uint32_t frequent_items_sketch<T, W, H, E, A>::get_current_map_capacity() const {
  return map.get_capacity();
}

template<typename T, typename W, typename H, typename E, typename A>
uint32_t frequent_items_sketch<T, W, H, E, A>::get_maximum_map_capacity() const {
  return static_cast<uint32_t>((1ULL << map.get_lg_max_size()) * reverse_purge_hash_map<T, W, H, E, A>::LOAD_FACTOR);
}

template<typename T, typename W, typename H, typename E, typename A>
W frequent_items_sketch<T, W, H, E, A>::get_total_weight() const {
  return total_weight;
}

template<typename T, typename W, typename H, typename E, typename A>
W frequent_items_sketch<T, W, H, E, A>::get_estimate(const T& item) const {
  // if item is tracked estimate = weight + offset, otherwise 0
  const W weight = map.get(item);
  if (weight > 0) { return weight + offset; }
  return 0;
}

template<typename T, typename W, typename H, typename E, typename A>
W frequent_items_sketch<T, W, H, E, A>::get_lower_bound(const T& item) const {
  return map.get(item);
}

template<typename T, typename W, typename H, typename E, typename A>
W frequent_items_sketch<T, W, H, E, A>::get_upper_bound(const T& item) const {
  return map.get(item) + offset;
}

template<typename T, typename W, typename H, typename E, typename A>
W frequent_items_sketch<T, W, H, E, A>::get_maximum_error() const {
  return offset;
}

template<typename T, typename W, typename H, typename E, typename A>
double frequent_items_sketch<T, W, H, E, A>::get_epsilon() const {
  return EPSILON_FACTOR / (1 << map.get_lg_max_size());
}

template<typename T, typename W, typename H, typename E, typename A>
double frequent_items_sketch<T, W, H, E, A>::get_epsilon(uint8_t lg_max_map_size) {
  return EPSILON_FACTOR / (1 << lg_max_map_size);
}

template<typename T, typename W, typename H, typename E, typename A>
double frequent_items_sketch<T, W, H, E, A>::get_apriori_error(uint8_t lg_max_map_size, W estimated_total_weight) {
  return get_epsilon(lg_max_map_size) * estimated_total_weight;
}


template<typename T, typename W, typename H, typename E, typename A>
auto frequent_items_sketch<T, W, H, E, A>::get_frequent_items(frequent_items_error_type err_type) const -> vector_row {
  return get_frequent_items(err_type, get_maximum_error());
}

template<typename T, typename W, typename H, typename E, typename A>
auto frequent_items_sketch<T, W, H, E, A>::get_frequent_items(frequent_items_error_type err_type, W threshold) const -> vector_row {
  vector_row items(map.get_allocator());
  // Below the offset, a listed item can be less frequent than a dropped item.
  threshold = std::max(threshold, offset);
  for (auto it: map) {
    const W lb = it.second;
    const W ub = it.second + offset;
    if ((err_type == NO_FALSE_NEGATIVES && ub > threshold) || (err_type == NO_FALSE_POSITIVES && lb > threshold)) {
      items.push_back(row(&it.first, it.second, offset));
    }
  }
  sort_rows(items);
  return items;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::sort_rows(vector_row& rows) {
  // not std::stable_sort, which takes its buffer from operator new instead of the sketch's allocator
  vector_row buffer(rows.get_allocator());
  // assign() only sizes the buffer, because row has no default constructor. The copied rows are scratch.
  if (rows.size() > INSERTION_SORT_SIZE) buffer.assign(rows.begin(), rows.begin() + rows.size() / 2);
  merge_sort(rows, buffer, 0, rows.size());
}

// Stable sort by estimate in descending order.
// Above INSERTION_SORT_SIZE rows, the buffer must hold at least (end - begin) / 2 rows.
template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::merge_sort(vector_row& rows, vector_row& buffer, size_t begin, size_t end) {
  if (end - begin <= INSERTION_SORT_SIZE) {
    for (size_t i = begin + 1; i < end; ++i) {
      const row r = rows[i];
      size_t j = i;
      for (; j > begin && r.get_estimate() > rows[j - 1].get_estimate(); --j) rows[j] = rows[j - 1];
      rows[j] = r;
    }
    return;
  }
  const size_t mid = begin + (end - begin) / 2;
  merge_sort(rows, buffer, begin, mid);
  merge_sort(rows, buffer, mid, end);
  if (rows[mid - 1].get_estimate() >= rows[mid].get_estimate()) return; // already in order
  std::copy(rows.begin() + begin, rows.begin() + mid, buffer.begin());
  const size_t left_size = mid - begin;
  size_t i = 0;
  size_t j = mid;
  size_t k = begin;
  while (i < left_size && j < end) {
    // on equal estimates the left row goes first
    if (rows[j].get_estimate() > buffer[i].get_estimate()) rows[k++] = rows[j++];
    else rows[k++] = buffer[i++];
  }
  while (i < left_size) rows[k++] = buffer[i++];
}

template<typename T, typename W, typename H, typename E, typename A>
template<typename SerDe>
void frequent_items_sketch<T, W, H, E, A>::serialize(std::ostream& os, const SerDe& sd) const {
  const uint8_t preamble_longs = is_empty() ? PREAMBLE_LONGS_EMPTY : PREAMBLE_LONGS_NONEMPTY;
  write(os, preamble_longs);
  const uint8_t serial_version = SERIAL_VERSION;
  write(os, serial_version);
  const uint8_t family = FAMILY_ID;
  write(os, family);
  const uint8_t lg_max_size = map.get_lg_max_size();
  write(os, lg_max_size);
  const uint8_t lg_cur_size = map.get_lg_cur_size();
  write(os, lg_cur_size);
  const uint8_t flags_byte(
      (is_empty() ? 1 << flags::IS_EMPTY_1 : 0)
    | (is_empty() ? 1 << flags::IS_EMPTY_2 : 0)
  );
  write(os, flags_byte);
  const uint16_t unused16 = 0;
  write(os, unused16);
  if (!is_empty()) {
    const uint32_t num_items = map.get_num_active();
    write(os, num_items);
    const uint32_t unused32 = 0;
    write(os, unused32);
    write(os, total_weight);
    write(os, offset);

    // copy active items and their weights to use batch serialization;
    // the vectors release the copies if a copy or the serde throws.
    // a non-empty sketch can have no active items (e.g. after a purge)
    if (num_items > 0) {
      using AllocW = typename std::allocator_traits<A>::template rebind_alloc<W>;
      std::vector<W, AllocW> weights(map.get_allocator());
      weights.reserve(num_items);
      std::vector<T, A> items(map.get_allocator());
      items.reserve(num_items);
      for (auto it: map) {
        items.push_back(it.first);
        weights.push_back(it.second);
      }
      write(os, weights.data(), sizeof(W) * num_items);
      sd.serialize(os, items.data(), num_items);
    }
  }
}

template<typename T, typename W, typename H, typename E, typename A>
template<typename SerDe>
size_t frequent_items_sketch<T, W, H, E, A>::get_serialized_size_bytes(const SerDe& sd) const {
  if (is_empty()) { return PREAMBLE_LONGS_EMPTY * sizeof(uint64_t); }
  size_t size = PREAMBLE_LONGS_NONEMPTY * sizeof(uint64_t) + map.get_num_active() * sizeof(W);
  for (auto it: map) size += sd.size_of_item(it.first);
  return size;
}

template<typename T, typename W, typename H, typename E, typename A>
template<typename SerDe>
auto frequent_items_sketch<T, W, H, E, A>::serialize(unsigned header_size_bytes, const SerDe& sd) const -> vector_bytes {
  const size_t size = header_size_bytes + get_serialized_size_bytes(sd);
  vector_bytes bytes(size, 0, map.get_allocator());
  uint8_t* ptr = bytes.data() + header_size_bytes;
  uint8_t* end_ptr = bytes.data() + size;

  const uint8_t preamble_longs = is_empty() ? PREAMBLE_LONGS_EMPTY : PREAMBLE_LONGS_NONEMPTY;
  ptr += copy_to_mem(preamble_longs, ptr);
  const uint8_t serial_version = SERIAL_VERSION;
  ptr += copy_to_mem(serial_version, ptr);
  const uint8_t family = FAMILY_ID;
  ptr += copy_to_mem(family, ptr);
  const uint8_t lg_max_size = map.get_lg_max_size();
  ptr += copy_to_mem(lg_max_size, ptr);
  const uint8_t lg_cur_size = map.get_lg_cur_size();
  ptr += copy_to_mem(lg_cur_size, ptr);
  const uint8_t flags_byte(
      (is_empty() ? 1 << flags::IS_EMPTY_1 : 0)
    | (is_empty() ? 1 << flags::IS_EMPTY_2 : 0)
  );
  ptr += copy_to_mem(flags_byte, ptr);
  ptr += sizeof(uint16_t); // unused
  if (!is_empty()) {
    const uint32_t num_items = map.get_num_active();
    ptr += copy_to_mem(num_items, ptr);
    ptr += sizeof(uint32_t); // unused
    ptr += copy_to_mem(total_weight, ptr);
    ptr += copy_to_mem(offset, ptr);

    // copy active items and their weights to use batch serialization;
    // the vectors release the copies if a copy or the serde throws.
    // a non-empty sketch can have no active items (e.g. after a purge)
    if (num_items > 0) {
      using AllocW = typename std::allocator_traits<A>::template rebind_alloc<W>;
      std::vector<W, AllocW> weights(map.get_allocator());
      weights.reserve(num_items);
      std::vector<T, A> items(map.get_allocator());
      items.reserve(num_items);
      for (auto it: map) {
        items.push_back(it.first);
        weights.push_back(it.second);
      }
      ptr += copy_to_mem(weights.data(), ptr, sizeof(W) * num_items);
      const size_t bytes_remaining = end_ptr - ptr;
      ptr += sd.serialize(ptr, bytes_remaining, items.data(), num_items);
    }
  }
  return bytes;
}

template<typename T, typename W, typename H, typename E, typename A>
class frequent_items_sketch<T, W, H, E, A>::items_deleter {
public:
  items_deleter(uint32_t num, bool destroy, const A& allocator):
    allocator_(allocator), num_(num), destroy_(destroy) {}
  void set_destroy(bool destroy) { destroy_ = destroy; }
  void operator() (T* ptr) {
    if (ptr != nullptr) {
      if (destroy_) {
        for (uint32_t i = 0; i < num_; ++i) ptr[i].~T();
      }
      allocator_.deallocate(ptr, num_);
    }
  }
private:
  A allocator_;
  uint32_t num_;
  bool destroy_;
};

template<typename T, typename W, typename H, typename E, typename A>
template<typename SerDe>
frequent_items_sketch<T, W, H, E, A> frequent_items_sketch<T, W, H, E, A>::deserialize(std::istream& is,
    const SerDe& sd, const E& equal, const A& allocator) {
  const auto preamble_longs = read<uint8_t>(is);
  const auto serial_version = read<uint8_t>(is);
  const auto family_id = read<uint8_t>(is);
  const auto lg_max_size = read<uint8_t>(is);
  const auto lg_cur_size = read<uint8_t>(is);
  const auto flags_byte = read<uint8_t>(is);
  read<uint16_t>(is); // unused

  check_preamble_longs(preamble_longs, flags_byte);
  const bool is_empty = preamble_longs == PREAMBLE_LONGS_EMPTY;
  check_serial_version(serial_version);
  check_family_id(family_id);
  check_size(lg_cur_size, lg_max_size);

  if (is_empty) {
    if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
    return frequent_items_sketch(lg_max_size, LG_MIN_MAP_SIZE, equal, allocator);
  }
  const auto num_items = read<uint32_t>(is);
  read<uint32_t>(is); // unused
  const auto total_weight = read<W>(is);
  const auto offset = read<W>(is);
  check_total_weight(total_weight);
  const uint8_t start_lg = start_lg_size(lg_cur_size, num_items);
  // num_items is not trusted until the weights and items arrive:
  // read them into vectors that grow as they do, and only then build the map
  using AllocW = typename std::allocator_traits<A>::template rebind_alloc<W>;
  std::vector<W, AllocW> weights(allocator);
  read_in_chunks(is, weights, num_items);
  if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
  check_weights(weights.data(), num_items, total_weight);
  std::vector<T, A> items(allocator);
  deserialize_in_chunks(is, sd, items, num_items);
  if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
  frequent_items_sketch sketch(lg_max_size, start_lg, equal, allocator);
  for (uint32_t i = 0; i < num_items; i++) {
    sketch.update(std::move(items[i]), weights[i]);
  }
  sketch.total_weight = total_weight;
  sketch.offset = offset;
  if (!is.good()) { throw std::runtime_error("error reading from std::istream"); } 
  return sketch;
}

template<typename T, typename W, typename H, typename E, typename A>
template<typename SerDe>
frequent_items_sketch<T, W, H, E, A> frequent_items_sketch<T, W, H, E, A>::deserialize(const void* bytes, size_t size,
    const SerDe& sd, const E& equal, const A& allocator) {
  ensure_minimum_memory(size, 8);
  const char* ptr = static_cast<const char*>(bytes);
  const char* base = static_cast<const char*>(bytes);
  uint8_t preamble_longs;
  ptr += copy_from_mem(ptr, preamble_longs);
  uint8_t serial_version;
  ptr += copy_from_mem(ptr, serial_version);
  uint8_t family_id;
  ptr += copy_from_mem(ptr, family_id);
  uint8_t lg_max_size;
  ptr += copy_from_mem(ptr, lg_max_size);
  uint8_t lg_cur_size;
  ptr += copy_from_mem(ptr, lg_cur_size);
  uint8_t flags_byte;
  ptr += copy_from_mem(ptr, flags_byte);
  ptr += sizeof(uint16_t); // unused

  check_preamble_longs(preamble_longs, flags_byte);
  const bool is_empty = preamble_longs == PREAMBLE_LONGS_EMPTY;
  check_serial_version(serial_version);
  check_family_id(family_id);
  check_size(lg_cur_size, lg_max_size);
  ensure_minimum_memory(size, preamble_longs * sizeof(uint64_t));

  if (is_empty) return frequent_items_sketch(lg_max_size, LG_MIN_MAP_SIZE, equal, allocator);
  uint32_t num_items;
  ptr += copy_from_mem(ptr, num_items);
  ptr += sizeof(uint32_t); // unused
  W total_weight;
  ptr += copy_from_mem(ptr, total_weight);
  W offset;
  ptr += copy_from_mem(ptr, offset);
  check_total_weight(total_weight);
  frequent_items_sketch sketch(lg_max_size, start_lg_size(lg_cur_size, num_items), equal, allocator);
  {
    ensure_minimum_memory(size, ptr - base + (sizeof(W) * num_items));
    // batch deserialization with intermediate array of items and weights
    using AllocW = typename std::allocator_traits<A>::template rebind_alloc<W>;
    std::vector<W, AllocW> weights(num_items, 0, allocator);
    ptr += copy_from_mem(ptr, weights.data(), sizeof(W) * num_items);
    check_weights(weights.data(), num_items, total_weight);
    A alloc(allocator);
    std::unique_ptr<T, items_deleter> items(alloc.allocate(num_items), items_deleter(num_items, false, alloc));
    const size_t bytes_remaining = size - (ptr - base);
    ptr += sd.deserialize(ptr, bytes_remaining, items.get(), num_items);
    items.get_deleter().set_destroy(true); // serde did not throw, so the items must be constructed
    for (uint32_t i = 0; i < num_items; i++) {
      sketch.update(std::move(items.get()[i]), weights[i]);
    }

    sketch.total_weight = total_weight;
    sketch.offset = offset;
  }
  return sketch;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_preamble_longs(uint8_t preamble_longs, uint8_t flags_byte) {
  if (preamble_longs != PREAMBLE_LONGS_EMPTY && preamble_longs != PREAMBLE_LONGS_NONEMPTY) {
    throw std::invalid_argument("Possible corruption: preamble longs must be " + std::to_string(PREAMBLE_LONGS_EMPTY)
        + " or " + std::to_string(PREAMBLE_LONGS_NONEMPTY) + ": " + std::to_string(preamble_longs));
  }
  const bool empty_flag = (flags_byte & ((1 << flags::IS_EMPTY_1) | (1 << flags::IS_EMPTY_2))) != 0;
  if (empty_flag != (preamble_longs == PREAMBLE_LONGS_EMPTY)) {
    throw std::invalid_argument("Possible corruption: empty flag does not match preamble longs: flags "
        + std::to_string(flags_byte) + ", preamble longs " + std::to_string(preamble_longs));
  }
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_total_weight(W total_weight) {
  // written as !(x > 0) to also reject NaN
  if (!(total_weight > 0)) {
    throw std::invalid_argument("Possible corruption: total weight of a non-empty sketch must be positive");
  }
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_serial_version(uint8_t serial_version) {
  if (serial_version != SERIAL_VERSION) {
    throw std::invalid_argument("Possible corruption: serial version must be " + std::to_string(SERIAL_VERSION) + ": " + std::to_string(serial_version));
  }
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_family_id(uint8_t family_id) {
  if (family_id != FAMILY_ID) {
    throw std::invalid_argument("Possible corruption: family ID must be " + std::to_string(FAMILY_ID) + ": " + std::to_string(family_id));
  }
}

template<typename T, typename W, typename H, typename E, typename A>
uint8_t frequent_items_sketch<T, W, H, E, A>::start_lg_size(uint8_t lg_cur_size, uint32_t num_items) {
  const double load_factor = reverse_purge_hash_map<T, W, H, E, A>::LOAD_FACTOR;
  if (num_items > static_cast<double>(uint64_t(1) << lg_cur_size) * load_factor) {
    throw std::invalid_argument("Possible corruption: number of items exceeds the map capacity: " + std::to_string(num_items));
  }
  // The items are inserted one by one, and the map grows as needed up to its
  // maximum size, so it can start at the size the items need.
  uint8_t lg_size = LG_MIN_MAP_SIZE;
  while (lg_size < lg_cur_size && static_cast<double>(uint64_t(1) << lg_size) * load_factor < num_items) ++lg_size;
  return lg_size;
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_weights(const W* weights, uint32_t num_items, W total_weight) {
  // each item has a positive weight, and together they cannot exceed the total weight
  W sum = 0;
  for (uint32_t i = 0; i < num_items; ++i) {
    if (!(weights[i] > 0) || weights[i] > total_weight - sum) {
      throw std::invalid_argument("Possible corruption: item weights inconsistent with the total weight");
    }
    sum += weights[i];
  }
}

template<typename T, typename W, typename H, typename E, typename A>
void frequent_items_sketch<T, W, H, E, A>::check_size(uint8_t lg_cur_size, uint8_t lg_max_size) {
  if (lg_cur_size > lg_max_size) {
    throw std::invalid_argument("Possible corruption: expected lg_cur_size <= lg_max_size: " + std::to_string(lg_cur_size) + " <= " + std::to_string(lg_max_size));
  }
  if (lg_cur_size < LG_MIN_MAP_SIZE) {
    throw std::invalid_argument("Possible corruption: lg_cur_size must not be less than " + std::to_string(LG_MIN_MAP_SIZE) + ": " + std::to_string(lg_cur_size));
  }
  // Both are shift counts in the map (1 << lg_cur_size is an int); a map of
  // 2^30 slots is already far beyond any sketch in practice.
  if (lg_max_size > 30) {
    throw std::invalid_argument("Possible corruption: lg_max_size must not exceed 30: " + std::to_string(lg_max_size));
  }
}

template<typename T, typename W, typename H, typename E, typename A>
string<A> frequent_items_sketch<T, W, H, E, A>::to_string(bool print_items) const {
  // Using a temporary stream for implementation here does not comply with AllocatorAwareContainer requirements.
  // The stream does not support passing an allocator instance, and alternatives are complicated.
  std::ostringstream os;
  os << "### Frequent items sketch summary:" << std::endl;
  os << "   lg cur map size  : " << (int) map.get_lg_cur_size() << std::endl;
  os << "   lg max map size  : " << (int) map.get_lg_max_size() << std::endl;
  os << "   num active items : " << get_num_active_items() << std::endl;
  os << "   total weight     : " << get_total_weight() << std::endl;
  os << "   max error        : " << get_maximum_error() << std::endl;
  os << "### End sketch summary" << std::endl;
  if (print_items) {
    vector_row items(map.get_allocator());
    for (auto it: map) {
      items.push_back(row(&it.first, it.second, offset));
    }
    sort_rows(items);
    os << "### Items in descending order by estimate" << std::endl;
    os << "   item, estimate, lower bound, upper bound" << std::endl;
    for (auto it: items) {
      os << "   " << it.get_item() << ", " << it.get_estimate() << ", "
         << it.get_lower_bound() << ", " << it.get_upper_bound() << std::endl;
    }
    os << "### End items" << std::endl;
  }
  return string<A>(os.str().c_str(), map.get_allocator());
}

// version for integral signed type
template<typename T, typename W, typename H, typename E, typename A>
template<typename WW, typename std::enable_if<std::is_integral<WW>::value && std::is_signed<WW>::value, int>::type>
void frequent_items_sketch<T, W, H, E, A>::check_weight(WW weight) {
  if (weight < 0) {
    throw std::invalid_argument("weight must be non-negative");
  }
}

// version for integral unsigned type - no-op
template<typename T, typename W, typename H, typename E, typename A>
template<typename WW, typename std::enable_if<std::is_integral<WW>::value && std::is_unsigned<WW>::value, int>::type>
void frequent_items_sketch<T, W, H, E, A>::check_weight(WW) {}

// version for floating point type
template<typename T, typename W, typename H, typename E, typename A>
template<typename WW, typename std::enable_if<std::is_floating_point<WW>::value, int>::type>
void frequent_items_sketch<T, W, H, E, A>::check_weight(WW weight) {
  if (weight < 0) {
    throw std::invalid_argument("weight must be non-negative");
  }
  if (std::isnan(weight)) {
    throw std::invalid_argument("weight must be a valid number");
  }
  if (std::isinf(weight)) {
    throw std::invalid_argument("weight must be finite");
  }
}

}

#endif

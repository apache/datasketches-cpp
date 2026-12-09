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

#ifndef _COUPONHASHSET_INTERNAL_HPP_
#define _COUPONHASHSET_INTERNAL_HPP_

#include "CouponHashSet.hpp"

#include <algorithm>
#include <cstring>
#include <exception>
#include <stdexcept>

namespace datasketches {

template<typename A>
static int32_t find(const uint32_t* array, uint8_t lgArrInts, uint32_t coupon);

template<typename A>
CouponHashSet<A>::CouponHashSet(uint8_t lgConfigK, target_hll_type tgtHllType, const A& allocator)
  : CouponList<A>(lgConfigK, tgtHllType, hll_mode::SET, allocator)
{
  if (lgConfigK <= 7) {
    throw std::invalid_argument("CouponHashSet must be initialized with lgConfigK > 7. Found: "
                                + std::to_string(lgConfigK));
  }
}

template<typename A>
CouponHashSet<A>::CouponHashSet(const CouponHashSet<A>& that, const target_hll_type tgtHllType)
  : CouponList<A>(that, tgtHllType) {}

template<typename A>
std::function<void(HllSketchImpl<A>*)> CouponHashSet<A>::get_deleter() const {
  return [](HllSketchImpl<A>* ptr) {
    CouponHashSet<A>* chs = static_cast<CouponHashSet<A>*>(ptr);
    ChsAlloc chsa(chs->getAllocator());
    chs->~CouponHashSet();
    chsa.deallocate(chs, 1);
  };
}

template<typename A>
uint32_t CouponHashSet<A>::getSerializedArraySize(uint8_t lgK, uint8_t lgArrInts, bool compact, uint32_t couponCount) {
  const uint32_t maxCouponCount = hll_constants::RESIZE_NUMER * (uint32_t(1) << (lgK - 3))
      / hll_constants::RESIZE_DENOM;
  if (couponCount > maxCouponCount) {
    throw std::invalid_argument("CouponHashSet count exceeds the maximum for its precision: " + std::to_string(couponCount));
  }
  if (lgArrInts < hll_constants::LG_INIT_SET_SIZE) {
    lgArrInts = HllUtil<A>::computeLgArrInts(SET, couponCount, lgK);
  }
  if (compact) return couponCount;
  if (lgArrInts > lgK - 3) {
    throw std::invalid_argument("CouponHashSet table size exceeds the maximum for its precision: "
        + std::to_string(lgArrInts));
  }
  const uint32_t capacity = uint32_t(1) << lgArrInts;
  if (couponCount > hll_constants::RESIZE_NUMER * capacity / hll_constants::RESIZE_DENOM) {
    throw std::invalid_argument("CouponHashSet count exceeds the table load limit: " + std::to_string(couponCount));
  }
  return capacity;
}

template<typename A>
void CouponHashSet<A>::checkOccupiedSlots(const vector_int& coupons, uint32_t couponCount) {
  const uint8_t lgArrInts = count_trailing_zeros_in_u32(static_cast<uint32_t>(coupons.size()));
  uint32_t occupied = 0;
  for (uint32_t i = 0; i < coupons.size(); ++i) {
    const uint32_t coupon = coupons[i];
    if (coupon == hll_constants::EMPTY) continue;
    ++occupied;
    if (HllUtil<A>::getValue(coupon) == 0) {
      throw std::invalid_argument("CouponHashSet contains a coupon with no value");
    }
    // each coupon must be where a lookup finds it, which also rules out duplicates
    if (find<A>(coupons.data(), lgArrInts, coupon) != static_cast<int32_t>(i)) {
      throw std::invalid_argument("CouponHashSet contains a misplaced or duplicate coupon");
    }
  }
  if (occupied != couponCount) {
    throw std::invalid_argument("CouponHashSet count does not match the number of occupied slots: "
        + std::to_string(couponCount) + " vs " + std::to_string(occupied));
  }
}

template<typename A>
void CouponHashSet<A>::addCompactCoupon(CouponHashSet& sketch, uint32_t coupon) {
  if (HllUtil<A>::getValue(coupon) == 0) {
    throw std::invalid_argument("CouponHashSet contains a coupon with no value");
  }
  const uint32_t countBefore = sketch.couponCount_;
  // the count limit checked earlier keeps the set from being promoted here
  sketch.couponUpdate(coupon);
  if (sketch.couponCount_ == countBefore) {
    throw std::invalid_argument("CouponHashSet contains a duplicate coupon");
  }
}

template<typename A>
CouponHashSet<A>* CouponHashSet<A>::newSet(const void* bytes, size_t len, const A& allocator) {
  if (len < hll_constants::HASH_SET_INT_ARR_START) { // hard-coded
    throw std::out_of_range("Input data length insufficient to hold CouponHashSet");
  }

  const uint8_t* data = static_cast<const uint8_t*>(bytes);
  if (data[hll_constants::PREAMBLE_INTS_BYTE] != hll_constants::HASH_SET_PREINTS) {
    throw std::invalid_argument("Incorrect number of preInts in input stream");
  }
  if (data[hll_constants::SER_VER_BYTE] != hll_constants::SER_VER) {
    throw std::invalid_argument("Wrong ser ver in input stream");
  }
  if (data[hll_constants::FAMILY_BYTE] != hll_constants::FAMILY_ID) {
    throw std::invalid_argument("Input stream is not an HLL sketch");
  }

  const hll_mode mode = HllSketchImpl<A>::extractCurMode(data[hll_constants::MODE_BYTE]);
  if (mode != SET) {
    throw std::invalid_argument("Calling set constructor with non-set mode data");
  }

  const target_hll_type tgtHllType = HllSketchImpl<A>::extractTgtHllType(data[hll_constants::MODE_BYTE]);

  const uint8_t lgK = data[hll_constants::LG_K_BYTE];
  if (lgK <= 7) {
    throw std::invalid_argument("Attempt to deserialize invalid CouponHashSet with lgConfigK <= 7. Found: "
                                + std::to_string(lgK));
  }
  HllUtil<A>::checkLgK(lgK);
  const uint8_t lgArrInts = data[hll_constants::LG_ARR_BYTE];
  const bool compactFlag = ((data[hll_constants::FLAGS_BYTE] & hll_constants::COMPACT_FLAG_MASK) ? true : false);
  const bool emptyFlag = ((data[hll_constants::FLAGS_BYTE] & hll_constants::EMPTY_FLAG_MASK) ? true : false);

  uint32_t couponCount;
  std::memcpy(&couponCount, data + hll_constants::HASH_SET_COUNT_INT, sizeof(couponCount));
  if (emptyFlag && couponCount != 0) {
    throw std::invalid_argument("CouponHashSet marked empty has a non-zero count: " + std::to_string(couponCount));
  }
  const uint32_t couponsInArray = getSerializedArraySize(lgK, lgArrInts, compactFlag, couponCount);
  const size_t arrayBytes = couponsInArray * sizeof(uint32_t);
  const size_t expectedLength = hll_constants::HASH_SET_INT_ARR_START + arrayBytes;
  if (len < expectedLength) {
    throw std::out_of_range("Byte array too short for sketch. Expected " + std::to_string(expectedLength)
                                + ", found: " + std::to_string(len));
  }

  auto sketch = HllUtil<A>::template newObject<CouponHashSet<A>>(allocator, lgK, tgtHllType, allocator);
  std::unique_ptr<CouponHashSet<A>, std::function<void(HllSketchImpl<A>*)>> ptr(sketch, sketch->get_deleter());

  if (compactFlag) {
    const uint8_t* curPos = data + hll_constants::HASH_SET_INT_ARR_START;
    uint32_t coupon;
    for (uint32_t i = 0; i < couponCount; ++i, curPos += sizeof(coupon)) {
      std::memcpy(&coupon, curPos, sizeof(coupon));
      addCompactCoupon(*sketch, coupon);
    }
  } else {
    sketch->coupons_.resize(couponsInArray);
    std::memcpy(sketch->coupons_.data(), data + hll_constants::HASH_SET_INT_ARR_START, arrayBytes);
    checkOccupiedSlots(sketch->coupons_, couponCount);
    sketch->couponCount_ = couponCount;
  }

  return ptr.release();
}

template<typename A>
CouponHashSet<A>* CouponHashSet<A>::newSet(std::istream& is, const A& allocator) {
  uint8_t listHeader[8];
  read(is, listHeader, sizeof(listHeader));
  if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }

  if (listHeader[hll_constants::PREAMBLE_INTS_BYTE] != hll_constants::HASH_SET_PREINTS) {
    throw std::invalid_argument("Incorrect number of preInts in input stream");
  }
  if (listHeader[hll_constants::SER_VER_BYTE] != hll_constants::SER_VER) {
    throw std::invalid_argument("Wrong ser ver in input stream");
  }
  if (listHeader[hll_constants::FAMILY_BYTE] != hll_constants::FAMILY_ID) {
    throw std::invalid_argument("Input stream is not an HLL sketch");
  }

  hll_mode mode = HllSketchImpl<A>::extractCurMode(listHeader[hll_constants::MODE_BYTE]);
  if (mode != SET) {
    throw std::invalid_argument("Calling set constructor with non-set mode data");
  }

  const target_hll_type tgtHllType = HllSketchImpl<A>::extractTgtHllType(listHeader[hll_constants::MODE_BYTE]);

  const uint8_t lgK = listHeader[hll_constants::LG_K_BYTE];
  if (lgK <= 7) {
    throw std::invalid_argument("Attempt to deserialize invalid CouponHashSet with lgConfigK <= 7. Found: "
                                + std::to_string(lgK));
  }
  HllUtil<A>::checkLgK(lgK);
  const uint8_t lgArrInts = listHeader[hll_constants::LG_ARR_BYTE];
  const bool compactFlag = ((listHeader[hll_constants::FLAGS_BYTE] & hll_constants::COMPACT_FLAG_MASK) ? true : false);
  const bool emptyFlag = ((listHeader[hll_constants::FLAGS_BYTE] & hll_constants::EMPTY_FLAG_MASK) ? true : false);

  uint32_t couponCount;
  read(is, &couponCount, sizeof(couponCount));
  if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
  if (emptyFlag && couponCount != 0) {
    throw std::invalid_argument("CouponHashSet marked empty has a non-zero count: " + std::to_string(couponCount));
  }
  const uint32_t couponsInArray = getSerializedArraySize(lgK, lgArrInts, compactFlag, couponCount);

  auto sketch = HllUtil<A>::template newObject<CouponHashSet<A>>(allocator, lgK, tgtHllType, allocator);
  typedef std::unique_ptr<CouponHashSet<A>, std::function<void(HllSketchImpl<A>*)>> coupon_hash_set_ptr;
  coupon_hash_set_ptr ptr(sketch, sketch->get_deleter());

  if (compactFlag) {
    for (uint32_t i = 0; i < couponCount; ++i) {
      uint32_t coupon;
      read(is, &coupon, sizeof(coupon));
      if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
      addCompactCoupon(*sketch, coupon);
    }
  } else {
    sketch->coupons_.resize(couponsInArray);
    read(is, sketch->coupons_.data(), couponsInArray * sizeof(uint32_t));
    if (!is.good()) { throw std::runtime_error("error reading from std::istream"); }
    checkOccupiedSlots(sketch->coupons_, couponCount);
    sketch->couponCount_ = couponCount;
  }

  return ptr.release();
}

template<typename A>
CouponHashSet<A>* CouponHashSet<A>::copy() const {
  return HllUtil<A>::template newObject<CouponHashSet<A>>(this->getAllocator(), *this);
}

template<typename A>
CouponHashSet<A>* CouponHashSet<A>::copyAs(target_hll_type tgtHllType) const {
  return HllUtil<A>::template newObject<CouponHashSet<A>>(this->getAllocator(), *this, tgtHllType);
}

template<typename A>
HllSketchImpl<A>* CouponHashSet<A>::couponUpdate(uint32_t coupon) {
  const uint8_t lgCouponArrInts = count_trailing_zeros_in_u32(static_cast<uint32_t>(this->coupons_.size()));
  const int32_t index = find<A>(this->coupons_.data(), lgCouponArrInts, coupon);
  if (index >= 0) {
    return this; // found duplicate, ignore
  }
  this->coupons_[~index] = coupon; // found empty
  ++this->couponCount_;
  if (static_cast<size_t>(hll_constants::RESIZE_DENOM * this->couponCount_) > (hll_constants::RESIZE_NUMER * this->coupons_.size())) {
    return growOrPromoteWithRollback(static_cast<uint32_t>(~index));
  }
  return this;
}

template<typename A>
uint32_t CouponHashSet<A>::getMemDataStart() const {
  return hll_constants::HASH_SET_INT_ARR_START;
}

template<typename A>
uint8_t CouponHashSet<A>::getPreInts() const {
  return hll_constants::HASH_SET_PREINTS;
}

template<typename A>
HllSketchImpl<A>* CouponHashSet<A>::growOrPromoteWithRollback(uint32_t index) {
  try {
    const uint8_t lgCouponArrInts = count_trailing_zeros_in_u32(static_cast<uint32_t>(this->coupons_.size()));
    if (lgCouponArrInts == (this->lgConfigK_ - 3)) { // at max size
      return this->promoteHeapListOrSetToHll(*this);
    }
    growHashSet(static_cast<uint8_t>(lgCouponArrInts + 1));
  } catch (...) {
    this->coupons_[index] = hll_constants::EMPTY;
    --this->couponCount_;
    throw;
  }
  return this;
}

template<typename A>
void CouponHashSet<A>::growHashSet(uint8_t tgtLgCoupArrSize) {
  const uint32_t tgtLen = 1 << tgtLgCoupArrSize;
  vector_int coupons_new(tgtLen, 0, this->coupons_.get_allocator());

  const uint32_t srcLen = static_cast<uint32_t>(this->coupons_.size());
  for (uint32_t i = 0; i < srcLen; ++i) { // scan existing array for non-zero values
    const uint32_t fetched = this->coupons_[i];
    if (fetched != hll_constants::EMPTY) {
      const int32_t idx = find<A>(coupons_new.data(), tgtLgCoupArrSize, fetched); // search TGT array
      if (idx < 0) { // found EMPTY
        coupons_new[~idx] = fetched; // insert
        continue;
      }
      throw std::runtime_error("Error: Found duplicate coupon");
    }
  }
  this->coupons_ = std::move(coupons_new);
}

template<typename A>
static int32_t find(const uint32_t* array, uint8_t lgArrInts, uint32_t coupon) {
  const uint32_t arrMask = (1 << lgArrInts) - 1;
  uint32_t probe = coupon & arrMask;
  const uint32_t loopIndex = probe;
  do {
    const uint32_t couponAtIdx = array[probe];
    if (couponAtIdx == hll_constants::EMPTY) {
      return ~probe; //empty
    }
    else if (coupon == couponAtIdx) {
      return probe; //duplicate
    }
    const uint32_t stride = ((coupon & hll_constants::KEY_MASK_26) >> lgArrInts) | 1;
    probe = (probe + stride) & arrMask;
  } while (probe != loopIndex);
  throw std::invalid_argument("Key not found and no empty slots!");
}

}

#endif // _COUPONHASHSET_INTERNAL_HPP_

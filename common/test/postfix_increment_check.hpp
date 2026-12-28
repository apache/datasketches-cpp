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

#ifndef POSTFIX_INCREMENT_CHECK_HPP_
#define POSTFIX_INCREMENT_CHECK_HPP_

#include <cstddef>
#include <type_traits>

#include <catch2/catch.hpp>

namespace datasketches {

// Walks from it to end with it++, and compares each step with ++it on a second iterator.
// The item must also stay valid after the iterator that it++ returned is gone.
template<typename Iterator>
void check_postfix_increment(Iterator it, const Iterator end, size_t expected_num) {
  static_assert(!std::is_reference<decltype(it++)>::value, "it++ must return the iterator by value");
  static_assert(std::is_same<decltype(it++), Iterator>::value, "it++ must return the same type of iterator");
  static_assert(std::is_same<decltype(++it), Iterator&>::value, "++it must return a reference to the iterator");
  Iterator expected(it);
  size_t num = 0;
  while (it != end) {
    const auto item = *it++;
    REQUIRE((item == *expected));
    ++expected;
    REQUIRE((it == expected));
    ++num;
  }
  REQUIRE(num == expected_num);
}

} /* namespace datasketches */

#endif

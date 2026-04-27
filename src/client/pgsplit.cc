/* Copyright (c) 2023-2024 ChinaUnicom
 * fastblock is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "client/pgsplit.h"

namespace fastblock {
namespace client {

// 注意: pgsplit 类的大多数方法都是 inline/constexpr 的，
// 因此不需要在此文件中实现任何东西。
// 此文件的主要目的是确保对象文件存在，便于链接。
// 如有需要，可以在此添加复杂的非内联实现。

}  // namespace client
}  // namespace fastblock
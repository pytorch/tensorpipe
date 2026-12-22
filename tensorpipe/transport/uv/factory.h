/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <memory>

#include <tensorpipe/transport/context.h>

namespace tensorpipe {
namespace transport {
namespace uv {

std::shared_ptr<Context> create();

// On Linux, distribute TCP connections across numLoops I/O threads. Each
// connection remains on its assigned loop. The default transport uses one.
std::shared_ptr<Context> createWithNumLoops(std::size_t numLoops);

} // namespace uv
} // namespace transport
} // namespace tensorpipe

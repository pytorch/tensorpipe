/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <tensorpipe/transport/uv/factory.h>

#include <tensorpipe/transport/context_boilerplate.h>
#include <tensorpipe/transport/uv/connection_impl.h>
#include <tensorpipe/transport/uv/context_impl.h>
#include <tensorpipe/transport/uv/listener_impl.h>

namespace tensorpipe {
namespace transport {
namespace uv {

std::shared_ptr<Context> create() {
  return createWithNumLoops(1);
}

std::shared_ptr<Context> createWithNumLoops(std::size_t numLoops) {
  return std::make_shared<
      ContextBoilerplate<ContextImpl, ListenerImpl, ConnectionImpl>>(numLoops);
}

} // namespace uv
} // namespace transport
} // namespace tensorpipe

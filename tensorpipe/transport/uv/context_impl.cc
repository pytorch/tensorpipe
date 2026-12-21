/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <tensorpipe/transport/uv/context_impl.h>

#include <tensorpipe/transport/uv/connection_impl.h>
#include <tensorpipe/transport/uv/listener_impl.h>
#include <tensorpipe/transport/uv/uv.h>

namespace tensorpipe {
namespace transport {
namespace uv {

namespace {

// Prepend descriptor with transport name so it's easy to
// disambiguate descriptors when debugging.
const std::string kDomainDescriptorPrefix{"uv:"};

std::string generateDomainDescriptor() {
  return kDomainDescriptorPrefix + "*";
}

} // namespace

std::shared_ptr<ContextImpl> ContextImpl::create(std::size_t numLoops) {
  if (numLoops == 0) {
    TP_THROW_EINVAL() << "The UV transport needs at least one I/O loop";
  }
#ifndef __linux__
  if (numLoops > 1) {
    TP_THROW_EINVAL() << "Multiple UV transport I/O loops require Linux";
  }
#endif
  auto context = std::make_shared<ContextImpl>();
  context->workers_.reserve(numLoops - 1);
  for (std::size_t i = 1; i < numLoops; ++i) {
    context->workers_.push_back(std::make_shared<ContextImpl>());
  }
  for (const auto& worker : context->workers_) {
    worker->init();
  }
  return context;
}

ContextImpl::ContextImpl()
    : ContextImplBoilerplate<ContextImpl, ListenerImpl, ConnectionImpl>(
          generateDomainDescriptor()) {}

std::shared_ptr<Connection> ContextImpl::connect(std::string addr) {
  auto& context = workers_.empty()
      ? *this
      : contextFor(nextConnectLoop_.fetch_add(1, std::memory_order_relaxed));
  return context.ContextImplBoilerplate::connect(std::move(addr));
}

void ContextImpl::setId(std::string id) {
  for (std::size_t i = 0; i < workers_.size(); ++i) {
    workers_[i]->setId(id + ".loop" + std::to_string(i + 1));
  }
  ContextImplBoilerplate::setId(std::move(id));
}

ContextImpl& ContextImpl::nextAcceptContext() {
  TP_DCHECK(inLoop());
  return workers_.empty() ? *this : contextFor(nextAcceptLoop_++);
}

ContextImpl& ContextImpl::contextFor(std::size_t index) {
  const auto lane = index % (workers_.size() + 1);
  return lane == 0 ? *this : *workers_[lane - 1];
}

void ContextImpl::handleErrorImpl() {
  // The primary loop has already closed the listeners. All socket handoffs
  // have been queued on the workers before their close operations.
  for (const auto& worker : workers_) {
    worker->close();
  }
  loop_.close();
}

void ContextImpl::joinImpl() {
  loop_.join();
  for (const auto& worker : workers_) {
    worker->join();
  }
}

bool ContextImpl::inLoop() const {
  return loop_.inLoop();
};

void ContextImpl::deferToLoop(std::function<void()> fn) {
  loop_.deferToLoop(std::move(fn));
};

std::unique_ptr<TCPHandle> ContextImpl::createHandle() {
  return std::make_unique<TCPHandle>(loop_.ptr(), loop_);
};

} // namespace uv
} // namespace transport
} // namespace tensorpipe

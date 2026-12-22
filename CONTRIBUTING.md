# Contributing to TensorPipe

We want to make contributing to this project as easy and transparent as
possible.

## Our Development Process

This project's source-of-truth is the version in Facebook's internal codebase,
which is continuously synced with the GitHub mirror using
[ShipIt](https://github.com/facebook/fbshipit). Pull requests on GitHub are
copied over using ImportIt (a companion tool for ShipIt).

## Pull Requests

We actively welcome your pull requests.

1. Fork the repo and create your branch from `main`.
2. If you've added code that should be tested, add tests.
3. If you've changed APIs, update the documentation.
4. Ensure the test suite passes.
5. Make sure your code lints.
6. If you haven't already, complete the Contributor License Agreement ("CLA").

## Contributor License Agreement ("CLA")

In order to accept your pull request, we need you to submit a CLA. You only
need to do this once to work on any of Facebook's open source projects.

Complete your CLA here: <https://code.facebook.com/cla>

## Issues

We use GitHub issues to track public bugs. Please ensure your description is
clear and has sufficient instructions to be able to reproduce the issue.

Facebook has a [bounty program](https://www.facebook.com/whitehat/) for the
safe disclosure of security bugs. In those cases, please go through the process
outlined on that page and do not file a public issue.

## Coding Style

This source code is formatted using `clang-format`, with project-specific rules
recorded in the `.clang-format` file.

## Continuous Integration

CircleCI tests GCC 7, GCC 9, Clang 6, address/thread sanitizers, Linux
bare-metal, macOS, Python bindings, and CUDA 11.8/12.6. GCC 5 and CUDA
9.2--11.1 are no longer in the CI matrix: the project requires C++17 and
the old NVIDIA container tags are no longer available.

ThreadSanitizer uses GCC 9 on a Linux VM, where `setarch -R` disables ASLR
only for the test process. This avoids sanitizer address-mapping failures
without changing host settings or relying on Docker personality permissions.
The standalone check is named `gcc9-tsan` (previously `gcc7-tsan`).
The libnop include directory is a system dependency, so third-party
diagnostics do not become project errors on recent Apple Clang versions.

CMake 3.28.6 is installed with a pinned checksum on Linux, macOS, and
inside CUDA containers. This also avoids CMake 4 removing compatibility
with the bundled GoogleTest's minimum CMake version. GNU C builds on the
updated images retain the vendored libuv format-truncation warning
without treating it as an error; C++ warnings remain errors.

CMA Docker autodetection tests use a digest-pinned Ubuntu 22.04 runtime
(`cimg/base:2024.01`) to match the Linux host's glibc and libstdc++.
Update this runtime alongside the bare-metal build image. Probe startup
failures terminate the tests instead of waiting indefinitely for a socket.
The syscall-denial scenario uses a test-only seccomp profile that returns
`EPERM` for `process_vm_readv`, rather than assuming Docker blocks it by
default. The remaining scenarios and their expected results are unchanged.

CUDA context assertions query process-local primary-context state rather
than NVML's process list, and account for CUDA 12 eagerly initializing
device 0 when a device guard restores it.

The CPU receive test waits to send its payload until the receiver has
returned from posting the receive. This checks nonblocking receive
behavior directly, without assuming that on-demand executors always
invoke callbacks on a different call stack.

GPU jobs retain the multi-GPU resource class and require the repository
to have CircleCI GPU access. Resource/plan rejections and the contributor
CLA cannot be fixed by changing the source code. Changing job names may
also require maintainers to update required checks in branch protection.

## License

By contributing to TensorPipe, you agree that your contributions will be
licensed under the LICENSE.txt file in the root directory of this source tree.

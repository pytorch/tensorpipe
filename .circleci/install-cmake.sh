#!/usr/bin/env bash
set -euo pipefail

case "$(uname -s)" in
  Linux)
    platform=linux-x86_64
    checksum=931e3c0d546ee03ca72bb147ccd9b49e3b6252f765f66bf21b9d165519940458
    cmake_bin="$HOME/.local/cmake/bin"
    ;;
  Darwin)
    platform=macos-universal
    checksum=e992f382a98839aefc9292142699af5d43952e3087509d7671aef0dbeb33e852
    cmake_bin="$HOME/.local/cmake/CMake.app/Contents/bin"
    ;;
  *)
    echo "Unsupported CMake installer platform" >&2
    exit 1
    ;;
esac

archive="cmake-3.28.6-$platform.tar.gz"
tmp_dir=$(mktemp -d)
trap 'rm -f "$tmp_dir/$archive"; rmdir "$tmp_dir"' EXIT
curl --fail --location --silent --show-error --retry 3 \
  "https://github.com/Kitware/CMake/releases/download/v3.28.6/$archive" \
  --output "$tmp_dir/$archive"
(
  cd "$tmp_dir"
  if [ "$platform" = macos-universal ]; then
    echo "$checksum  $archive" | shasum -a 256 --check
  else
    echo "$checksum  $archive" | sha256sum --check
  fi
)
mkdir -p "$HOME/.local/cmake"
tar -xzf "$tmp_dir/$archive" -C "$HOME/.local/cmake" --strip-components=1
if [ -n "${BASH_ENV:-}" ]; then
  printf 'export PATH="%s:$PATH"\n' "$cmake_bin" >> "$BASH_ENV"
fi
"$cmake_bin/cmake" --version

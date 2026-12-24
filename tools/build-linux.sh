#!/bin/bash
# Builds x86_64 Linux in a container (glibc 2.39 or newer) into dist/, ready for install.sh --from dist.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p dist
docker run --rm -v "$PWD":/src:ro -v "$PWD/dist":/out -v ark-gateway-target:/target -v ark-gateway-registry:/root/.cargo/registry ubuntu:24.04 bash -euc '
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq && apt-get install -qq -y rustup gcc libc6-dev gcc-x86-64-linux-gnu libc6-dev-amd64-cross >/dev/null
  rustup --quiet toolchain install stable --no-self-update --profile minimal --target x86_64-unknown-linux-gnu
  export RUSTUP_TOOLCHAIN=stable CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc CARGO_TARGET_DIR=/target
  cd /src && cargo build --release --locked --target x86_64-unknown-linux-gnu 2>&1 | tail -3
  cp /target/x86_64-unknown-linux-gnu/release/ark-gateway /out/'
cp deploy/{ark-gateway.service,gateway.toml,site.example.conf} dist/
ls -l dist

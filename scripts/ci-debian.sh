#!/bin/sh
# CI: starts the container "debian" with Debian 11's compiler and headers (and packages given as
# arguments), the runner's home at the same path, and the exact Go toolchain go.mod names,
# which the runner's own go downloads into the module cache. Then: docker exec debian COMMAND
set -eu
cd "$(dirname "$0")/.."
docker run -d --name debian --network host -v "$HOME:$HOME" -e "HOME=$HOME" -e GOTOOLCHAIN=local \
  -w "$PWD" debian:bullseye-slim sleep infinity
docker exec debian sh -euc "
printf '%s\n' 'deb [check-valid-until=no] http://archive.debian.org/debian bullseye main' 'deb [check-valid-until=no] http://archive.debian.org/debian-security bullseye-security main' > /etc/apt/sources.list
apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates gcc libc6-dev libsystemd-dev pkg-config $*"
goroot=$(GOTOOLCHAIN="go$(sed -n 's/^go //p' go.mod)" go env GOROOT)
docker exec debian ln -s "$goroot/bin/go" "$goroot/bin/gofmt" /usr/local/bin/
docker exec debian go version

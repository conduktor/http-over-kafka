#!/usr/bin/env sh
# Install the `hok` CLI binary from official GitHub Releases with SHA-256 verification.
# Usage:
#   curl -fsSL https://conduktor.github.io/http-over-kafka/install.sh | sh
#   HOK_VERSION=v0.4.0 HOK_INSTALL_DIR="$HOME/.local/bin" sh install.sh
set -eu

REPO="conduktor/http-over-kafka"

uname_s=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$uname_s" in
  linux*)  os="linux" ;;
  darwin*) os="darwin" ;;
  *)
    echo "hok install: unsupported OS '$uname_s' (download Windows binaries from https://github.com/${REPO}/releases)" >&2
    exit 1
    ;;
esac

uname_m=$(uname -m)
case "$uname_m" in
  x86_64|amd64)  arch="amd64" ;;
  arm64|aarch64) arch="arm64" ;;
  *)
    echo "hok install: unsupported CPU architecture '$uname_m'" >&2
    exit 1
    ;;
esac

tag="${HOK_VERSION:-}"
if [ -z "$tag" ]; then
  tag=$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
    | sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
fi
if [ -z "$tag" ]; then
  echo "hok install: unable to resolve latest release tag; set HOK_VERSION=v0.4.0" >&2
  exit 1
fi
case "$tag" in
  v*) ver="${tag#v}" ;;
  *)  ver="$tag"; tag="v${tag}" ;;
esac

archive="hok_${ver}_${os}_${arch}.tar.gz"
base_url="${HOK_RELEASE_BASE_URL:-https://github.com/${REPO}/releases/download/${tag}}"

tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT INT TERM

echo "Downloading ${archive} (${tag})..."
curl -fsSL "${base_url}/${archive}" -o "${tmpdir}/${archive}"
curl -fsSL "${base_url}/checksums.txt" -o "${tmpdir}/checksums.txt"

expected=$(awk -v f="$archive" '{name=$2; sub(/^\*/, "", name); sub(/^\.\//, "", name); if (name == f) print $1}' "${tmpdir}/checksums.txt")
if [ -z "$expected" ]; then
  echo "hok install: checksum entry for ${archive} not found in checksums.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "${tmpdir}/${archive}" | awk '{print $1}')
elif command -v shasum >/dev/null 2>&1; then
  actual=$(shasum -a 256 "${tmpdir}/${archive}" | awk '{print $1}')
else
  echo "hok install: neither sha256sum nor shasum found; refusing unverified install" >&2
  exit 1
fi

if [ "$actual" != "$expected" ]; then
  echo "hok install: SHA-256 mismatch for ${archive} (expected ${expected}, got ${actual})" >&2
  exit 1
fi

tar -xzf "${tmpdir}/${archive}" -C "$tmpdir"

dest_dir="${HOK_INSTALL_DIR:-/usr/local/bin}"
if [ -z "${HOK_INSTALL_DIR:-}" ] && [ ! -w "$dest_dir" ]; then
  dest_dir="${HOME}/.local/bin"
fi
mkdir -p "$dest_dir"
install -m 0755 "${tmpdir}/hok" "${dest_dir}/hok"

echo "Installed hok ${tag} to ${dest_dir}/hok (SHA-256 verified)"
case ":${PATH}:" in
  *":${dest_dir}:"*) ;;
  *) echo "Note: add ${dest_dir} to your PATH: export PATH=\"${dest_dir}:\$PATH\"" ;;
esac

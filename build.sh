#!/bin/sh
# Build hector on Linux (Ubuntu, Debian and others), macOS or FreeBSD.
#
# Sets up a Go toolchain if a suitable one (Go 1.22 or newer) is not already
# installed, then vets, tests and builds bin/hector. Needs only a POSIX
# shell, tar and one of curl, wget or fetch; on a Linux system with none of
# those it installs curl through the package manager.
#
#   ./build.sh               build for this machine
#   ./build.sh --cross       also build every supported platform into bin/
#   ./build.sh --with-sdk    include the AWS SDK backend (--client sdk).
#                            This one needs network access the first time,
#                            to fetch the SDK; the default build does not.
#   ./build.sh --no-test     skip go vet and the unit tests
#   ./build.sh --go 1.25.1   install and use this Go version
#   ./build.sh --help        show this help
#
# Environment:
#   GO_INSTALL_DIR    where Go is installed (default: $HOME/.local/go)
#   GO_VERSION        same as --go
#   GO_ARCHIVE        install Go from this local .tar.gz (air-gapped machines)
#   GO_DOWNLOAD_BASE  download mirror (default: https://dl.google.com/go)

set -eu

MIN_GO_MINOR=22
ROOT=$(cd "$(dirname "$0")" && pwd)
GO_INSTALL_DIR=${GO_INSTALL_DIR:-$HOME/.local/go}
GO_DOWNLOAD_BASE=${GO_DOWNLOAD_BASE:-https://dl.google.com/go}
WANT_GO=${GO_VERSION:-}
GO_ARCHIVE=${GO_ARCHIVE:-}
CROSS=0
TEST=1
WITH_SDK=0
TMP=""

say() { printf '==> %s\n' "$*"; }
die() {
	printf 'build.sh: %s\n' "$*" >&2
	exit 1
}
cleanup() { if [ -n "$TMP" ]; then rm -rf "$TMP"; fi; }
trap cleanup EXIT
trap 'exit 130' INT TERM

usage() { awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"; }

while [ $# -gt 0 ]; do
	case $1 in
	--cross) CROSS=1 ;;
	--no-test) TEST=0 ;;
	--with-sdk) WITH_SDK=1 ;;
	--go)
		[ $# -ge 2 ] || die "--go needs a version, for example --go 1.25.1"
		WANT_GO=$2
		shift
		;;
	--go=*) WANT_GO=${1#--go=} ;;
	-h | --help)
		usage
		exit 0
		;;
	*) die "unknown option $1 (try --help)" ;;
	esac
	shift
done
WANT_GO=${WANT_GO#go}

# ---------------------------------------------------------------- platform
case $(uname -s) in
Linux) HOST_OS=linux ;;
Darwin) HOST_OS=darwin ;;
FreeBSD) HOST_OS=freebsd ;;
*) die "unsupported build host $(uname -s): this script covers Linux, macOS and FreeBSD; on Windows run build.cmd" ;;
esac
case $(uname -m) in
x86_64 | amd64) HOST_ARCH=amd64 ;;
aarch64 | arm64) HOST_ARCH=arm64 ;;
i386 | i486 | i586 | i686) HOST_ARCH=386 ;;
armv6l | armv7l | armv7) HOST_ARCH=armv6l ;;
ppc64le) HOST_ARCH=ppc64le ;;
s390x) HOST_ARCH=s390x ;;
riscv64) HOST_ARCH=riscv64 ;;
loongarch64) HOST_ARCH=loong64 ;;
*) die "unsupported CPU architecture $(uname -m)" ;;
esac
# A shell running under Rosetta on Apple silicon still gets the native toolchain.
if [ "$HOST_OS" = darwin ] && [ "$HOST_ARCH" = amd64 ] &&
	[ "$(sysctl -n hw.optional.arm64 2>/dev/null || echo 0)" = 1 ]; then
	HOST_ARCH=arm64
fi

# ------------------------------------------------------------------- tools
have() { command -v "$1" >/dev/null 2>&1; }

download() { # url file
	if have curl; then
		curl -fsSL --retry 3 -o "$2" "$1"
	elif have wget; then
		wget -q -O "$2" "$1"
	elif have fetch; then
		fetch -q -o "$2" "$1"
	else
		return 127
	fi
}

sha256_of() {
	if have sha256sum; then
		sha256sum "$1" | cut -d ' ' -f 1
	elif have shasum; then
		shasum -a 256 "$1" | cut -d ' ' -f 1
	elif have sha256; then
		sha256 -q "$1"
	elif have openssl; then
		openssl dgst -sha256 "$1" | sed 's/.*= *//'
	else
		die "no SHA-256 tool found (sha256sum, shasum, sha256 or openssl)"
	fi
}

as_root() {
	if [ "$(id -u)" = 0 ]; then
		"$@"
	elif have sudo; then
		sudo "$@"
	else
		die "root is needed to run: $*"
	fi
}

ensure_downloader() {
	if have curl || have wget || have fetch; then return 0; fi
	say "Installing curl, needed to download Go"
	if have apt-get; then
		as_root apt-get update -qq
		as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates curl
	elif have dnf; then
		as_root dnf install -y -q ca-certificates curl
	elif have yum; then
		as_root yum install -y -q ca-certificates curl
	elif have zypper; then
		as_root zypper -n -q install ca-certificates curl
	elif have apk; then
		as_root apk add -q ca-certificates curl
	elif have pacman; then
		as_root pacman -Sy --noconfirm ca-certificates curl
	elif have pkg; then
		as_root pkg install -y curl
	else
		die "no curl, wget or fetch, and no known package manager to install one"
	fi
}

# ---------------------------------------------------------------------- Go
go_version_of() { "$1" version 2>/dev/null | sed -n 's/^go version go\([^ ]*\) .*/\1/p'; }
go_minor_of() { go_version_of "$1" | sed -n 's/^1\.\([0-9][0-9]*\).*/\1/p'; }
go_is_new_enough() {
	minor=$(go_minor_of "$1")
	[ -n "$minor" ] && [ "$minor" -ge "$MIN_GO_MINOR" ]
}

ORIGINAL_GO=$(command -v go 2>/dev/null || true)
GO=""
if [ -n "$WANT_GO" ]; then
	if [ -x "$GO_INSTALL_DIR/bin/go" ] && [ "$(go_version_of "$GO_INSTALL_DIR/bin/go")" = "$WANT_GO" ]; then
		GO=$GO_INSTALL_DIR/bin/go
	fi
elif [ -z "$GO_ARCHIVE" ]; then
	for candidate in "$ORIGINAL_GO" "$GO_INSTALL_DIR/bin/go" /usr/local/go/bin/go; do
		if [ -n "$candidate" ] && [ -x "$candidate" ] && go_is_new_enough "$candidate"; then
			GO=$candidate
			break
		fi
	done
fi

install_go() {
	TMP=$(mktemp -d 2>/dev/null || mktemp -d -t hector)
	if [ -n "$GO_ARCHIVE" ]; then
		[ -f "$GO_ARCHIVE" ] || die "GO_ARCHIVE $GO_ARCHIVE does not exist"
		say "Installing Go from $GO_ARCHIVE"
		cp "$GO_ARCHIVE" "$TMP/go.tar.gz"
	else
		ensure_downloader
		if [ -z "$WANT_GO" ]; then
			say "Looking up the current Go release"
			download "https://go.dev/VERSION?m=text" "$TMP/version" ||
				die "could not reach go.dev; pass --go VERSION or set GO_ARCHIVE"
			WANT_GO=$(sed -n '1s/^go//p' "$TMP/version")
			[ -n "$WANT_GO" ] || die "could not read the current Go version"
		fi
		archive="go$WANT_GO.$HOST_OS-$HOST_ARCH.tar.gz"
		say "Downloading $archive"
		download "$GO_DOWNLOAD_BASE/$archive" "$TMP/go.tar.gz" ||
			die "download failed: $GO_DOWNLOAD_BASE/$archive (check the version and your network)"
		download "$GO_DOWNLOAD_BASE/$archive.sha256" "$TMP/go.sha256" ||
			die "checksum download failed: $GO_DOWNLOAD_BASE/$archive.sha256"
		want=$(tr -d ' \r\n' <"$TMP/go.sha256" | cut -c 1-64)
		got=$(sha256_of "$TMP/go.tar.gz")
		[ "$want" = "$got" ] || die "checksum mismatch for $archive: expected $want, got $got"
		say "Checksum verified"
	fi
	mkdir -p "$TMP/unpacked"
	tar -xzf "$TMP/go.tar.gz" -C "$TMP/unpacked" || die "could not unpack the Go archive"
	[ -x "$TMP/unpacked/go/bin/go" ] || die "the archive does not contain go/bin/go"
	# Never delete a directory that is not a Go installation.
	if [ -e "$GO_INSTALL_DIR" ] && [ ! -x "$GO_INSTALL_DIR/bin/go" ]; then
		die "$GO_INSTALL_DIR exists and is not a Go installation; set GO_INSTALL_DIR to another directory"
	fi
	mkdir -p "$(dirname "$GO_INSTALL_DIR")"
	rm -rf "$GO_INSTALL_DIR"
	mv "$TMP/unpacked/go" "$GO_INSTALL_DIR"
	GO=$GO_INSTALL_DIR/bin/go
	say "Installed Go into $GO_INSTALL_DIR"
}

if [ -z "$GO" ]; then install_go; fi
go_is_new_enough "$GO" || die "$GO is $(go_version_of "$GO"); hector needs Go 1.$MIN_GO_MINOR or newer"
say "Using $("$GO" version)"

# ------------------------------------------------------------------- build
GO_BIN_DIR=$(dirname "$GO")
PATH=$GO_BIN_DIR:$PATH
CGO_ENABLED=0       # static binaries, no C toolchain needed
GOTOOLCHAIN=local   # never switch toolchains behind the script's back
export PATH CGO_ENABLED GOTOOLCHAIN
TAGS=""
if [ "$WITH_SDK" = 1 ]; then
	TAGS="sdk"
	say "Including the AWS SDK backend; fetching its modules if they are not cached"
	"$GO" mod download || die "could not fetch the AWS SDK modules (this step needs network access)"
fi
cd "$ROOT"
VERSION=$(sed -n '1p' VERSION 2>/dev/null || true)
LDFLAGS="-s -w -X main.version=${VERSION:-dev}"

if [ "$TEST" = 1 ]; then
	say "Vetting"
	"$GO" vet -tags "$TAGS" ./...
	say "Testing"
	"$GO" test -tags "$TAGS" ./...
fi

mkdir -p bin
say "Building bin/hector"
"$GO" build -tags "$TAGS" -trimpath -ldflags "$LDFLAGS" -o bin/hector ./cmd/hector

if [ "$CROSS" = 1 ]; then
	for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 freebsd/amd64 freebsd/arm64 windows/amd64 windows/arm64; do
		target_os=${target%/*}
		target_arch=${target#*/}
		ext=""
		if [ "$target_os" = windows ]; then ext=.exe; fi
		say "Building bin/$target_os-$target_arch/hector$ext"
		GOOS=$target_os GOARCH=$target_arch "$GO" build -tags "$TAGS" -trimpath -ldflags "$LDFLAGS" \
			-o "bin/$target_os-$target_arch/hector$ext" ./cmd/hector
	done
fi

say "Done: $ROOT/bin/hector"
./bin/hector version
if [ "$ORIGINAL_GO" != "$GO" ]; then
	# shellcheck disable=SC2016 # $PATH is printed literally on purpose
	printf '\nTo use this Go toolchain directly, add it to your PATH:\n  export PATH="%s:$PATH"\n' "$GO_BIN_DIR"
fi

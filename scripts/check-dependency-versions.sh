#!/usr/bin/env bash
# The dependency audit CI runs: every installed protobuf, abseil and
# rabbitmq-c is at or past the release that fixes its published advisories.
#
# protobus-cpp pins no dependency itself (it builds against the system's
# protobuf and rabbitmq-c), so the audit checks what the build environment
# provides: the Ubuntu packages, by their security-patched package version, or
# the Homebrew formulae, by upstream version.
#
#   rabbitmq-c  CVE-2026-44235, CVE-2026-44236 (fixed in 0.16.0),
#               CVE-2026-59986, CVE-2026-61547 (0.17.0), CVE-2023-35789 (0.14.0);
#               Ubuntu 24.04 backports all five in 0.11.0-1ubuntu0.2.
#   abseil      CVE-2025-0838 (20250127); Ubuntu 24.04: 20220623.1-3.1ubuntu3.2.
#   protobuf    no open advisory against the C++ runtime; Ubuntu 24.04's
#               3.21.12-8.2ubuntu0.4 carries every published fix of its source.
set -euo pipefail

fail=0

if command -v dpkg-query >/dev/null 2>&1; then
  # source package -> first fixed Ubuntu 24.04 version
  declare -A fixed=(
    [librabbitmq]=0.11.0-1ubuntu0.2
    [abseil]=20220623.1-3.1ubuntu3.2
    [protobuf]=3.21.12-8.2ubuntu0.4
  )
  while read -r pkg source version; do
    want=${fixed[$source]:-}
    [ -n "$want" ] || continue
    if dpkg --compare-versions "$version" ge "$want"; then
      echo "ok      $pkg $version (source $source >= $want)"
    else
      echo "VULNERABLE $pkg $version (source $source): upgrade to $want or later"
      fail=1
    fi
  done < <(dpkg-query -W -f='${binary:Package} ${source:Package} ${Version}\n' 2>/dev/null |
           awk '$2 == "librabbitmq" || $2 == "abseil" || $2 == "protobuf"')
fi

if command -v brew >/dev/null 2>&1; then
  check_brew() {
    local formula=$1 want=$2 have
    have=$(brew list --versions "$formula" 2>/dev/null | awk '{print $NF}')
    [ -n "$have" ] || return 0
    if [ "$(printf '%s\n%s\n' "$want" "$have" | sort -V | head -1)" = "$want" ]; then
      echo "ok      $formula $have (>= $want)"
    else
      echo "VULNERABLE $formula $have: upgrade to $want or later"
      fail=1
    fi
  }
  check_brew rabbitmq-c 0.17.0
  check_brew abseil 20250127
fi

exit $fail

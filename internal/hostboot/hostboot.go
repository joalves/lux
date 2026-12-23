// Package hostboot renders what a runner host needs to boot: the
// environment lux-runner starts with, the systemd unit that runs it, and
// the script that downloads its binaries and verifies them against luxd
// (internal/server's /runner/v1/bin/... contract). One source of truth for
// the unit and the fetch script, rendered for EC2 pools (internal/ec2's
// template.userData: ignition, script, env) and for GET
// /runner/v1/bootstrap.sh (static hosts).
package hostboot

import (
	"fmt"
	"strings"
)

// Env is what a runner needs to reach luxd and register. URL and
// HostToken are the only ones every launch needs; HostName defaults to
// the hostname when empty (a static host, or a launch that left it out);
// EC2IMDS is empty outside EC2. Memory is the machine's gross memory in
// bytes (the runner's --memory), when the provider knows it. Nested starts
// the runner with --nested (LUX_NESTED=true): set only for a pool whose
// template opts in. CPUs, Disk and DiskHeadroom (and Memory) are a shaped
// pool's nominal host and disk headroom (--cpus, --disk, --disk-headroom),
// set only for such a pool.
type Env struct {
	URL          string
	HostToken    string
	HostName     string
	EC2IMDS      string
	CPUs         string
	Memory       string
	Disk         string
	DiskHeadroom string
	Nested       bool
}

// pairs are Env's fields as KEY, value, only the ones set: the order
// every rendering (and a human reading one) can rely on.
func (e Env) pairs() [][2]string {
	var out [][2]string
	add := func(k, v string) {
		if v != "" {
			out = append(out, [2]string{k, v})
		}
	}
	add("LUX_URL", e.URL)
	add("LUX_HOST_TOKEN", e.HostToken)
	add("LUX_HOST_NAME", e.HostName)
	add("LUX_EC2_IMDS", e.EC2IMDS)
	add("LUX_RUNNER_CPUS", e.CPUs)
	add("LUX_RUNNER_MEMORY", e.Memory)
	add("LUX_RUNNER_DISK", e.Disk)
	add("LUX_RUNNER_DISK_HEADROOM", e.DiskHeadroom)
	if e.Nested {
		add("LUX_NESTED", "true")
	}
	return out
}

// NestedFromEnv reads LUX_NESTED, which a pool's user data sets for a
// nested-capable template: "" and "false" are off, "true" is on, anything
// else is refused so a typo cannot silently start a host without the
// capability its pool promises.
func NestedFromEnv(v string) (bool, error) {
	switch v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	}
	return false, fmt.Errorf("LUX_NESTED=%q: want true or false", v)
}

// Lines renders KEY=value lines: the "env" userData format (for a custom
// AMI whose own boot script reads them) and /etc/lux/runner.env.
func (e Env) Lines() string {
	var b strings.Builder
	for _, kv := range e.pairs() {
		fmt.Fprintf(&b, "%s=%s\n", kv[0], kv[1])
	}
	return b.String()
}

// InstallDir is where a runner host installs the binaries and the fetch
// script. /usr/local/bin because Fedora CoreOS's SELinux policy labels it
// bin_t; systemd cannot exec from /usr/local/lib (203/EXEC). Unrelated to
// luxd's own runner_bin_dir.
const InstallDir = "/usr/local/bin"

// UnitName is the systemd unit every format installs.
const UnitName = "lux-runner.service"

// Unit is lux-runner.service. ExecStartPre (FetchBinariesScript) updates
// the binaries on every start, including the restart after an exit luxd
// asked for, and appends LUX_PROVIDER_ID to the env file on EC2.
// StartLimitIntervalSec=0 and RestartSec=10s: a luxd outage must not
// exhaust systemd's default start limit and leave the unit dead.
const Unit = `[Unit]
Description=lux runner
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
EnvironmentFile=/etc/lux/runner.env
ExecStartPre=` + FetchBinariesPath + `
ExecStart=` + InstallDir + `/lux-runner --data-dir /var/lib/lux --shim ` + InstallDir + `/lux-shim
Restart=always
RestartSec=10s

[Install]
WantedBy=multi-user.target
`

// WritebackSysctlPath and WritebackSysctl cap a luxd-launched runner host's
// dirty page cache. All Runs share one filesystem and an overlay unmount
// syncs all of it, so under the kernel default (20% of available memory)
// one Run's teardown waits behind every other Run's unwritten data; at
// 256 MiB that wait is about 2s at gp3's 125 MiB/s baseline. Ignition and
// Script install it; Bootstrap does not, since static hosts may run other
// workloads (docs/operations.md, "EC2 pools").
const WritebackSysctlPath = "/etc/sysctl.d/90-lux-writeback.conf"

const WritebackSysctl = `vm.dirty_background_bytes = 67108864
vm.dirty_bytes = 268435456
`

// writebackScript is Script's tail. cloud-init runs after systemd-sysctl has
// applied /etc/sysctl.d, so the file is also loaded here with sysctl -p. A
// host without sysctl (procps) keeps the file for its next boot and still
// boots its runner: the cap is not worth failing a host over.
const writebackScript = `mkdir -p /etc/sysctl.d
cat > ` + WritebackSysctlPath + ` <<'LUX_SYSCTL'
` + WritebackSysctl + `LUX_SYSCTL
if command -v sysctl >/dev/null 2>&1; then
  sysctl -q -p ` + WritebackSysctlPath + ` || echo "lux: warning: could not load ` + WritebackSysctlPath + `; it applies from the next boot" >&2
else
  echo "lux: warning: no sysctl on this host; ` + WritebackSysctlPath + ` applies from the next boot" >&2
fi
`

// FetchBinariesPath is where every format installs FetchBinariesScript.
const FetchBinariesPath = InstallDir + "/lux-fetch-binaries.sh"

// FetchBinariesScript is lux-runner.service's ExecStartPre. It creates
// the "containers" system user and appends its subuid/subgid range if
// absent (the one place both formats do it: Ignition has no "append if
// absent"), then downloads only the binaries whose sha256 differs from
// luxd's manifest, verifies them against it and X-Lux-Sha256, and
// installs the pair together. On any failure it keeps previously
// verified binaries (exit 0) rather than leave the unit dead.
const FetchBinariesScript = `#!/bin/bash
[ -n "${BASH_VERSION:-}" ] || { echo "lux: fetch-binaries.sh needs bash, not sh" >&2; exit 1; }
set -uo pipefail

install_dir="` + InstallDir + `"

# Podman 6 reads the range through libsubid, which finds nothing unless
# "containers" is also a real user (Podman 5 read /etc/subuid directly).
if ! getent passwd containers >/dev/null; then
  gid=(); getent group containers >/dev/null && gid=(--gid containers)
  useradd --system --no-create-home --shell /sbin/nologin "${gid[@]}" containers \
    || echo "lux: could not create user containers; Podman 6 --userns=auto will fail" >&2
fi
grep -q '^containers:' /etc/subuid 2>/dev/null || echo '` + SubuidRange + `' >> /etc/subuid
grep -q '^containers:' /etc/subgid 2>/dev/null || echo '` + SubuidRange + `' >> /etc/subgid

warn_and_keep_running() {
  echo "lux: $1" >&2
  if [ -x "$install_dir/lux-runner" ] && [ -x "$install_dir/lux-shim" ] \
     && [ -f "$install_dir/.lux-installed-sha256" ]; then
    echo "lux: keeping the already-installed, previously verified binaries" >&2
    exit 0
  fi
  echo "lux: no verified binaries installed; cannot start" >&2
  exit 1
}

arch=$(uname -m)
case "$arch" in
  aarch64|arm64) larch=arm64 ;;
  x86_64|amd64)  larch=amd64 ;;
  *) echo "lux: unsupported architecture $arch" >&2; exit 1 ;;
esac

mkdir -p "$install_dir"
curl_retry() { curl -fsS --retry 5 --retry-connrefused --retry-delay 2 "$@"; }

manifest=$(curl_retry -H "Authorization: Bearer $LUX_HOST_TOKEN" "$LUX_URL/runner/v1/bin/manifest") \
  || warn_and_keep_running "fetching the manifest failed"

sha_for() {
  # {"linux-arm64": {"lux-runner": "<sha>", ...}, ...} without a JSON tool:
  # find the "linux-$larch" object, then the "$1" key inside it.
  printf '%s' "$manifest" | tr -d '\n' | grep -o "\"linux-$larch\"[^}]*}" \
    | grep -o "\"$1\"[[:space:]]*:[[:space:]]*\"[a-f0-9]*\"" | grep -o '[a-f0-9]\{64\}'
}

staged=()
cleanup() { [ ${#staged[@]} -eq 0 ] || rm -f "${staged[@]}"; }
trap cleanup EXIT

for bin in lux-runner lux-shim; do
  want=$(sha_for "$bin")
  if [ -z "$want" ]; then
    warn_and_keep_running "luxd's manifest has no $bin for linux-$larch"
  fi
  have=""
  [ -x "$install_dir/$bin" ] && have=$(sha256sum "$install_dir/$bin" | awk '{print $1}')
  if [ "$have" = "$want" ]; then
    continue  # already current: nothing to download
  fi
  tmp=$(mktemp "$install_dir/.$bin.XXXXXX")
  staged+=("$tmp")
  url="$LUX_URL/runner/v1/bin/linux-$larch/$bin"
  headers=$(mktemp)
  curl_retry -H "Authorization: Bearer $LUX_HOST_TOKEN" -D "$headers" -o "$tmp" "$url" \
    || warn_and_keep_running "downloading $bin failed"
  got_header=$(tr -d '\r' < "$headers" | awk -F': ' 'BEGIN{IGNORECASE=1} tolower($1)=="x-lux-sha256"{print tolower($2)}')
  rm -f "$headers"
  got=$(sha256sum "$tmp" | awk '{print $1}')
  if [ "$got" != "$want" ] || [ "$got_header" != "$want" ]; then
    warn_and_keep_running "sha256 mismatch downloading $bin (got $got, want $want)"
  fi
  chmod 0755 "$tmp"
done

# Atomic install: both staged files (if any were downloaded) rename into
# place together, so a process between here and ExecStart never sees one
# new binary next to one old one.
for tmp in "${staged[@]:-}"; do
  [ -z "$tmp" ] && continue
  bin=$(basename "$tmp" | sed 's/^\.//; s/\.[^.]*$//')
  mv -f "$tmp" "$install_dir/$bin"
done
staged=()
sha256sum "$install_dir/lux-runner" "$install_dir/lux-shim" > "$install_dir/.lux-installed-sha256"

if [ -n "${LUX_EC2_IMDS:-}" ] && ! grep -q '^LUX_PROVIDER_ID=' /etc/lux/runner.env 2>/dev/null; then
  token=$(curl_retry -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 21600' "$LUX_EC2_IMDS/latest/api/token")
  id=$(curl_retry -H "X-aws-ec2-metadata-token: $token" "$LUX_EC2_IMDS/latest/meta-data/instance-id")
  printf 'LUX_PROVIDER_ID=%s\n' "$id" >> /etc/lux/runner.env
fi
`

// SubuidRange is the range the runner's --userns=auto allocates from (see
// docs/operations.md "Host requirements"); appended to /etc/subuid and
// /etc/subgid, never replacing what a distro already put there.
const SubuidRange = "containers:2147483647:2147483648"

// Render builds a host's user data in format ("" defaults to "ignition").
func Render(format string, env Env) ([]byte, error) {
	switch format {
	case "", "ignition":
		return Ignition(env)
	case "script":
		return []byte(Script(env)), nil
	case "env":
		return []byte(env.Lines()), nil
	default:
		return nil, fmt.Errorf("hostboot: unknown userData format %q", format)
	}
}

// ValidUserData reports whether Render accepts v: checked when a pool is
// set, so a typo is refused there rather than surfacing as a boot failure
// no one is watching for.
func ValidUserData(v string) bool {
	_, err := Render(v, Env{})
	return err == nil
}

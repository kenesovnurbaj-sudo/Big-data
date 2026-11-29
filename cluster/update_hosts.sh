#!/usr/bin/env bash
# Write the three cluster aliases into /etc/hosts (between markers). Run with sudo
# on EVERY laptop whenever an IP in cluster/cluster.env changes:
#   sudo ./cluster/update_hosts.sh
# WSL2: also put "[network] generateHosts = false" into /etc/wsl.conf.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
[[ $EUID -eq 0 ]] || die "run with sudo"

HOSTS=/etc/hosts
cp "$HOSTS" "$HOSTS.newslens.bak"
tmp="$(mktemp)"
sed '/# >>> newslens hosts >>>/,/# <<< newslens hosts <<</d' "$HOSTS" > "$tmp"

# The alias must NEVER point to 127.x — strip it from loopback lines (keeps localhost).
for h in $(all_hosts); do
  NL_H="$h" perl -pi -e 'if (/^\s*127\./) { s/[ \t]+\Q$ENV{NL_H}\E(?=[ \t]|$)//g }' "$tmp"
done

cat >> "$tmp" <<EOF
# >>> newslens hosts >>>
$MASTER_IP  $MASTER_HOST
$WORKER1_IP  $WORKER1_HOST
$WORKER2_IP  $WORKER2_HOST
# <<< newslens hosts <<<
EOF
cat "$tmp" > "$HOSTS"; rm -f "$tmp"

if [[ "$(uname -s)" == "Darwin" ]]; then
  dscacheutil -flushcache || true
  killall -HUP mDNSResponder 2>/dev/null || true
fi
info "/etc/hosts updated:"
sed -n '/# >>> newslens hosts >>>/,/# <<< newslens hosts <<</p' "$HOSTS"

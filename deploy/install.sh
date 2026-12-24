#!/bin/bash
# Installs or updates the gateway, and the Apache site if there is a <name>.conf here. Run from this folder with sudo.
set -euo pipefail
cd "$(dirname "$0")"
[ "$(id -u)" = 0 ] || { echo "Run with sudo"; exit 1; }

if [ "${1:-}" != --apache-only ]; then
  install -m 755 ark-gateway /usr/local/bin/ark-gateway.new
  mv /usr/local/bin/ark-gateway.new /usr/local/bin/ark-gateway
  [ -e /etc/ark-gateway.toml ] || install -m 644 gateway.toml /etc/ark-gateway.toml
  install -m 644 ark-gateway.service /etc/systemd/system/ark-gateway.service
  systemctl daemon-reload
  systemctl enable -q ark-gateway
  systemctl restart ark-gateway
  for _ in $(seq 30); do curl -fs -m 2 http://127.0.0.1:8470/v1/health >/dev/null && break; sleep 1; done
  curl -fsS -m 2 http://127.0.0.1:8470/v1/health || { journalctl -u ark-gateway -n 20 --no-pager; exit 1; }
  echo
fi

conf=$(ls -- *.conf 2>/dev/null | grep -vx site.example.conf || true)
[ -n "$conf" ] || { echo "Installed (no Apache site)"; exit 0; }
[ "$(wc -l <<<"$conf")" = 1 ] || { echo "Keep one site file here, not several:" $conf; exit 1; }
name=${conf%.conf}
host=$(awk '$1 == "ServerName" { print $2; exit }' "$conf")
[[ $host =~ ^[A-Za-z0-9.-]+$ ]] || { echo "No ServerName in $conf"; exit 1; }

# the site, and its name in the shared http -> https redirect (default.conf), if there is one
sites=/etc/apache2/sites-available
old=$(mktemp -d)
trap 'rm -rf "$old"' EXIT
for f in default.conf "$conf"; do [ ! -e "$sites/$f" ] || cp -p "$sites/$f" "$old/"; done
install -m 644 "$conf" "$sites/$conf"
if [ -e "$sites/default.conf" ] && ! grep -qE "^\s*ServerAlias\s(.*\s)?${host//./\\.}(\s|$)" "$sites/default.conf"; then
  sed -i "0,/^    ServerAlias .*/s//&\n    ServerAlias $host/" "$sites/default.conf"
  grep -q "ServerAlias $host" "$sites/default.conf" || echo "No redirect list in default.conf: redirect http for $host yourself"
fi
a2ensite -q "$name" >/dev/null
if ! apache2ctl configtest 2>"$old/check"; then
  cat "$old/check"
  [ ! -e "$old/default.conf" ] || cp -p "$old/default.conf" "$sites/default.conf"
  if [ -e "$old/$conf" ]; then cp -p "$old/$conf" "$sites/$conf"; else a2dissite -q "$name" >/dev/null; rm "$sites/$conf"; fi
  echo "Apache rejected the site; its files were put back"
  exit 1
fi
systemctl reload apache2
echo "Installed"

#!/usr/bin/env bash
# Installs or updates ark-gateway on x86_64 Linux for an ARK Core v3 node, from its newest GitHub release.
#
#   curl -fsSL https://raw.githubusercontent.com/geopsllc/ark-gateway/corev3/install.sh | sudo bash
#
# Options (after `sudo bash -s --`):
#   --version core-v0.1.0   a specific release
#   --from DIR         install from an unpacked release or a local build, no download
#   --site FILE        also install this Apache site (see site.example.conf)
#
# Your config and data are kept. An update that does not get healthy is undone.
set -euo pipefail

# in a function, so `curl | bash` has read all of it before anything runs
main() {
  REPO=geopsllc/ark-gateway BIN=/usr/local/bin/ark-gateway UNIT=/etc/systemd/system/ark-gateway.service CONFIG=/etc/ark-gateway.toml
  RELEASE=latest FROM="" SITE=""
  say() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
  die() { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }
  while [ $# -gt 0 ]; do
    case "$1" in
      --version) RELEASE=${2:?--version needs a release like core-v0.1.0}; shift ;;
      --from) FROM=${2:?--from needs a folder}; shift ;;
      --site) SITE=${2:?--site needs a file}; shift ;;
      -h|--help) echo "usage: install.sh [--version core-vX.Y.Z | --from DIR] [--site FILE]"; exit 0 ;;
      *) die "unknown option: $1" ;;
    esac
    shift
  done
  [ "$(id -u)" = 0 ] || die "run it with sudo"
  [ -d /run/systemd/system ] || die "systemd is required"
  [ -z "$SITE" ] || [ -f "$SITE" ] || die "$SITE not found"
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT

  if [ -z "$FROM" ]; then
    [ "$(uname -m)" = x86_64 ] || die "no release for $(uname -m): build it and use --from"
    asset=ark-gateway-linux-x86_64.tar.gz
    if [ "$RELEASE" = latest ]; then
      # GitHub's own "latest" is the Mainsail one
      RELEASE=$(curl --proto '=https' --tlsv1.2 -fsSL "https://api.github.com/repos/$REPO/releases?per_page=50" | grep -oE '"tag_name": *"core-v[0-9.]+"' | grep -oE 'core-v[0-9.]+' | sort -V | tail -1) || true
      [ -n "$RELEASE" ] || die "no release found: name one with --version"
    fi
    base=https://github.com/$REPO/releases/download/$RELEASE
    say "Downloading $asset ($RELEASE)"
    for f in "$asset" "$asset.sha256"; do
      curl --proto '=https' --tlsv1.2 -fsSL "$base/$f" -o "$tmp/$f" || die "download failed: $base/$f"
    done
    (cd "$tmp" && sha256sum -c --quiet "$asset.sha256") || die "the checksum does not match"
    tar -xzf "$tmp/$asset" -C "$tmp"
    FROM=$tmp/ark-gateway
  fi
  for f in ark-gateway ark-gateway.service gateway.toml; do [ -f "$FROM/$f" ] || die "$FROM/$f is missing"; done
  new=$("$FROM/ark-gateway" version) || die "this build does not run here"

  # what was there, in case the new one does not get healthy
  was=0
  if [ -e "$BIN" ] && [ -e "$UNIT" ]; then
    cp -p "$BIN" "$tmp/old-bin"
    cp -p "$UNIT" "$tmp/old-unit"
    ! healthy || was=1
  fi
  say "Installing $new"
  put "$FROM/ark-gateway" "$FROM/ark-gateway.service"
  if ! wait_healthy; then
    journalctl -u ark-gateway -n 15 -o cat --no-pager
    if [ "$was" = 1 ]; then
      say "Not healthy: going back to the version before"
      put "$tmp/old-bin" "$tmp/old-unit"
      wait_healthy || die "the version before is not healthy either (see: journalctl -u ark-gateway)"
      die "the update was undone"
    fi
    die "installed, but not healthy yet: check $CONFIG, then run: ark-gateway restart"
  fi
  [ -z "$SITE" ] || site
  "$BIN" status
}

put() { # binary, unit
  install -m 755 "$1" "$BIN.new"
  mv "$BIN.new" "$BIN"
  [ -e "$CONFIG" ] || install -m 644 "$FROM/gateway.toml" "$CONFIG"
  install -m 644 "$2" "$UNIT"
  systemctl daemon-reload
  systemctl enable -q ark-gateway
  systemctl restart ark-gateway
}
healthy() {
  at=$(sed -n 's/^listen *= *"\(.*\)".*/\1/p' "$CONFIG" | head -1)
  curl -fs -m 3 -o /dev/null "http://${at/#0.0.0.0/127.0.0.1}/v1/health"
}
wait_healthy() {
  for _ in $(seq 30); do sleep 1; ! healthy || return 0; done
  return 1
}

# The Apache site, and its name in the shared http -> https redirect (default.conf) if there is one.
site() {
  conf=$(basename "$SITE") sites=/etc/apache2/sites-available old=$tmp/apache
  name=${conf%.conf}
  mkdir "$old"
  host=$(awk '$1 == "ServerName" { print $2; exit }' "$SITE")
  [[ $host =~ ^[A-Za-z0-9.-]+$ ]] || die "no ServerName in $SITE"
  for f in default.conf "$conf"; do [ ! -e "$sites/$f" ] || cp -p "$sites/$f" "$old/"; done
  install -m 644 "$SITE" "$sites/$conf"
  if [ -e "$sites/default.conf" ] && ! grep -qE "^\s*ServerAlias\s(.*\s)?${host//./\\.}(\s|$)" "$sites/default.conf"; then
    sed -i "0,/^    ServerAlias .*/s//&\n    ServerAlias $host/" "$sites/default.conf"
    grep -q "ServerAlias $host" "$sites/default.conf" || echo "No redirect list in default.conf: redirect http for $host yourself"
  fi
  a2ensite -q "$name" >/dev/null
  if ! apache2ctl configtest 2>"$old/check"; then
    cat "$old/check"
    [ ! -e "$old/default.conf" ] || cp -p "$old/default.conf" "$sites/default.conf"
    if [ -e "$old/$conf" ]; then cp -p "$old/$conf" "$sites/$conf"; else a2dissite -q "$name" >/dev/null; rm "$sites/$conf"; fi
    die "Apache rejected the site; its files were put back"
  fi
  systemctl reload apache2
}

main "$@"

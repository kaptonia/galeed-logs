#!/bin/sh
# Install or upgrade galeed-logs on a systemd Linux host (Debian, Ubuntu, Fedora ...).
#
#   sudo sh deploy/install.sh path/to/galeed-logs
#
# First install: creates the galeed-logs user, /etc/galeed-logs (config and env file)
# and /var/lib/galeed-logs (data), installs the binary and the systemd unit, and starts
# the service. Upgrade: replaces the binary and restarts. Existing config is never
# overwritten.
set -eu

BIN=${1:-}
if [ -z "$BIN" ] || [ ! -f "$BIN" ]; then
  echo "usage: sudo sh deploy/install.sh path/to/galeed-logs" >&2
  exit 1
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "run as root (sudo)" >&2
  exit 1
fi
HERE=$(cd "$(dirname "$0")" && pwd)

if ! id galeed-logs >/dev/null 2>&1; then
  useradd --system --home-dir /var/lib/galeed-logs --shell /usr/sbin/nologin galeed-logs
fi
install -d -m 0750 -o root -g galeed-logs /etc/galeed-logs
install -d -m 0700 -o galeed-logs -g galeed-logs /var/lib/galeed-logs

install -m 0755 "$BIN" /usr/local/bin/galeed-logs.new
mv /usr/local/bin/galeed-logs.new /usr/local/bin/galeed-logs

if [ ! -f /etc/galeed-logs/config.toml ]; then
  install -m 0640 -o root -g galeed-logs "$HERE/../config.example.toml" /etc/galeed-logs/config.toml
  echo "wrote /etc/galeed-logs/config.toml: review it"
fi
if [ ! -f /etc/galeed-logs/galeed-logs.env ]; then
  install -m 0600 -o root -g root "$HERE/galeed-logs.env.example" /etc/galeed-logs/galeed-logs.env
fi

install -m 0644 "$HERE/galeed-logs.service" /etc/systemd/system/galeed-logs.service
systemctl daemon-reload
/usr/local/bin/galeed-logs --config /etc/galeed-logs/config.toml version
if systemctl is-active --quiet galeed-logs; then
  systemctl restart galeed-logs
  echo "upgraded and restarted"
else
  systemctl enable --now galeed-logs
  echo "started; follow with: journalctl -u galeed-logs -f"
fi

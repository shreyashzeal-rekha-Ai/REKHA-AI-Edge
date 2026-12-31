#!/usr/bin/env bash
set -euo pipefail

# Configure chrony on Raspberry Pi / Debian / Ubuntu to act as a local LAN NTP
# server for directly connected NVRs / IP cameras (RFC1918 private subnets).
# Run with sudo: sudo ./scripts/setup_chrony_ntp_server.sh

CHRONY_CONF_DIR="/etc/chrony/conf.d"
CHRONY_DROPIN="${CHRONY_CONF_DIR}/rekha-nvr-ntp.conf"

if [[ "${EUID}" -ne 0 ]]; then
  echo "ERROR: Please run as root (sudo $0)" >&2
  exit 1
fi

if ! command -v chronyd >/dev/null 2>&1; then
  echo "==> Installing chrony..."
  apt-get update -qq
  apt-get install -y --no-install-recommends chrony
fi

mkdir -p "${CHRONY_CONF_DIR}"
cat >"${CHRONY_DROPIN}" <<'EOF'
# Managed by rekha-edge: serve NTP to LAN NVRs & cameras on private subnets.
allow 10.0.0.0/8
allow 172.16.0.0/12
allow 192.168.0.0/16

# Keep serving local time to the NVR even if internet upstream is briefly offline.
local stratum 10
EOF

chmod 644 "${CHRONY_DROPIN}"
systemctl enable --now chrony
systemctl restart chrony

echo "==> Chrony NTP server configured at ${CHRONY_DROPIN}"
echo "==> Local IPv4 addresses (use the Cat6/NVR-facing IP if configuring NVR manually):"
hostname -I || true
echo "==> Chrony sync status:"
chronyc tracking || true

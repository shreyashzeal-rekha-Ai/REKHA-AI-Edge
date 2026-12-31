#!/usr/bin/env bash
set -euo pipefail

# Installs rekha-edge as a hardened systemd service on Ubuntu / Debian / Raspberry Pi / Jetson.
# Run with sudo: sudo ./scripts/install_linux.sh

INSTALL_DIR="/opt/rekha-edge"
CONFIG_DIR="/etc/rekha-edge"
STATE_DIR="/var/lib/rekha-edge"
SERVICE_USER="rekha-edge"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ "${EUID}" -ne 0 ]]; then
  echo "ERROR: Please run as root (sudo $0)" >&2
  exit 1
fi

echo "==> Installing system packages (python3-venv, ffmpeg, chrony, v4l-utils)..."
apt-get update -qq
apt-get install -y --no-install-recommends python3 python3-venv python3-pip ffmpeg chrony v4l-utils ca-certificates

# Enable clock sync (critical for TLS & Tailscale) and allow LAN NVRs to sync via NTP
if [[ -f "${SCRIPT_DIR}/scripts/setup_chrony_ntp_server.sh" ]]; then
  bash "${SCRIPT_DIR}/scripts/setup_chrony_ntp_server.sh" || true
else
  systemctl enable --now chrony || true
fi

# Create dedicated unprivileged user with video group for optional USB/V4L2 devices
if ! id "${SERVICE_USER}" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin --groups video "${SERVICE_USER}"
fi

echo "==> Copying rekha-edge to ${INSTALL_DIR}..."
mkdir -p "${INSTALL_DIR}" "${CONFIG_DIR}" "${STATE_DIR}"
cp -r "${SCRIPT_DIR}/edge" "${SCRIPT_DIR}/requirements.txt" "${SCRIPT_DIR}/requirements-motion.txt" "${INSTALL_DIR}/"

if [[ ! -f "${CONFIG_DIR}/.env" ]]; then
  cp "${SCRIPT_DIR}/.env.example" "${CONFIG_DIR}/.env"
  echo "==> Created ${CONFIG_DIR}/.env — edit it with your server URL, PAIRING_CODE, and SRT_PASSPHRASE."
fi
if [[ ! -f "${CONFIG_DIR}/local_cameras.yaml" ]]; then
  cp "${SCRIPT_DIR}/config/local_cameras.example.yaml" "${CONFIG_DIR}/local_cameras.yaml"
  echo "==> Created ${CONFIG_DIR}/local_cameras.yaml — edit it with your LAN camera RTSP URLs."
fi

chown -R "${SERVICE_USER}:${SERVICE_USER}" "${STATE_DIR}"
chown -R "root:${SERVICE_USER}" "${CONFIG_DIR}"
chmod 750 "${CONFIG_DIR}" "${STATE_DIR}"
chmod 640 "${CONFIG_DIR}/.env" "${CONFIG_DIR}/local_cameras.yaml"

echo "==> Creating Python virtualenv..."
python3 -m venv "${INSTALL_DIR}/venv"
"${INSTALL_DIR}/venv/bin/pip" install --upgrade pip -q
"${INSTALL_DIR}/venv/bin/pip" install -r "${INSTALL_DIR}/requirements.txt" -q

echo "==> Writing systemd unit /etc/systemd/system/rekha-edge.service..."
cat >/etc/systemd/system/rekha-edge.service <<EOF
[Unit]
Description=Rekha AI Edge Agent (rekha-edge)
After=network-online.target time-sync.target tailscaled.service
Wants=network-online.target time-sync.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_USER}
WorkingDirectory=${INSTALL_DIR}
EnvironmentFile=${CONFIG_DIR}/.env
Environment=STATE_FILE=${STATE_DIR}/state.json
Environment=LOCAL_CAMERAS_FILE=${CONFIG_DIR}/local_cameras.yaml
ExecStart=${INSTALL_DIR}/venv/bin/python -m edge.main --env-file ${CONFIG_DIR}/.env
Restart=always
RestartSec=5
KillMode=mixed
TimeoutStopSec=15
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=${STATE_DIR}
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
echo "==> Optional: install Tailscale for private backup failover:"
echo "    curl -fsSL https://tailscale.com/install.sh | sh && sudo tailscale up"
echo "==> Next steps:"
echo "    1. Edit ${CONFIG_DIR}/.env and ${CONFIG_DIR}/local_cameras.yaml"
echo "    2. Run: sudo systemctl enable --now rekha-edge"
echo "    3. Check: sudo journalctl -u rekha-edge -f"

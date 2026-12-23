# RekhAIEdge

Standalone on-site edge agent (`rekha-edge`) that pairs with **RekhaAIServer**, handles heartbeats and Primary ↔ Tailscale failover, and pushes outbound-only encrypted video streams (SRT / RTSPS / Tailscale RTSP) to MediaMTX.

> **This repo is strictly the Edge component.**
> The alert viewer / zone & feature configuration client lives separately in `../RekhaAIClient`.
> **Security invariant:** `RekhAIEdge` never holds cloud bucket credentials (S3/GCS/MinIO keys), never accepts inbound connections from the server or client, never uploads local LAN camera passwords, and cannot choose its `tenant_id` or `stream_path`.

## Quick Start

```bash
cd /home/admin2026/RekhAIEdge
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
# Optional for mode="motion_gate":
# pip install -r requirements-motion.txt

cp .env.example .env
cp config/local_cameras.example.yaml config/local_cameras.yaml
# Edit .env (BOOTSTRAP_API_URL, PAIRING_CODE, SRT_PASSPHRASE, and writable STATE_FILE / LOCAL_CAMERAS_FILE)
# Edit config/local_cameras.yaml (local RTSP/USB/file sources)

# Validate config & FFmpeg capabilities
python -m edge.main --env-file .env --check-config

# Run edge agent
python -m edge.main --env-file .env
```

### Server Contract Notes
- **Stream path & auth:** Publishes strictly to `<tenant_id>/<device_id>/<cam_id>` (3 segments, enforced in `edge/publisher.py`) using the `rkd_...` `device_token` from `POST /api/edge/pair`.
- **Camera registration required:** Edge devices do not auto-register cameras. Register each camera on `RekhaAIServer` via `PUT /api/tenants/{tenant_id}/devices/{device_id}/cameras/{cam_id}` (with `X-Admin-Key`) so it appears in heartbeat responses, `GET /api/cameras`, and `ai_worker`.
- **Disabled cameras:** Once a camera exists with `active=false`, MediaMTX rejects publishing with `403` (classified as `"auth"`, so it won't trigger false server failover).
- **Local sim stack ports:** API `http://127.0.0.1:15050` (or `:18080` via Caddy), SRT ingest `18890/udp`, plain RTSP `18554/tcp` (bound to `127.0.0.1` only).

### Same-Machine Dev Mode
When running `RekhAIEdge` and `RekhaAIClient` on the same machine:
- Both projects remain completely isolated (separate directories, `.venv`s, `.env`s, and processes).
- `RekhAIEdge` still only exposes localhost `/healthz` (`127.0.0.1:9108`) and pushes video outbound to MediaMTX.
- `RekhaAIClient` fetches alerts from your S3/MinIO/GCS bucket and accesses live previews, zones (`zones_json`), and features (`enabled_features`) through `RekhaAIServer` — never directly from `RekhAIEdge`.
- When you later move `RekhAIEdge` onto a Raspberry Pi / mini-PC / Jetson, no code changes are needed.

### Docker / systemd / Windows Service
- **Docker:** `docker compose up -d --build`
- **Linux / Raspberry Pi / Jetson:** `sudo ./scripts/install_linux.sh`
- **Windows:** `powershell -ExecutionPolicy Bypass -File .\scripts\install_windows.ps1 -Mode docker` (or `-Mode nssm`)

### CLI Flags
- `--env-file PATH` — load settings from a specific `.env` file
- `--check-config` — validate `.env`, `local_cameras.yaml`, OS/arch, and FFmpeg encoders/SRT support
- `--discover-onvif` — broadcast an ONVIF WS-Discovery multicast probe on the LAN
- `--re-pair` — clear stored `device_token` and perform fresh pairing using `PAIRING_CODE`
- `--once` — pair (if needed) and send one heartbeat, then exit

## Running Tests
```bash
.venv/bin/pytest -v
```

"""Optional ONVIF WS-Discovery helper for finding LAN IP cameras (multi-interface aware)."""

from __future__ import annotations

import re
import socket
import uuid
from dataclasses import dataclass
from typing import Optional

import psutil

MULTICAST_ADDR = "239.255.255.250"
MULTICAST_PORT = 3702

_XADDRS_RE = re.compile(r"<[^>]*XAddrs[^>]*>([^<]+)</[^>]*XAddrs>", re.IGNORECASE)
_SCOPES_RE = re.compile(r"<[^>]*Scopes[^>]*>([^<]+)</[^>]*Scopes>", re.IGNORECASE)


@dataclass
class DiscoveredCamera:
    source_ip: str
    xaddrs: list[str]
    scopes: list[str]


def _build_probe_message() -> bytes:
    msg_id = f"urn:uuid:{uuid.uuid4()}"
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<e:Envelope xmlns:e="http://www.w3.org/2003/05/soap-envelope" '
        'xmlns:w="http://schemas.xmlsoap.org/ws/2004/08/addressing" '
        'xmlns:d="http://schemas.xmlsoap.org/ws/2005/04/discovery" '
        'xmlns:dn="http://www.onvif.org/ver10/network/wsdl">'
        "<e:Header>"
        f"<w:MessageID>{msg_id}</w:MessageID>"
        "<w:To>urn:schemas-xmlsoap-org:ws:2005:04:discovery</w:To>"
        "<w:Action>http://schemas.xmlsoap.org/ws/2005/04/discovery/Probe</w:Action>"
        "</e:Header>"
        "<e:Body><d:Probe>"
        "<d:Types>dn:NetworkVideoTransmitter</d:Types>"
        "</d:Probe></e:Body></e:Envelope>"
    )
    return xml.encode("utf-8")


def _active_ipv4_addresses() -> list[str]:
    stats = psutil.net_if_stats()
    ips: list[str] = []
    for if_name, addrs in psutil.net_if_addrs().items():
        st = stats.get(if_name)
        if st is not None and not st.isup:
            continue
        if if_name.startswith(("lo", "docker", "br-", "veth")):
            continue
        for addr in addrs:
            if addr.family == socket.AF_INET and addr.address and not addr.address.startswith("127."):
                ips.append(addr.address)
    return ips


def _probe_on_interface(
    local_ip: Optional[str],
    probe: bytes,
    timeout_sec: float,
    found: dict[str, DiscoveredCamera],
) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP) as sock:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)
        if local_ip:
            try:
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(local_ip))
                sock.bind((local_ip, 0))
            except OSError:
                return
        sock.settimeout(0.5)
        try:
            sock.sendto(probe, (MULTICAST_ADDR, MULTICAST_PORT))
        except OSError:
            return

        elapsed = 0.0
        step = 0.5
        while elapsed < timeout_sec:
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                elapsed += step
                continue
            except OSError:
                break

            text = data.decode("utf-8", errors="ignore")
            xaddrs_match = _XADDRS_RE.search(text)
            xaddrs = xaddrs_match.group(1).strip().split() if xaddrs_match else []
            scopes_match = _SCOPES_RE.search(text)
            scopes = scopes_match.group(1).strip().split() if scopes_match else []
            if addr[0] not in found:
                found[addr[0]] = DiscoveredCamera(
                    source_ip=addr[0],
                    xaddrs=xaddrs,
                    scopes=scopes,
                )


def discover_onvif_cameras(
    timeout_sec: float = 3.0,
    interface_ip: Optional[str] = None,
) -> list[DiscoveredCamera]:
    """Broadcast an ONVIF WS-Discovery probe across active LAN IPv4 interfaces."""
    found: dict[str, DiscoveredCamera] = {}
    probe = _build_probe_message()

    targets = [interface_ip] if interface_ip else (_active_ipv4_addresses() or [None])
    for local_ip in targets:
        _probe_on_interface(local_ip, probe, timeout_sec, found)

    return sorted(found.values(), key=lambda c: c.source_ip)

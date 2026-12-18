"""Home Wi-Fi LAN IP detection and Tailnet/LAN stream base URL resolution."""

from __future__ import annotations

import ipaddress
import re
import socket
import subprocess
from typing import Any, List, Optional, Tuple
from urllib.parse import urlparse

LAN_MODES = ("tailnet", "lan", "both")

_TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")


def _is_lan_ipv4(ip_str: str) -> bool:
    """Return True for private RFC1918 LAN IPv4s (excluding loopback, link-local, and Tailscale 100.64/10)."""
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    return (
        ip.version == 4
        and not ip.is_loopback
        and not ip.is_link_local
        and ip not in _TAILSCALE_NET
        and ip.is_private
    )


def detect_wifi_ip() -> Optional[str]:
    """Best-effort private LAN IPv4 (ignores loopback and Tailscale 100.64/10)."""
    # 1) Try psutil if present
    try:
        import psutil

        addrs = psutil.net_if_addrs()
        preferred = []
        fallback = []
        for ifname, items in addrs.items():
            low = ifname.lower()
            if "tun" in low or "tailscale" in low or low == "lo":
                continue
            for item in items:
                if item.family == socket.AF_INET and _is_lan_ipv4(item.address):
                    target = (
                        preferred
                        if ("wlan" in low or "wifi" in low or "eth" in low or "en" in low)
                        else fallback
                    )
                    target.append(item.address)
        if preferred:
            return preferred[0]
        if fallback:
            return fallback[0]
    except Exception:
        pass

    # 2) Fallback: `ip -4 addr` (works cleanly in Termux without root)
    try:
        out = subprocess.check_output(["ip", "-4", "-o", "addr", "show"], text=True, timeout=3)
        for line in out.splitlines():
            m = re.search(r"^\d+:\s+(\S+)\s+inet\s+(\d+\.\d+\.\d+\.\d+)/", line)
            if not m:
                continue
            ifname, addr = m.group(1).lower(), m.group(2)
            if "tun" in ifname or "tailscale" in ifname or ifname == "lo":
                continue
            if _is_lan_ipv4(addr):
                return addr
    except Exception:
        pass

    # 3) Last resort UDP connect trick
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("192.168.1.1", 80))
            ip = s.getsockname()[0]
            if _is_lan_ipv4(ip):
                return ip
    except Exception:
        pass
    return None


def detect_lan_base_url(current_base_url: str = "") -> Optional[str]:
    """Build an ``http://<lan_ip>:<port>`` base URL preserving the port from ``current_base_url``."""
    ip = detect_wifi_ip()
    if not ip:
        return None
    port = 8000
    if current_base_url:
        try:
            parsed = urlparse(
                current_base_url if "://" in current_base_url else f"http://{current_base_url}"
            )
            if parsed.port:
                port = parsed.port
        except Exception:
            pass
    return f"http://{ip}:{port}"


def resolve_stream_bases(settings: Any, *, force_lan: bool = False) -> List[Tuple[str, str]]:
    """Return ordered list of ``(label, base_url)`` pairs for stream/DL URL generation."""
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    if mode not in LAN_MODES:
        mode = "tailnet"

    if force_lan and lan_url:
        return [("LAN", lan_url)]
    if mode == "lan" and lan_url:
        return [("LAN", lan_url)]
    if mode == "both" and lan_url:
        if tail_url and lan_url != tail_url:
            return [("LAN", lan_url), ("Tailnet", tail_url)]
        return [("LAN", lan_url)]
    return [("", tail_url)]


def primary_stream_base_url(settings: Any) -> str:
    """Single active base URL for artwork/subtitles (respects ``lan`` mode; keeps ``tailnet`` in ``both``)."""
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    if mode == "lan" and lan_url:
        return lan_url
    return tail_url or lan_url


def resolve_request_base_url(request: Any, settings: Any, route_override: str = "") -> str:
    """Pick matching base_url for hosted .m3u playlist entries based on route or Host header."""
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    ro = str(route_override or "").strip().lower()
    if ro == "lan" and lan_url:
        return lan_url
    if ro == "tailnet" and tail_url:
        return tail_url

    req_host = ""
    try:
        req_host = (request.headers.get("host") or "").split(":")[0].strip().lower()
    except Exception:
        req_host = ""
    if req_host:
        if lan_url and (urlparse(lan_url).hostname or "").lower() == req_host:
            return lan_url
        if tail_url and (urlparse(tail_url).hostname or "").lower() == req_host:
            return lan_url if (mode == "lan" and lan_url) else tail_url
        if _is_lan_ipv4(req_host) and lan_url:
            return lan_url
    return (lan_url if (mode in ("lan", "both") and lan_url) else "") or tail_url or lan_url

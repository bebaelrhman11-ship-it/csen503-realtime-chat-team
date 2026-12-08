"""Network setup: which address and port phones use to reach the server.

The server listens on 0.0.0.0 (every interface). Phones on the same Wi-Fi
reach it through the laptop's private IPv4 address, which the router gives
out by DHCP. Windows Firewall must allow Python on Private networks.
If campus Wi-Fi blocks device-to-device traffic (client isolation), use a
laptop or phone hotspot so every device is on one subnet.

The port comes from CHAT_PORT (default 8000); start uvicorn with the same
--port so the printed URL is right.
"""

from __future__ import annotations

import ipaddress
import os
import socket

try:
    PORT = int(os.environ.get("CHAT_PORT", "8000"))
except ValueError:
    raise ValueError("CHAT_PORT must be a port number such as 8000") from None


def _lan_rank(address: str) -> int:
    """Lower is more likely the Wi-Fi: 192.168.x.x, then 10.x.x.x, then 172.16-31.x.x.

    172.16-31 comes last because Windows also gives that range to virtual
    adapters (Hyper-V, WSL), which phones cannot reach.
    """
    ip = ipaddress.ip_address(address)
    if ip in ipaddress.ip_network("192.168.0.0/16"):
        return 0
    if ip in ipaddress.ip_network("10.0.0.0/8"):
        return 1
    if ip in ipaddress.ip_network("172.16.0.0/12"):
        return 2
    return 3


def all_ipv4_addresses() -> list[str]:
    """Every non-loopback IPv4 address of this laptop, most likely Wi-Fi first."""
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)
    except OSError:
        return []
    addresses = {info[4][0] for info in infos if not info[4][0].startswith("127.")}
    return sorted(addresses, key=lambda a: (_lan_rank(a), a))


def lan_address() -> str:
    """Best guess at this laptop's Wi-Fi IPv4 address (no packet is sent)."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # A UDP connect only asks the OS which interface routes to the internet.
        probe.connect(("8.8.8.8", 80))
        return probe.getsockname()[0]
    except OSError:
        # No internet route (e.g. a hotspot without data): use the best local address.
        addresses = all_ipv4_addresses()
        return addresses[0] if addresses else "127.0.0.1"
    finally:
        probe.close()


def print_addresses(port: int = PORT) -> None:
    """Show the URLs to type on the phones (never localhost: that is the phone)."""
    address = lan_address()
    print(f"[i] Phones on the same Wi-Fi open:  http://{address}:{port}/")
    print(f"[i] Live metrics dashboard:         http://{address}:{port}/dashboard")
    for other in all_ipv4_addresses():
        if other != address:
            print(f"[i] If that fails, also try:       http://{other}:{port}/")

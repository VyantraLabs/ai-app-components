"""Network egress control: the only way connector code reaches the network.

Why: connectors fetch URLs derived from manifests, tenant settings and (via redirects) remote
servers. Without a guard that is an SSRF hole into the host's private network and cloud
metadata endpoint. Every request is checked for https, an allow-listed host and public IPs,
redirects are followed by hand so each hop is re-checked, and credentials are dropped when
a redirect leaves the original host.

Residual risk: the check resolves DNS and httpx resolves it again when connecting, so a
hostile resolver could rebind between the two. Pair this with a network-level egress policy.
"""
from __future__ import annotations

import asyncio
import ipaddress
import socket
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx

from .contracts import ConnectorDenied, ConnectorManifest

Resolver = Callable[[str], Awaitable[list[str]]]

_CGNAT = ipaddress.ip_network("100.64.0.0/10")
_NAT64 = ipaddress.ip_network("64:ff9b::/96")


async def default_resolver(host: str) -> list[str]:
    infos = await asyncio.to_thread(socket.getaddrinfo, host, None, 0, socket.SOCK_STREAM)
    return sorted({str(i[4][0]) for i in infos})


def host_matches(host: str, patterns: list[str]) -> bool:
    """Exact host or `*.suffix` (at least one extra label). Case-insensitive."""
    host = host.lower().rstrip(".")
    for pat in patterns:
        pat = pat.lower()
        if pat.startswith("*."):
            if host.endswith(pat[1:]) and len(host) > len(pat) - 1:
                return True
        elif host == pat:
            return True
    return False


def validate_host_patterns(patterns: list[str]) -> None:
    for pat in patterns:
        p = pat.strip().lower()
        bad = (
            not p or "*" in p.removeprefix("*.") or "/" in p or ":" in p or "@" in p or p != pat
            or (p.startswith("*.") and "." not in p[2:])
        )
        if bad:
            raise ValueError(f"invalid allowed host pattern: {pat!r}")


def ip_is_public(raw: str) -> bool:
    try:
        ip = ipaddress.ip_address(raw.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip_is_public(str(ip.ipv4_mapped))
        if ip in _NAT64:
            return ip_is_public(str(ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)))
        if ip.sixtofour is not None:
            return ip_is_public(str(ip.sixtofour))
        if ip.teredo is not None:
            return False
    if ip in _CGNAT:
        return False
    return not (
        ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
        or ip.is_unspecified or ip.is_reserved or not ip.is_global
    )


class EgressGuard:
    def __init__(self, allowed_hosts: list[str], resolver: Resolver | None = None):
        validate_host_patterns(allowed_hosts)
        if not allowed_hosts:
            raise ValueError("EgressGuard needs at least one allowed host")
        self.allowed_hosts = list(allowed_hosts)
        self._resolver = resolver or default_resolver

    def host_allowed(self, host: str) -> bool:
        return host_matches(host, self.allowed_hosts)

    async def check(self, url: str) -> None:
        try:
            parts = urlsplit(url)
            host = parts.hostname
            port = parts.port
        except ValueError:
            raise ConnectorDenied("egress: malformed url") from None
        if parts.scheme != "https":
            raise ConnectorDenied("egress: https required")
        if "@" in parts.netloc or parts.username or parts.password:
            raise ConnectorDenied("egress: userinfo in url not allowed")
        if not host:
            raise ConnectorDenied("egress: missing host")
        if port not in (None, 443):
            raise ConnectorDenied("egress: port not allowed")
        if not self.host_allowed(host):
            raise ConnectorDenied("egress: host not in allow-list")
        try:
            ipaddress.ip_address(host)
            addrs = [host]
        except ValueError:
            try:
                addrs = await self._resolver(host)
            except Exception:  # noqa: BLE001 - any resolver failure means deny
                raise ConnectorDenied("egress: host did not resolve") from None
        if not addrs:
            raise ConnectorDenied("egress: host did not resolve")
        for addr in addrs:
            if not ip_is_public(addr):
                raise ConnectorDenied("egress: resolves to a non-public address")


def guarded_client(guard: EgressGuard, transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
    """Client that never follows redirects, ignores proxy env vars and checks every request."""

    async def _check(request: httpx.Request) -> None:
        await guard.check(str(request.url))

    return httpx.AsyncClient(
        transport=transport, follow_redirects=False, trust_env=False,
        event_hooks={"request": [_check]},
    )


def client_factory_for(
    transport: httpx.AsyncBaseTransport | None = None, resolver: Resolver | None = None
) -> Callable[[ConnectorManifest], httpx.AsyncClient]:
    def factory(manifest: ConnectorManifest) -> httpx.AsyncClient:
        return guarded_client(EgressGuard(manifest.allowed_hosts, resolver), transport)

    return factory


_REDIRECTS = {301, 302, 303, 307, 308}


async def request_following(
    client: httpx.AsyncClient, guard: EgressGuard, method: str, url: str,
    max_redirects: int = 3, **kw: Any,
) -> httpx.Response:
    """Send a request and follow redirects by hand. Returns an OPEN streamed response.

    The caller must read it (see read_capped) and close it. Authorization is removed
    whenever a hop changes scheme, host or port.
    """
    headers = httpx.Headers(kw.pop("headers", None) or {})
    for _ in range(max_redirects + 1):
        await guard.check(url)
        request = client.build_request(method, url, headers=headers, **kw)
        response = await client.send(request, stream=True)
        if response.status_code not in _REDIRECTS or "location" not in response.headers:
            return response
        target = urljoin(url, response.headers["location"])
        await response.aclose()
        await guard.check(target)
        old, new = urlsplit(url), urlsplit(target)
        if (old.scheme, old.hostname, old.port) != (new.scheme, new.hostname, new.port):
            headers = httpx.Headers({k: v for k, v in headers.items() if k.lower() != "authorization"})
        if response.status_code == 303 or (response.status_code in (301, 302) and method.upper() == "POST"):
            method = "GET"
            kw.pop("json", None)
            kw.pop("content", None)
            kw.pop("data", None)
        url = target
        kw.pop("params", None)
    raise ConnectorDenied("egress: too many redirects")


async def read_capped(response: httpx.Response, max_bytes: int) -> tuple[bytes, bool]:
    """Read a streamed response, stopping once max_bytes is passed. Returns (data, truncated)."""
    buf = bytearray()
    try:
        async for chunk in response.aiter_bytes():
            buf.extend(chunk)
            if len(buf) > max_bytes:
                return bytes(buf[:max_bytes]), True
    finally:
        await response.aclose()
    return bytes(buf), False

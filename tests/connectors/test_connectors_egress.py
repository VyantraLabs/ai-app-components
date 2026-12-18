import httpx
import pytest
from connectors_helpers import public

from aiplane.connectors.contracts import ConnectorDenied
from aiplane.connectors.egress import (
    EgressGuard,
    guarded_client,
    host_matches,
    ip_is_public,
    read_capped,
    request_following,
)


def guard(hosts=("api.example.com",), resolver=public):
    return EgressGuard(list(hosts), resolver)


def resolving(*ips):
    async def r(_host):
        return list(ips)
    return r


async def denied(g, url):
    with pytest.raises(ConnectorDenied):
        await g.check(url)


async def test_allows_listed_https_host():
    await guard().check("https://api.example.com/v1/x?q=1")


async def test_scheme_and_userinfo_and_port():
    g = guard()
    await denied(g, "http://api.example.com/")
    await denied(g, "https://user:pw@api.example.com/")
    await denied(g, "https://api.example.com@evil.com/")
    await denied(g, "https://api.example.com:8443/")
    await denied(g, "ftp://api.example.com/")
    await denied(g, "https:///nohost")


async def test_allow_list_exact_and_wildcard():
    g = guard(("graph.microsoft.com", "*.sharepoint.com"))
    await g.check("https://graph.microsoft.com/x")
    await g.check("https://contoso-my.sharepoint.com/x")
    await g.check("https://a.b.sharepoint.com/x")
    await denied(g, "https://sharepoint.com/x")           # wildcard needs a label
    await denied(g, "https://evilsharepoint.com/x")
    await denied(g, "https://sharepoint.com.evil.com/x")
    await denied(g, "https://login.microsoftonline.com/x")


def test_bare_wildcards_rejected():
    for bad in ("*", "*.com", "*.*.example.com", "", "https://a.com", "a.com/x", "Example.com"):
        with pytest.raises(ValueError):
            EgressGuard([bad])
    with pytest.raises(ValueError):
        EgressGuard([])


def test_host_matches_case_and_dot():
    assert host_matches("API.Example.com.", ["api.example.com"])
    assert not host_matches("example.com", ["*.example.com"])


@pytest.mark.parametrize("ip", [
    "10.0.0.1", "172.16.5.4", "192.168.1.1", "127.0.0.1", "169.254.169.254", "100.64.0.1", "100.127.255.254",
    "224.0.0.1", "0.0.0.0", "255.255.255.255", "240.0.0.1",
    "::1", "::", "fe80::1", "fc00::1", "fd12:3456::1", "ff02::1",
    "::ffff:127.0.0.1", "::ffff:169.254.169.254", "::ffff:10.0.0.1", "64:ff9b::7f00:1", "2002:7f00:0001::1",
])
def test_non_public_ips_rejected(ip):
    assert not ip_is_public(ip)


@pytest.mark.parametrize("ip", ["93.184.216.34", "8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8"])
def test_public_ips_accepted(ip):
    assert ip_is_public(ip)


@pytest.mark.parametrize("bad", ["127.0.0.1", "169.254.169.254", "10.1.2.3", "100.64.0.9", "fe80::1", "::ffff:7f00:1"])
async def test_resolution_to_internal_address_blocked(bad):
    await denied(guard(resolver=resolving(bad)), "https://api.example.com/")


async def test_any_private_address_among_many_blocks():
    await denied(guard(resolver=resolving("93.184.216.34", "10.0.0.5")), "https://api.example.com/")


async def test_zone_id_and_garbage_addresses():
    await denied(guard(resolver=resolving("fe80::1%eth0")), "https://api.example.com/")
    # decimal / hex / octal forms are not valid addresses for ipaddress, so they are refused
    for tricky in ("2130706433", "0x7f000001", "0177.0.0.1", "127.1"):
        await denied(guard(resolver=resolving(tricky)), "https://api.example.com/")


async def test_unresolvable_or_empty_denied():
    async def boom(_h):
        raise OSError("nope")
    await denied(guard(resolver=boom), "https://api.example.com/")
    await denied(guard(resolver=resolving()), "https://api.example.com/")


async def test_ip_literal_urls_blocked():
    g = guard(("127.0.0.1", "93.184.216.34"))
    await denied(g, "https://127.0.0.1/")           # even if somebody allow-lists it
    await g.check("https://93.184.216.34/")
    await denied(guard(), "https://169.254.169.254/latest/meta-data/")
    await denied(guard(), "https://[::1]/")


async def test_ip_trick_hostnames_not_in_allow_list():
    for url in ("https://2130706433/", "https://0x7f.1/", "https://127.1/", "https://017700000001/"):
        await denied(guard(), url)


# ---------------------------------------------------------------- client and redirects

def handler_factory(log):
    def h(request: httpx.Request) -> httpx.Response:
        log.append((str(request.url), request.headers.get("authorization")))
        host, path = request.url.host, request.url.path
        if path == "/to-internal":
            return httpx.Response(302, headers={"location": "https://internal.example.com/secret"})
        if path == "/to-metadata":
            return httpx.Response(302, headers={"location": "https://169.254.169.254/latest"})
        if path == "/to-http":
            return httpx.Response(302, headers={"location": "http://api.example.com/x"})
        if path == "/to-cdn":
            return httpx.Response(302, headers={"location": "https://cdn.example.com/file"})
        if path == "/loop":
            return httpx.Response(302, headers={"location": "/loop"})
        if path == "/relative":
            return httpx.Response(302, headers={"location": "/final"})
        return httpx.Response(200, content=b"ok-" + host.encode())
    return h


def make(log, allowed=("api.example.com", "cdn.example.com"), resolver=None):
    async def res(host):
        return ["10.0.0.9"] if host == "internal.example.com" else ["93.184.216.34"]
    g = EgressGuard(list(allowed) + ["internal.example.com"], resolver or res)
    return g, guarded_client(g, httpx.MockTransport(handler_factory(log)))


async def fetch(client, g, path, **kw):
    r = await request_following(client, g, "GET", f"https://api.example.com{path}", headers={"Authorization": "Bearer SECRET"}, **kw)
    data, _ = await read_capped(r, 1000)
    return data


async def test_redirect_to_internal_host_blocked_without_request():
    log = []
    g, client = make(log)
    with pytest.raises(ConnectorDenied):
        await fetch(client, g, "/to-internal")
    assert all("internal.example.com" not in u for u, _ in log)


async def test_redirect_to_metadata_ip_and_downgrade_blocked():
    log = []
    g, client = make(log)
    with pytest.raises(ConnectorDenied):
        await fetch(client, g, "/to-metadata")
    with pytest.raises(ConnectorDenied):
        await fetch(client, g, "/to-http")


async def test_cross_host_redirect_drops_authorization():
    log = []
    g, client = make(log)
    assert await fetch(client, g, "/to-cdn") == b"ok-cdn.example.com"
    assert log[0][1] == "Bearer SECRET"
    assert log[1] == ("https://cdn.example.com/file", None)


async def test_same_host_redirect_keeps_authorization_and_loops_capped():
    log = []
    g, client = make(log)
    assert await fetch(client, g, "/relative") == b"ok-api.example.com"
    assert log[1][1] == "Bearer SECRET"
    with pytest.raises(ConnectorDenied):
        await fetch(client, g, "/loop", max_redirects=2)


async def test_client_checks_every_request_even_without_helper():
    log = []
    _g, client = make(log)
    with pytest.raises(ConnectorDenied):
        await client.get("https://evil.example.net/")
    assert log == []


async def test_read_capped_stops_early():
    class Stream(httpx.AsyncByteStream):
        sent = 0
        async def __aiter__(self):
            for _ in range(10_000):
                Stream.sent += 100
                yield b"x" * 100
    def h(request):
        return httpx.Response(200, stream=Stream())
    g = EgressGuard(["api.example.com"], public)
    client = guarded_client(g, httpx.MockTransport(h))
    r = await request_following(client, g, "GET", "https://api.example.com/")
    data, truncated = await read_capped(r, 500)
    assert truncated and len(data) == 500 and Stream.sent < 2000

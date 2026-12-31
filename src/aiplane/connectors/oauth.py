"""Token broker: turns a connection and an identity into a short-lived access token.

Why: connectors must never hold or log credentials. This is the one place that reads client
secrets, service account keys and refresh tokens from the SecretStore, talks to token endpoints (through the
egress guard) and keeps access tokens in memory only. Flows: client_credentials (a client secret, or a
signed JWT assertion per RFC 7523 when the connection has a private key), Microsoft
Entra on-behalf-of (obo), and per-user authorisation code with PKCE and refresh tokens.
Errors carry status codes and OAuth error codes only, never request or response bodies.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from collections.abc import Callable
from typing import Any, Protocol
from urllib.parse import urlencode

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from ..core import telemetry
from .contracts import (
    AuthorizationRequired,
    Connection,
    ConnectorDenied,
    ConnectorError,
    ConnectorManifest,
    OAuthConfig,
)
from .errors import ConnectorTimeout, StateRefused, UpstreamError

log = logging.getLogger("aiplane.connectors.oauth")

OBO_GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer"
JWT_BEARER_GRANT = OBO_GRANT  # RFC 7523: Google service accounts
STATE_TTL_S = 600
EXPIRY_SKEW_S = 60
_ENTRA_TENANT = re.compile(r"^[A-Za-z0-9.\-]{1,128}$")
_CACHE_LIMIT = 10_000


class TokenSource(Protocol):
    async def access_token(
        self, manifest: ConnectorManifest, connection: Connection, identity: Any, *, user_token: str | None = None
    ) -> str: ...

    async def complete_authorization(
        self, manifest: ConnectorManifest, connection: Connection, state: str, code: str, *, user_id: str
    ) -> None: ...


class TokenEndpointError(UpstreamError):
    def __init__(self, status: int | None, error: str | None):
        super().__init__(status, "token endpoint error")
        self.error = error


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def peek_state(state: str) -> tuple[str, str] | None:
    """(connection_id, user_id) as the state claims them. Unverified: only to pick a connection and label audit."""
    try:
        payload, _sig = state.split(".")
        data = json.loads(_unb64(payload))
        found = data["c"], data["u"]
    except Exception:  # noqa: BLE001 - any malformed state is nothing
        return None
    # Unprintable text would break the audit write of the very attempt being refused.
    return found if all(isinstance(v, str) and v.isprintable() for v in found) else None


class TokenBroker:
    def __init__(
        self,
        secret_store: Any,
        http_client_factory: Callable[[ConnectorManifest], httpx.AsyncClient],
        clock: Callable[[], float] = time.time,
    ):
        self._secrets = secret_store
        self._client_factory = http_client_factory
        self._clock = clock
        self._cache: dict[tuple[str, ...], tuple[str, float]] = {}
        self._locks: dict[tuple[str, ...], asyncio.Lock] = {}
        self._state_lock = asyncio.Lock()

    def __repr__(self) -> str:
        return f"TokenBroker(<{len(self._cache)} cached tokens>)"

    # ------------------------------------------------------------ public

    async def access_token(
        self, manifest: ConnectorManifest, connection: Connection, identity: Any, *, user_token: str | None = None
    ) -> str:
        if manifest.auth_mode == "api_key":
            ref = self._need_ref(connection)
            key = await self._secrets.get(f"{ref}/api_key")
            if not key:
                raise ConnectorError("connection has no api key configured")
            return key
        oauth = manifest.oauth
        if oauth is None:
            raise ConnectorError("manifest has no oauth configuration")
        tenant, user = connection.tenant_id, identity.user_id
        if oauth.flow == "client_credentials":
            key: tuple[str, ...] = (tenant, connection.connection_id)
            fetch = lambda: self._client_credentials(manifest, connection, oauth)
        elif oauth.flow == "obo":
            if not user_token:
                raise ConnectorDenied("user token required for on-behalf-of exchange")
            key = (tenant, connection.connection_id, user, _sha(user_token))
            fetch = lambda: self._obo(manifest, connection, oauth, user_token)
        else:
            key = (tenant, connection.connection_id, user)
            fetch = lambda: self._auth_code_refresh(manifest, connection, oauth, user)
        return await self._cached(key, fetch)

    async def complete_authorization(
        self, manifest: ConnectorManifest, connection: Connection, state: str, code: str, *, user_id: str
    ) -> None:
        oauth = self._need_oauth(manifest, "auth_code")
        ref = self._need_ref(connection)
        payload = await self._verify_state(ref, state)
        if payload["t"] != connection.tenant_id or payload["c"] != connection.connection_id:
            raise StateRefused("invalid authorization state")
        if payload["e"] < self._clock():
            raise StateRefused("authorization state expired")
        if payload["u"] != user_id:  # before consuming: a refused attempt must not end the real user's flow
            raise StateRefused("invalid authorization state")
        pending_ref = f"{ref}/pending/{payload['n']}"
        async with self._state_lock:
            raw = await self._secrets.get(pending_ref)
            if raw is None:
                raise StateRefused("authorization state already used or unknown")
            await self._secrets.delete(pending_ref)
        verifier = json.loads(raw)["verifier"]
        form = {
            "grant_type": "authorization_code", "code": code, "code_verifier": verifier,
            "redirect_uri": self._redirect_uri(connection), **await self._client_auth(ref, required_secret=False),
        }
        body = await self._post(manifest, oauth.token_url, form)
        refresh = body.get("refresh_token")
        if not isinstance(refresh, str) or not refresh:
            raise ConnectorError("token endpoint returned no refresh token")
        await self._secrets.put(self._refresh_ref(ref, payload["u"]), refresh)
        log.info("authorization completed connector=%s tenant=%s", manifest.name, connection.tenant_id)

    # ------------------------------------------------------------ cache

    async def _cached(self, key: tuple[str, ...], fetch: Callable[[], Any]) -> str:
        hit = self._cache.get(key)
        if hit and hit[1] - EXPIRY_SKEW_S > self._clock():
            return hit[0]
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            hit = self._cache.get(key)
            if hit and hit[1] - EXPIRY_SKEW_S > self._clock():
                return hit[0]
            token, expires_in = await fetch()
            if len(self._cache) >= _CACHE_LIMIT:
                now = self._clock()
                self._cache = {k: v for k, v in self._cache.items() if v[1] > now}
                self._locks = {k: v for k, v in self._locks.items() if k in self._cache or v.locked()}
            self._cache[key] = (token, self._clock() + expires_in)
            return token

    # ------------------------------------------------------------ flows

    async def _client_credentials(self, manifest: ConnectorManifest, conn: Connection, oauth: OAuthConfig):
        ref = self._need_ref(conn)
        private_key = await self._secrets.get(f"{ref}/private_key")
        if private_key:
            url = self._token_url(oauth, conn)
            assertion = await self._signed_assertion(ref, private_key, url, oauth.scopes)
            return self._parse_access(await self._post(
                manifest, url, {"grant_type": JWT_BEARER_GRANT, "assertion": assertion}))
        form = {
            "grant_type": "client_credentials", "scope": " ".join(oauth.scopes),
            **await self._client_auth(ref, required_secret=True),
        }
        return self._parse_access(await self._post(manifest, self._token_url(oauth, conn), form))

    async def _signed_assertion(self, ref: str, private_key: str, audience: str, scopes: list[str]) -> str:
        client_id = await self._secrets.get(f"{ref}/client_id")
        if not client_id:
            raise ConnectorError("connection has no client id configured")
        now = int(self._clock())
        claims = {"iss": client_id, "scope": " ".join(scopes), "aud": audience, "iat": now, "exp": now + 3600}
        try:
            key = serialization.load_pem_private_key(private_key.encode(), password=None)
            if isinstance(key, rsa.RSAPrivateKey) and key.key_size < 2048:
                raise ConnectorError(f"connection private key refused: RSA key shorter than 2048 bits ({key.key_size})")
            return jwt.encode(claims, key, algorithm="RS256")
        except (ValueError, TypeError, jwt.PyJWTError):  # `from None`: the cause may quote the key
            raise ConnectorError("connection private key is not usable") from None

    async def _obo(self, manifest: ConnectorManifest, conn: Connection, oauth: OAuthConfig, assertion: str):
        ref = self._need_ref(conn)
        form = {
            "grant_type": OBO_GRANT, "requested_token_use": "on_behalf_of", "assertion": assertion,
            "scope": " ".join(oauth.scopes), **await self._client_auth(ref, required_secret=True),
        }
        return self._parse_access(await self._post(manifest, self._token_url(oauth, conn), form))

    async def _auth_code_refresh(self, manifest: ConnectorManifest, conn: Connection, oauth: OAuthConfig, user: str):
        ref = self._need_ref(conn)
        refresh = await self._secrets.get(self._refresh_ref(ref, user))
        if not refresh:
            raise AuthorizationRequired(await self._authorize_url(manifest, conn, oauth, user))
        form = {"grant_type": "refresh_token", "refresh_token": refresh, **await self._client_auth(ref, required_secret=False)}
        try:
            body = await self._post(manifest, oauth.token_url, form)
        except TokenEndpointError as exc:
            if exc.error == "invalid_grant":
                await self._secrets.delete(self._refresh_ref(ref, user))
                telemetry.audit(
                    "connector.revoked", tenant_id=conn.tenant_id, user_id=user,
                    target={"connection_id": conn.connection_id}, reason="invalid_grant",
                )
                raise AuthorizationRequired(await self._authorize_url(manifest, conn, oauth, user)) from None
            raise
        rotated = body.get("refresh_token")
        if isinstance(rotated, str) and rotated and rotated != refresh:
            await self._secrets.put(self._refresh_ref(ref, user), rotated)
        return self._parse_access(body)

    # ------------------------------------------------------------ authorize url and state

    async def _authorize_url(self, manifest: ConnectorManifest, conn: Connection, oauth: OAuthConfig, user: str) -> str:
        ref = self._need_ref(conn)
        if not oauth.authorize_url:
            raise ConnectorError("manifest has no authorize_url")
        client_id = await self._secrets.get(f"{ref}/client_id")
        if not client_id:
            raise ConnectorError("connection has no client id configured")
        verifier = _b64(secrets.token_bytes(48))
        challenge = _b64(hashlib.sha256(verifier.encode()).digest())
        nonce = secrets.token_urlsafe(16)
        expires = self._clock() + STATE_TTL_S
        await self._secrets.put(f"{ref}/pending/{nonce}", json.dumps({"verifier": verifier, "exp": expires}))
        payload = _b64(json.dumps(
            {"t": conn.tenant_id, "c": conn.connection_id, "u": user, "n": nonce, "e": expires},
            separators=(",", ":"),
        ).encode())
        state = f"{payload}.{_b64(await self._sign(ref, payload))}"
        params: dict[str, str] = {str(k): str(v) for k, v in conn.settings.get("authorize_params", {}).items()}
        params.update({
            "client_id": client_id, "redirect_uri": self._redirect_uri(conn), "response_type": "code",
            "scope": " ".join(oauth.scopes), "state": state,
            "code_challenge": challenge, "code_challenge_method": "S256",
        })
        return f"{oauth.authorize_url}?{urlencode(params)}"

    async def _state_key(self, ref: str) -> bytes:
        async with self._state_lock:
            key = await self._secrets.get(f"{ref}/state_key")
            if not key:
                key = secrets.token_urlsafe(32)
                await self._secrets.put(f"{ref}/state_key", key)
        if len(key.encode()) < 32:  # never quote the key
            raise ConnectorError("authorization state key shorter than 32 bytes")
        return key.encode()

    async def _sign(self, ref: str, payload: str) -> bytes:
        return hmac.new(await self._state_key(ref), payload.encode(), hashlib.sha256).digest()

    async def _verify_state(self, ref: str, state: str) -> dict[str, Any]:
        bad = StateRefused("invalid authorization state")
        try:
            payload, sig = state.split(".")
            expected = await self._sign(ref, payload)
            if not hmac.compare_digest(expected, _unb64(sig)):
                raise bad
            data = json.loads(_unb64(payload))
            if not all(k in data for k in ("t", "c", "u", "n", "e")):
                raise bad
            return data
        except StateRefused:
            raise
        except Exception:  # noqa: BLE001 - any malformed state is invalid
            raise bad from None

    # ------------------------------------------------------------ helpers

    @staticmethod
    def _need_ref(conn: Connection) -> str:
        if not conn.secret_ref:
            raise ConnectorError("connection has no secret_ref")
        return conn.secret_ref

    @staticmethod
    def _need_oauth(manifest: ConnectorManifest, flow: str) -> OAuthConfig:
        if manifest.oauth is None or manifest.oauth.flow != flow:
            raise ConnectorError(f"manifest does not use the {flow} flow")
        return manifest.oauth

    @staticmethod
    def _redirect_uri(conn: Connection) -> str:
        uri = conn.settings.get("redirect_uri")
        if not isinstance(uri, str) or not uri:
            raise ConnectorError("connection settings need redirect_uri")
        return uri

    @staticmethod
    def _refresh_ref(ref: str, user_id: str) -> str:
        return f"{ref}/users/{_sha(user_id)}/refresh"

    @staticmethod
    def _token_url(oauth: OAuthConfig, conn: Connection) -> str:
        if "{entra_tenant}" not in oauth.token_url:
            return oauth.token_url
        tenant = conn.settings.get("entra_tenant")
        if not isinstance(tenant, str) or not _ENTRA_TENANT.match(tenant):
            raise ConnectorError("connection settings need a valid entra_tenant")
        return oauth.token_url.replace("{entra_tenant}", tenant)

    async def _client_auth(self, ref: str, *, required_secret: bool) -> dict[str, str]:
        client_id = await self._secrets.get(f"{ref}/client_id")
        client_secret = await self._secrets.get(f"{ref}/client_secret")
        if not client_id or (required_secret and not client_secret):
            raise ConnectorError("connection has no client credentials configured")
        out = {"client_id": client_id}
        if client_secret:
            out["client_secret"] = client_secret
        return out

    def _parse_access(self, body: dict[str, Any]) -> tuple[str, float]:
        token = body.get("access_token")
        if not isinstance(token, str) or not token:
            raise ConnectorError("token endpoint returned no access token")
        try:
            expires_in = float(body.get("expires_in", 3600))
        except (TypeError, ValueError):
            expires_in = 3600.0
        return token, expires_in

    async def _post(self, manifest: ConnectorManifest, url: str, form: dict[str, str]) -> dict[str, Any]:
        try:
            async with self._client_factory(manifest) as client:
                resp = await client.post(url, data=form, headers={"Accept": "application/json"}, timeout=10.0)
        except httpx.TimeoutException:
            raise ConnectorTimeout("token endpoint timed out") from None
        except httpx.HTTPError:
            raise UpstreamError(None, "token endpoint unreachable") from None
        try:
            body = resp.json()
        except ValueError:
            body = None
        if resp.status_code != 200 or not isinstance(body, dict):
            error = body.get("error") if isinstance(body, dict) and isinstance(body.get("error"), str) else None
            raise TokenEndpointError(resp.status_code, error)
        return body

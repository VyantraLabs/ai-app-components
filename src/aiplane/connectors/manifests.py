"""Loading and validating connector manifests.

Why: a manifest is the only thing a new connector adds. Everything dangerous about it
(hosts it may reach, how it authenticates, which operations mutate) is checked here
before the registry will ever approve it, and fingerprinted so later edits are caught.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from urllib.parse import urlsplit

import yaml
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .contracts import ConnectorManifest
from .egress import host_matches, validate_host_patterns

FORBIDDEN_HEADERS = {"authorization", "proxy-authorization", "cookie", "x-api-key", "x-auth-token"}
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


class ManifestError(ValueError):
    """The manifest is malformed or unsafe."""


def _host_of(url: str, what: str) -> str:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise ManifestError(f"{what} must be an https url")
    if parts.username or parts.password or "@" in parts.netloc:
        raise ManifestError(f"{what} must not contain userinfo")
    return parts.hostname


def validate_manifest(manifest: ConnectorManifest, *, plugin_handles_auth: bool = False) -> None:
    if not _NAME.match(manifest.name):
        raise ManifestError("connector name must be lowercase letters, digits and underscores")
    try:
        validate_host_patterns(manifest.allowed_hosts)
    except ValueError as exc:
        raise ManifestError(str(exc)) from None
    if not manifest.allowed_hosts:
        raise ManifestError("allowed_hosts must not be empty")

    if manifest.binding == "rest" and not manifest.base_url:
        raise ManifestError("binding 'rest' needs base_url")
    if manifest.binding == "plugin" and not manifest.plugin_class:
        raise ManifestError("binding 'plugin' needs plugin_class")
    if manifest.plugin_class and ":" not in manifest.plugin_class:
        raise ManifestError("plugin_class must look like 'package.module:ClassName'")

    urls = []
    if manifest.base_url:
        urls.append(("base_url", manifest.base_url))
    if manifest.oauth:
        urls.append(("oauth.token_url", manifest.oauth.token_url))
        if manifest.oauth.authorize_url:
            urls.append(("oauth.authorize_url", manifest.oauth.authorize_url))
    for what, url in urls:
        host = _host_of(url, what)
        if not host_matches(host, manifest.allowed_hosts):
            raise ManifestError(f"{what} host {host!r} is not in allowed_hosts")

    if manifest.auth_mode in ("delegated_user", "service_account") and manifest.oauth is None and not plugin_handles_auth:
        raise ManifestError(f"auth_mode {manifest.auth_mode!r} needs an oauth block")
    if manifest.oauth and manifest.oauth.flow == "auth_code" and not manifest.oauth.authorize_url:
        raise ManifestError("oauth flow 'auth_code' needs authorize_url")

    seen: set[str] = set()
    for op in manifest.operations:
        if not _NAME.match(op.name):
            raise ManifestError(f"operation name {op.name!r} is not valid")
        if op.name in seen:
            raise ManifestError(f"duplicate operation {op.name!r}")
        seen.add(op.name)
        if op.kind == "action" and not op.input_schema:
            raise ManifestError(f"action operation {op.name!r} needs a non-empty input_schema")
        if op.timeout_s <= 0 or op.max_response_bytes <= 0:
            raise ManifestError(f"operation {op.name!r} needs positive timeout_s and max_response_bytes")
        try:
            Draft202012Validator.check_schema(op.input_schema)
        except SchemaError:
            raise ManifestError(f"operation {op.name!r} has an invalid input_schema") from None
        headers = op.binding_config.get("headers") or {}
        bad = [h for h in headers if h.lower() in FORBIDDEN_HEADERS]
        if bad:
            raise ManifestError(f"operation {op.name!r} sets auth headers in the manifest: {bad}")
        if manifest.binding == "rest" and not op.binding_config.get("path"):
            raise ManifestError(f"rest operation {op.name!r} needs binding_config.path")


def load_manifest(path: str | Path, *, plugin_handles_auth: bool = False) -> ConnectorManifest:
    try:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ManifestError(f"{path}: invalid yaml: {exc}") from None
    if not isinstance(data, dict):
        raise ManifestError(f"{path}: manifest must be a mapping")
    manifest = ConnectorManifest.model_validate(data)
    validate_manifest(manifest, plugin_handles_auth=plugin_handles_auth)
    return manifest


def load_manifests(directory: str | Path) -> dict[tuple[str, str], ConnectorManifest]:
    out: dict[tuple[str, str], ConnectorManifest] = {}
    for path in sorted(Path(directory).glob("*.y*ml")):
        m = load_manifest(path)
        key = (m.name, m.version)
        if key in out:
            raise ManifestError(f"{path}: duplicate manifest {key}")
        out[key] = m
    return out


def manifest_fingerprint(manifest: ConnectorManifest) -> str:
    blob = json.dumps(manifest.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()

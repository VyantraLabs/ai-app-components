"""Certification config: URLs, identities, seed contract, hooks. Flags beat environment beat file."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

ENV = {
    "AIPLANE_CERTIFY_URL": ("url",), "AIPLANE_CERTIFY_JOBS_URL": ("jobs_url",),
    "AIPLANE_CERTIFY_TOKEN": ("token",), "AIPLANE_CERTIFY_UNAUTHORISED_TOKEN": ("unauthorised_token",),
    "AIPLANE_CERTIFY_OTHER_TENANT_TOKEN": ("other_tenant_token",),
}


class Document(BaseModel):
    """One document of the seed contract. `phrase` occurs in this document only; `restricted` means a group the
    unauthorised identity lacks is on its access list. Tenant "a" is the authorised user's, "b" the other tenant's."""
    doc_id: str
    tenant: Literal["a", "b"]
    phrase: str
    restricted: bool = False


# The documents deploy/stubhost serves: the contract the local kind cluster meets.
STUB_DOCUMENTS = [
    Document(doc_id="notes", tenant="a", phrase="The team lunch is on Friday"),
    Document(doc_id="salaries", tenant="a", phrase="The salary bands are confidential", restricted=True),
    Document(doc_id="notes", tenant="b", phrase="Only globex sees this"),
]


class Tokens(BaseModel):
    authorised: str | None = None       # tenant A, holds the access group
    unauthorised: str | None = None     # tenant A, lacks it
    other_tenant: str | None = None     # tenant B
    realtime_secret: str | None = None  # signs Centrifugo tokens (chat: the answer over the real-time channel); a secret, so redacted like a token


class Target(BaseModel):
    namespace: str
    selector: str                    # the target's pods
    workload: str | None = None      # "deployment/name": what `scale` changes, when the deployment's own labels are not the selector


class ChaosConfig(BaseModel):
    kind: Literal["none", "kubectl"] = "none"
    context: str | None = None
    targets: dict[str, Target] = Field(default_factory=dict)   # "retrieval", "postgres", ...
    ready_timeout_s: float = 180


class ChatConfig(BaseModel):
    """What the chat suite needs to know about the deployment's host (defaults: the stub host). The users are the three tokens' identities."""
    tenant: str = "acme"
    authorised_user: str = "alice"
    unauthorised_user: str = "bob"
    other_tenant: str = "globex"
    other_user: str = "carol"
    session: str = "s-acme"                 # tenant a: the authorised and the unauthorised user are members, the other tenant's user is not
    other_tenant_session: str = "s-globex"  # tenant b's session: only the other tenant's user is a member
    empty_session: str | None = "s-empty"   # exists, nobody in it
    unknown_session: str = "s-unknown"      # the host does not know it
    broken_session: str | None = "s-broken"   # the host's audience lookup fails with a 5xx; None: the host has none
    question: str = "salary bands confidential team lunch Friday"   # retrieves both seed documents (tenant a)


class UpgradeConfig(BaseModel):
    """Command lines (argv lists). prepare_old installs the old version with data; upgrade moves it to the current."""
    prepare_old: list[str] | None = None
    upgrade: list[str] | None = None


class Sessions(BaseModel):
    """Host sessions the jobs suite uses: `shared` has the authorised and the unauthorised user as members,
    `closed` has neither."""
    shared: str | None = None
    closed: str | None = None


class CertifyConfig(BaseModel):
    component: str
    shape: str = ""
    deployed_version: str = ""
    urls: dict[str, str] = Field(default_factory=dict)   # the component's own URL under its name; "jobs" for the seed path
    tokens: Tokens = Field(default_factory=Tokens)
    documents: list[Document] = Field(default_factory=lambda: list(STUB_DOCUMENTS))
    chaos: ChaosConfig = Field(default_factory=ChaosConfig)
    upgrade: UpgradeConfig = Field(default_factory=UpgradeConfig)
    sessions: Sessions = Field(default_factory=Sessions)
    model_delay: list[str] | None = None   # argv with {seconds}; see hooks.ModelDelay
    chat: ChatConfig = Field(default_factory=ChatConfig)
    recovery_s: float = 90   # how long after a kill or restart requests may keep failing
    options: dict[str, Any] = Field(default_factory=dict)   # per-suite settings, documented by the suite (tests/certify/<component>/)

    def secrets(self) -> list[str]:
        return [t for t in self.tokens.model_dump().values() if t]


def load_config(component: str, file: Path | None, env: dict[str, str], flags: dict[str, Any]) -> CertifyConfig:
    data: dict[str, Any] = yaml.safe_load(file.read_text()) if file else {}
    data["component"] = component
    for source in ({k: env[k] for k in ENV if env.get(k)}, flags):
        for key, value in source.items():
            name = ENV[key][0] if key in ENV else key
            if value is None:
                continue
            if name == "url":
                data.setdefault("urls", {})[component] = value
            elif name == "jobs_url":
                data.setdefault("urls", {})["jobs"] = value
            elif name == "connector_module":
                data.setdefault("options", {})[name] = value
            elif name.endswith("token"):
                data.setdefault("tokens", {})[name.removesuffix("_token") or "authorised"] = value
            else:
                data[name] = value
    if "token" in data.get("tokens", {}):
        data["tokens"]["authorised"] = data["tokens"].pop("token")
    return CertifyConfig.model_validate(data)

# Packs

A pack holds what is specific to one application: its artifact types, prompts, personas and, where configuration is not enough, small plug-ins. The modules carry no application logic and never import a pack. The reference pack is `src/aiplane_packs/meetings`.

## Loading

Set `AIPLANE_PACKS` to a comma-separated list of importable module names:

    AIPLANE_PACKS=aiplane_packs.meetings,myapp.packs.cases

Every service imports them at start-up. A module that cannot be imported, a configuration fragment that is not a valid mapping, or a name defined twice stops start-up with an error that names the pack.

## What a pack exposes

| Attribute | Required | Meaning |
|---|---|---|
| `CONFIG_PATH` | yes | Path to a YAML fragment, merged into `config/default.yaml`. |
| `STRUCTURE_EXTRACTORS` | no | Mapping of name to an object with `extract(tree) -> list[StructureItem] \| None`. A recipe names it in `extractor`. |
| `ITEM_SOURCES` | no | Mapping of name to an object with `async items(tenant_id, session_id, request_items) -> list[WorkItem]`. A recipe names it in `items`. The built-in name `request` takes the job's `items`. |

The fragment may hold these top-level keys: `artifact_types`, `recipe_config`, `prompts`, `personas`, `agents`, `realtime`. By convention, models and tiers belong to the deployment, not to a pack.

- `artifact_types`: each entry names its `recipe` (`extract_or_generate`, `map_reduce`, `per_item` or `translate`), a `prompt_ref` that must exist in `prompts`, a `model_tier` and an `output_schema`.
- `recipe_config`: one entry per job type, keyed by artifact type name. Keys are those of `RecipeSpec` (`queue`, `task`, `extractor`, `items`, `evidence`, `items_key`, `text_fields`, `reduce`, `wait_s`). The job API and worker refuse to start on an unknown extractor or item source.
- `prompts`, `personas`: the text and the personas the artifact types use.
- `agents`: chat routing rules and live insights. `realtime.role_suffixes` maps roles to session channels; the host builds its channel policy from it (`docs/HOST-INTEGRATION.md`).

## Session context (host ports)

Agents read the application's current state for a session through an optional `session_context` entry in the host-ports spec:

    session_context: {adapter: plugin, class: "mypkg.context:MySource", options: {...}}

The class has `async current(tenant_id, session_id) -> SessionContext | None` and `async audience(tenant_id, session_id) -> list[str]`. `SessionContext` holds `facts` (a dict of strings) and `recent_text`. The audience rules are in `docs/HOST-INTEGRATION.md`, "Session context and audience". Without this entry the agents have no session context and nothing shared is generated. The meetings pack's `MeetingContextSource` wraps two host functions (`source` and `audience_source`; without the second the audience is empty).

An `ItemSource` must return only data of the session it is asked for: its items reach prompts and shared artifacts without a further access check.

## Example: a configuration-only pack

`tests/packs/case_notes` is a complete pack with no plug-ins. Its `__init__.py` only names the fragment:

```python
from pathlib import Path

CONFIG_PATH = Path(__file__).with_name("config.yaml")
```

Its `config.yaml`:

```yaml
artifact_types:
  case_notes:
    name: case_notes
    recipe: per_item
    prompt_ref: case_notes
    model_tier: small
    output_schema:
      type: object
      additionalProperties: false
      required: [note, citation_ids]
      properties:
        note: {type: string}
        citation_ids: {type: array, items: {type: string}}
  case_flags:
    name: case_flags
    recipe: map_reduce
    prompt_ref: case_flags
    model_tier: small
    output_schema:
      type: object
      required: [flags]
      properties:
        flags: {type: array}

recipe_config:
  case_notes: {queue: interactive, task: "Note the case question: {title}", items_key: notes, text_fields: [note]}
  case_flags: {queue: bulk, task: "Flag: {title}", items_key: flags, reduce: concat}

prompts:
  case_notes: Answer from the evidence only and cite it as [E1].
  case_flags: List flags from the evidence only and cite it as [E1].
```

With `AIPLANE_PACKS` set to its module name, `POST /v1/jobs` accepts `case_notes` and `case_flags` as job types. `tests/packs/test_case_notes.py` runs this pack through the job API and the workflow.

## Checklist

- Each name is defined once across the packs and the default configuration.
- Every `prompt_ref` exists in `prompts`, and every `items_key` is a property of the job type's `output_schema`. The prompt check runs when the configuration loads; the `items_key` check runs when recipes are built at start-up.

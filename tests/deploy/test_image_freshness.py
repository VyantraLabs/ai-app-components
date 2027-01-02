"""Image freshness: every image carries the git sha it was built from, and every install is followed by a pod-by-pod digest check."""
import json
import os
import stat
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "deploy/local"
VERIFY = LOCAL / "verify-images.sh"
SHA = ROOT / "deploy/docker/git-sha.sh"
D1, D2 = "sha256:" + "a" * 64, "sha256:" + "b" * 64


def test_every_build_path_labels_the_git_sha():
    assert "org.aiplane.git-sha" in (ROOT / "deploy/docker/build.sh").read_text()
    stub = (LOCAL / "build-images.sh").read_text().split("stubhost)")[1].split(";;")[0]
    assert "org.aiplane.git-sha" in stub


def test_every_install_path_verifies_images():
    lib = (LOCAL / "smoke/lib.sh").read_text()
    for fn in ("shape_install()", "shape_upgrade()"):
        assert "verify-images.sh" in lib.split(fn)[1].split("\n}")[0], fn
    assert "verify-images.sh" in (ROOT / "bench/run.sh").read_text().split("helm_apply()")[1].split("\n}")[0]
    assert "verify-images.sh" in (LOCAL / "certify/upgrade.sh").read_text().split("helm_shape()")[1].split("\n}")[0]
    assert "verify-images.sh" in (LOCAL / "smoke/job-db.sh").read_text().split("hm upgrade")[1]
    assert "verify-images.sh" in (LOCAL / "smoke/shape-g.sh").read_text().split("hm upgrade")[1]
    # nothing else installs a release behind the check's back
    for path in [*LOCAL.rglob("*.sh"), ROOT / "bench/run.sh"]:
        if path.name not in {"lib.sh", "run.sh", "upgrade.sh", "job-db.sh", "shape-g.sh"}:
            assert "hm install" not in path.read_text() and "hm upgrade" not in path.read_text(), path


def inspecti(label):
    return {"info": {"imageSpec": {"config": {"Labels": {"org.aiplane.git-sha": label} if label else {}}}}}


def run_verify(tmp_path, pods, host, env_extra=None, node=None, node_label=None):
    """Runs verify-images.sh against a fake kubectl (canned pod list) and a fake docker (canned host images)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    (tmp_path / "pods.json").write_text(json.dumps(pods))
    (tmp_path / "host.json").write_text(json.dumps(host))
    (tmp_path / "node.json").write_text(json.dumps({"images": node or []}))
    (tmp_path / "inspecti.json").write_text(json.dumps(inspecti(node_label)))
    kubectl = (
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  *get-contexts*) echo kind-aiplane-local;;\n'
        '  *current-context*) echo kind-aiplane-local;;\n'
        f'  *"get ns"*) echo namespace/aiplane-shape-f;;\n'
        f'  *"get pods"*) cat {tmp_path}/pods.json;;\n'
        "esac\n"
    )
    docker = (
        "#!/bin/sh\n"
        'case "$1" in exec) case "$*" in *inspecti*) cat ' + f'{tmp_path}/inspecti.json' + ';; *) cat ' + f'{tmp_path}/node.json' + ';; esac;; *)\n'
        f'exec {os.sys.executable} -I -c \'import json,sys; h=json.load(open("{tmp_path}/host.json")).get(sys.argv[3]); '
        'sys.exit(1) if h is None else print(h[0], h[1])\' "$@";; esac\n'
    )
    for name, body in (("kubectl", kubectl), ("docker", docker)):
        (bin_dir / name).write_text(body)
        (bin_dir / name).chmod(0o755)
    env = {k: v for k, v in os.environ.items() if k != "AIPLANE_SKIP_IMAGE_CHECK"}
    env.update({"PATH": f"{bin_dir}:{os.environ['PATH']}", "PY": os.sys.executable, **(env_extra or {})})
    return subprocess.run([str(VERIFY), "aiplane-shape-f"], check=False, env=env, capture_output=True, text=True)


def pod(name, image, digest):
    status = {"image": image, "imageID": f"docker.io/library/import-x@{digest}"}
    return {"metadata": {"name": name}, "status": {"containerStatuses": [status]}}


def head_label():
    return subprocess.run([str(SHA)], capture_output=True, text=True, check=True).stdout.strip()


def test_script_files_are_executable():
    for path in (VERIFY, SHA):
        assert path.stat().st_mode & stat.S_IXUSR, path


def test_fresh_pods_pass(tmp_path):
    pods = {"items": [pod("w-1", "docker.io/library/aiplane-worker:local", D1)]}
    res = run_verify(tmp_path, pods, {"aiplane-worker:local": [D1, head_label()]})
    assert res.returncode == 0, res.stdout + res.stderr
    assert "w-1" in res.stdout and "OK" in res.stdout and "STALE" not in res.stdout


def test_manifest_digest_in_the_pod_resolves_through_the_node(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:local", D2)]}
    node = [{"id": D1, "repoDigests": [f"docker.io/library/import-x@{D2}"]}]
    res = run_verify(tmp_path, pods, {"aiplane-worker:local": [D1, head_label()]}, node=node)
    assert res.returncode == 0, res.stdout + res.stderr
    stale = [{"id": "sha256:" + "c" * 64, "repoDigests": [f"docker.io/library/import-x@{D2}"]}]
    assert run_verify(tmp_path, pods, {"aiplane-worker:local": [D1, head_label()]}, node=stale).returncode != 0


def test_containerd_store_label_match_passes_and_label_mismatch_is_stale(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:local", D2)]}   # host id is an index digest, node id differs
    host = {"aiplane-worker:local": [D1, head_label()]}
    res = run_verify(tmp_path, pods, host, node_label=head_label())
    assert res.returncode == 0, res.stdout + res.stderr
    assert run_verify(tmp_path, pods, host, node_label="0" * 40).returncode != 0
    assert run_verify(tmp_path, pods, host, node_label=None).returncode != 0


def old_label():
    return subprocess.run(["git", "-C", str(ROOT), "rev-parse", "v0.2.0^{commit}"], capture_output=True, text=True, check=True).stdout.strip()


def test_old_tag_is_checked_against_the_tag_commit_not_the_tree(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:v0.2.0", D2)]}   # containerd store: host id differs from the node's
    host = {"aiplane-worker:v0.2.0": [D1, old_label()]}
    res = run_verify(tmp_path, pods, host, node_label=old_label())
    assert res.returncode == 0, res.stdout + res.stderr
    assert run_verify(tmp_path, pods, host, node_label="0" * 40).returncode != 0      # the pod runs another image
    assert run_verify(tmp_path, pods, host, node_label=None).returncode != 0          # node image without the label
    # an old image built without the label, or from another commit, is not the v0.2.0 build
    assert run_verify(tmp_path, pods, {"aiplane-worker:v0.2.0": [D1, ""]}, node_label=old_label()).returncode != 0
    other = {"aiplane-worker:v0.2.0": [D1, head_label()]}
    assert run_verify(tmp_path, pods, other, node_label=head_label()).returncode != 0
    # same store, ids equal: the label must still be the tag's
    ok = {"items": [pod("w-1", "aiplane-worker:v0.2.0", D1)]}
    assert run_verify(tmp_path, ok, host).returncode == 0
    assert run_verify(tmp_path, ok, {"aiplane-worker:v0.2.0": [D1, ""]}).returncode != 0


def test_upgrade_builds_the_old_images_with_the_tag_commit_label():
    text = (LOCAL / "certify/upgrade.sh").read_text().split("build_old()")[1].split("\n}")[0]
    assert "org.aiplane.git-sha" in text and "^{commit}" in text


def test_digest_mismatch_is_stale(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:local", D2)]}
    res = run_verify(tmp_path, pods, {"aiplane-worker:local": [D1, head_label()]})
    assert res.returncode != 0 and "STALE" in res.stdout


def test_label_from_another_tree_is_stale(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:local", D1)]}
    res = run_verify(tmp_path, pods, {"aiplane-worker:local": [D1, "0" * 40 + "-dirty"]})
    assert res.returncode != 0 and "STALE" in res.stdout


def test_image_without_a_host_build_fails(tmp_path):
    pods = {"items": [pod("w-1", "aiplane-worker:local", D1)]}
    res = run_verify(tmp_path, pods, {})
    assert res.returncode != 0 and "no build" in res.stdout


def test_other_images_are_ignored_and_escape_hatch_warns(tmp_path):
    pods = {"items": [pod("pg-0", "docker.io/pgvector/pgvector:pg16", D1)]}
    assert run_verify(tmp_path, pods, {}).returncode == 0
    stale = {"items": [pod("w-1", "aiplane-worker:local", D2)]}
    res = run_verify(tmp_path, stale, {"aiplane-worker:local": [D1, head_label()]}, {"AIPLANE_SKIP_IMAGE_CHECK": "1"})
    assert res.returncode == 0 and "WARNING" in res.stderr


def run_load(tmp_path, host, nodes, labels=None, ctr_err="ctr: fake import warning"):
    """Runs build-images.sh's load() with a fake docker/kind/kubectl; `nodes` is the node image list before and after a crictl rmi."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    (tmp_path / "host.json").write_text(json.dumps([host]))
    for n, images in enumerate(nodes):
        (tmp_path / f"node{n}.json").write_text(json.dumps({"images": images}))
    for n, label in enumerate(labels or []):
        (tmp_path / f"inspecti{n}.json").write_text(json.dumps(inspecti(label)))
    (tmp_path / "state").write_text("0")
    docker = (
        "#!/bin/sh\n"
        f'case "$1" in image) cat {tmp_path}/host.json;;\n'
        f'save) shift; while [ "$1" != -o ]; do shift; done; echo "tar" > "$2"; echo "$2" >> {tmp_path}/archives.log;;\n'
        f'exec) case "$*" in *inspecti*) cat {tmp_path}/inspecti$(cat {tmp_path}/state).json;; *rmi*) echo "$*" >> {tmp_path}/rmi.log; echo 1 > {tmp_path}/state;; '
        f'*ctr*) cat >/dev/null; echo "ctr $*" >> {tmp_path}/ctr.log; echo "{ctr_err}" >&2; echo 1 > {tmp_path}/state;; '
        f'*df*) echo FAKE-DF-OF-NODE;; '
        f'*) cat {tmp_path}/node$(cat {tmp_path}/state).json;; esac;; esac\n'
    )
    kubectl = '#!/bin/sh\ncase "$*" in *get-contexts*|*current-context*) echo kind-aiplane-local;; esac\n'
    for name, body in (("docker", docker), ("kubectl", kubectl), ("kind", f'#!/bin/bash\ncase "$*" in "load image-archive"*) test -s "${{!#}}" || exit 9; echo "kind $*" >> {tmp_path}/kind.log;; *) exit 9;; esac\necho "kind: fake warning" >&2\n')):
        (bin_dir / name).write_text(body)
        (bin_dir / name).chmod(0o755)
    text = (LOCAL / "build-images.sh").read_text()
    funcs = text[text.index("PY="): text.index('case "${1:-slim}"')]
    script = f'source "{LOCAL}/lib.sh"; guard; NODE=n; {funcs}\nload aiplane-worker:local'
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "PY": os.sys.executable}
    return subprocess.run(["bash", "-c", script], check=False, env=env, capture_output=True, text=True)


def node_image(image_id, *repo_digests, tag="docker.io/library/aiplane-worker:local"):
    return {"id": image_id, "repoTags": [tag] if tag else [], "repoDigests": [f"x@{d}" for d in repo_digests]}


def test_load_accepts_the_node_id_as_config_or_manifest_digest(tmp_path):
    host = {"Id": D1, "Descriptor": {"digest": D2}}
    assert run_load(tmp_path, host, [[node_image(D1)]]).returncode == 0
    res = run_load(tmp_path, host, [[node_image(D2)]])   # CI: the node's id is the manifest digest
    assert res.returncode == 0, res.stderr
    assert not (tmp_path / "rmi.log").exists()


def test_load_removes_a_stale_image_by_id_and_reloads(tmp_path):
    host = {"Id": D1}
    stale, fresh = "sha256:" + "c" * 64, node_image(D1)
    res = run_load(tmp_path, host, [[node_image(stale)], [fresh]])
    assert res.returncode == 0, res.stderr
    assert "crictl rmi " + stale in (tmp_path / "rmi.log").read_text()


def test_load_exits_4_when_still_stale_after_reload(tmp_path):
    stale = node_image("sha256:" + "c" * 64)
    res = run_load(tmp_path, {"Id": D1}, [[stale], [stale]])
    assert res.returncode == 4 and "not the image built" in res.stderr


def test_load_accepts_every_way_the_node_may_name_the_image(tmp_path):
    for tag in ("aiplane-worker:local", "localhost/aiplane-worker:local", "docker.io/library/aiplane-worker:local"):
        res = run_load(tmp_path, {"Id": D1}, [[node_image(D1, tag=tag)]])
        assert res.returncode == 0, (tag, res.stderr)
    res = run_load(tmp_path, {"Id": D1}, [[node_image(D1, D2, tag=None)]])   # imported without a tag: found by digest
    assert res.returncode == 0, res.stderr


def test_load_removes_a_stale_image_whatever_its_name(tmp_path):
    stale = "sha256:" + "c" * 64
    res = run_load(tmp_path, {"Id": D1}, [[node_image(stale, tag="localhost/aiplane-worker:local")], [node_image(D1)]])
    assert res.returncode == 0, res.stderr
    assert "crictl rmi " + stale in (tmp_path / "rmi.log").read_text()


def test_load_exits_4_and_shows_the_node_entries_when_the_image_is_not_listed(tmp_path):
    other = {"id": D2, "repoTags": ["docker.io/library/aiplane-workerx:local"], "repoDigests": []}
    res = run_load(tmp_path, {"Id": D1}, [[other], [other]])
    assert res.returncode == 4 and "does not list" in res.stderr
    assert "no entry for aiplane-worker:local" in res.stderr and "aiplane-workerx" in res.stderr


def label_host(label):
    return {"Id": D1, "Descriptor": {"digest": D1}, "Config": {"Labels": {"org.aiplane.git-sha": label}}}


def test_load_accepts_equal_labels_when_the_ids_differ_containerd_store(tmp_path):
    res = run_load(tmp_path, label_host("abc"), [[node_image("sha256:" + "c" * 64)]], ["abc"])
    assert res.returncode == 0, res.stderr
    assert not (tmp_path / "rmi.log").exists()
    res = run_load(tmp_path, label_host("abc-dirty"), [[node_image("sha256:" + "c" * 64)]], ["abc-dirty"])
    assert res.returncode == 0, res.stderr


def test_load_removes_and_reloads_when_labels_differ_then_accepts_equal_labels(tmp_path):
    stale = "sha256:" + "c" * 64
    res = run_load(tmp_path, label_host("new"), [[node_image(stale)], [node_image("sha256:" + "d" * 64)]], ["old", "new"])
    assert res.returncode == 0, res.stderr
    assert "crictl rmi " + stale in (tmp_path / "rmi.log").read_text()


def test_load_exits_4_with_label_diagnostics_when_still_stale(tmp_path):
    stale = "sha256:" + "c" * 64
    res = run_load(tmp_path, label_host("new"), [[node_image(stale)], [node_image(stale)]], ["old", "old"])
    assert res.returncode == 4
    assert "label new" in res.stderr and "label old" in res.stderr and stale in res.stderr
    # no label on the node side: only the digest path can accept
    assert run_load(tmp_path, label_host("new"), [[node_image(stale)], [node_image(stale)]], [None, None]).returncode == 4


def test_load_goes_through_an_archive_that_is_removed_afterwards(tmp_path):
    res = run_load(tmp_path, {"Id": D1}, [[node_image(D1)]])
    assert res.returncode == 0, res.stderr
    assert "--name aiplane-local --nodes n" in (tmp_path / "kind.log").read_text()
    assert not Path((tmp_path / "archives.log").read_text().strip()).exists()


def test_load_retries_through_ctr_when_the_node_lacks_the_image_after_the_first_try(tmp_path):
    res = run_load(tmp_path, {"Id": D1}, [[], [node_image(D1)]])
    assert res.returncode == 0, res.stderr
    assert "images import --all-platforms" in (tmp_path / "ctr.log").read_text()
    assert not (tmp_path / "rmi.log").exists()   # nothing listed, so nothing to remove by id
    assert not Path((tmp_path / "archives.log").read_text().splitlines()[-1]).exists()


def test_load_prints_the_real_error_and_exits_4_when_the_node_never_lists_the_image(tmp_path):
    res = run_load(tmp_path, {"Id": D1}, [[], []], ctr_err="ctr: failed to unpack: no space left on device")
    assert res.returncode == 4
    assert "does not list" in res.stderr
    assert "no space left on device" in res.stderr and "kind: fake warning" in res.stderr and "FAKE-DF-OF-NODE" in res.stderr
    assert not Path((tmp_path / "archives.log").read_text().splitlines()[-1]).exists()

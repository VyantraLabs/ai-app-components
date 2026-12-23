# Sourced by the scripts here. Every kubectl/helm call must go through `kc`/`hm`: they pin the context.
CTX=kind-aiplane-local
CLUSTER=aiplane-local
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"

# Refuse unless the cluster exists and the *current* context is also ours (a stray kubectl in another
# shell must not matter, but a changed current-context is a sign something is off).
guard() {
  if ! kubectl config get-contexts -o name | grep -qx "$CTX"; then
    echo "refusing: context $CTX not found (run deploy/local/up.sh)" >&2; exit 2
  fi
  cur="$(kubectl config current-context 2>/dev/null || true)"
  if [ "$cur" != "$CTX" ]; then
    echo "refusing: current context is '$cur', expected $CTX (kubectl config use-context $CTX)" >&2; exit 2
  fi
}
kc() { kubectl --context "$CTX" "$@"; }
hm() { helm --kube-context "$CTX" "$@"; }

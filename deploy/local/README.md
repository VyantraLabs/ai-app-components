# Local on-prem-shaped Kubernetes test bed

kind cluster `aiplane-local` (1 control plane + 1 worker labelled `aiplane.io/pool=parse`), Calico CNI
(v3.32.4, so NetworkPolicy is enforced), dependencies in namespace `aiplane-deps`. No cloud account is used.
The only kube context is `kind-aiplane-local`; every script refuses to run if it is missing or not current,
and passes `--context` itself.

```
deploy/local/up.sh            # create cluster + Calico + NetworkPolicy enforcement proof (about 5 min)
deploy/local/deps.sh up       # apply deploy/local/deps/, wait for Ready  (down | status)
deploy/local/probe.sh         # one-line probe of each dependency, from another namespace
deploy/local/build-images.sh  # slim (default) | parse | stubhost | all ; see IMAGES.md
deploy/local/status.sh
deploy/local/down.sh          # or: kind delete cluster --name aiplane-local
```

Service names (fixed): `postgres.aiplane-deps.svc:5432` (db/user `aiplane`, password `aiplane-dev`, superuser),
`valkey...:6379`, `redis...:6379`, `temporal...:7233`, `nats...:4222`, `centrifugo...:8000`
(dev api key/token secret as in compose; engine broker = valkey, `CENTRIFUGO_BROKER=redis deploy/local/deps.sh up`
switches), `minio...:9000` (`aiplane` / `aiplane-dev-secret`, bucket `aiplane-staging`). `aiplane-deps` has no
NetworkPolicy, so every namespace can reach it. All credentials are the public compose dev values.

Docker rules: kind creates the node containers `aiplane-local-control-plane` and `aiplane-local-worker`
itself (not `aiplane-` prefixed by us, no compose label); that is the only deviation. Image builds are tagged
`aiplane-*:local` with the compose-project label. Nothing here prunes anything.

Known limits
- Docker Desktop kernel 6.10.14-linuxkit has no Landlock: only the seccomp layer of the parse sandbox runs here (the pod starts because Landlock is not required with `parseSlots` 1 and no token env).
- MinIO keeps its data in an emptyDir: scaling it to 0 loses the bucket; `smoke/lib.sh` `ensure_bucket` re-creates it.
- Temporal is the real server (`temporalio/server:1.33.0`, all services in one pod) on the PostgreSQL above:
  databases `temporal` and `temporal_visibility`, schema applied by an idempotent init container
  (`admin-tools:1.33.0`), `default` namespace made by the `temporal-ns-init` Job. Workflows survive a pod restart
  (proved by deleting the pod mid-workflow). Dynamic config is `deploy/temporal/dynamicconfig.yaml` (ConfigMap
  `temporal-dynamicconfig`, made by `deps.sh up`), so fairness is per queue as on a real server. No web UI here
  (the server image has none); `numHistoryShards` is 4 and cannot change without wiping the databases.
  `deps.sh down` deletes the Postgres PVC and with it the workflows.
- Postgres data lives on a local-path PVC and is deleted by `deps.sh down`; MinIO is emptyDir.
- Images are loaded into the worker only. `build.sh` gained an optional `ONLY="name ..."` filter.
- Disk is tight: `build-images.sh` refuses below 10 GB (slim) / 16 GB (parse) free.

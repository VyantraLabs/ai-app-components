# Local images (arm64, tag `local`)

Built by `build-images.sh` through `deploy/docker/build.sh` (label `com.docker.compose.project=aiplane`),
loaded into node `aiplane-local-worker` only. Sizes: docker (uncompressed) / containerd in the node.

| Image | Docker size | In node |
| --- | --- | --- |
| aiplane-retrieval-api:local | 248 MB | 257 MB |
| aiplane-job-api:local | 249 MB | 257 MB |
| aiplane-chat-api:local | 281 MB | 291 MB |
| aiplane-worker:local | 325 MB | 336 MB |
| aiplane-bridge:local | 172 MB | 178 MB |
| aiplane-migrate:local | 365 MB | 376 MB |
| aiplane-worker-parse:local | NOT BUILT (about 2.4 GB; needs >= 16 GB free to start, 13 GB free when last checked) | |

`aiplane-stubhost:local` (204 MB): `build-images.sh stubhost`. It also serves a fake model gateway (`/v1/chat/completions`, `/v1/embeddings`; delay by `STUBHOST_GATEWAY_DELAY_S` or header `x-stub-delay-s`). Shape smoke tests: `smoke/README.md`.

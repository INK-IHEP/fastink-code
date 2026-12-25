# FastINK Image Publishing

This document defines how `fastink-code` publishes official images and how
`INK/fastink-deploy` consumes them. The deployment repository is commonly
checked out locally as `fastink-dev`.

## Responsibilities

- `fastink-code`
  - build clean publishable images
  - push them to `dockerhub.ihep.ac.cn/ink`
  - provide shared base/profile templates and render logic
  - trigger downstream deployment in `INK/fastink-deploy`
- `INK/fastink-deploy`
  - keep only the IHEP overlay
  - render `base + custom + ihep`
  - mount site configuration and secrets
  - mount private plugin source trees
  - mount preload scripts
  - start the production compose stack

## Published images

The publishing pipeline builds:

- `dockerhub.ihep.ac.cn/ink/fastink-init`
- `dockerhub.ihep.ac.cn/ink/fastink-server`
- `dockerhub.ihep.ac.cn/ink/fastink-redis-cron`
- `dockerhub.ihep.ac.cn/ink/fastink-rootbrowse`
- `dockerhub.ihep.ac.cn/ink/fastink-htcondor`
- `dockerhub.ihep.ac.cn/ink/fastink-xrootd`

Image definitions live under:

- `deploy/images/init/`
- `deploy/images/server/`
- `deploy/images/cron/`
- `deploy/images/rootbrowse/`
- `deploy/images/htcondor/`
- `deploy/images/xrootd/`

## Build bases and flavor

Published images are built with `BASE_IMAGE` pointing at the
`dockerhub.ihep.ac.cn/ink/base-*` mirrors and `BUILD_FLAVOR=ihep`, because the
shared runner cannot pull public bases. `BUILD_FLAVOR=public` (the Dockerfile
default) omits the IHEP AFS/Slurm repositories and uses EPEL Slurm; it is
exercised by the MR test image. User-side build mode resolves the base via
`base_image_source=auto|public|ihep` and passes `build_flavor=public|ihep`.

## Tagging rules

For `main` branch commits:

- build local images only on the shared runner host
- use fixed local tags:
  - `fastink-init:dev-local`
  - `fastink-server:dev-local`
  - `fastink-redis-cron:dev-local`
  - `fastink-rootbrowse:dev-local`
  - `fastink-htcondor:dev-local`
  - `fastink-xrootd:dev-local`
- do not push dev images to the registry

For release tags:

- immutable tag: `<CI_COMMIT_TAG>`
- moving tag: `latest`
- `fastink-xrootd` is tagged with the release, like the other images, and is
  rebuilt uncached (`--no-cache --pull`) so each release carries the current
  EPEL xrootd build.

## Downstream deployment variables

`fastink-code/.gitlab-ci.yml` triggers `INK/fastink-deploy` and passes image names with:

- `FASTINK_SERVER_IMAGE`
- `FASTINK_CRON_IMAGE`
- `FASTINK_ROOTBROWSE_IMAGE`
- `FASTINK_XROOTD_IMAGE`

`INK/fastink-deploy` injects those values into its render step and deploys the
generated stack together with:

- `overlay/docker-compose.ihep.yml`
- `docker-compose.fs.yml`

For dev pipelines it also passes:

- `FASTINK_SKIP_PULL=true`

so the downstream job uses local images already built on the shared runner
machine.

`FASTINK_IMAGE_TAG` remains only as a fallback for manual deployment and local
testing. In CI-triggered deployments, the explicit image variables take
precedence.

## Site layering

Official images stay clean. Site-specific behavior must be layered at runtime:

- plugin sources:
  - mount under `/plugins/...`
  - set `PLUGIN_EDITABLE_DIRS`
- preload scripts:
  - mount under `/opt/preload/...`
  - set `PRELOAD_SCRIPT_DIRS` or `PRELOAD_SCRIPTS`
- sensitive runtime files:
  - overlay config fragments that render into the final `config.yml`
  - SSH authorized keys
  - keytabs
  - certificates
  - cluster-specific mounts

## Render contract

Public users interact with `deploy/bin/fastinkctl`, which persists a `.deploy/`
directory as durable deployment state.

IHEP automation does not maintain `.deploy/`. Instead, `INK/fastink-deploy`
(checked out locally as `fastink-dev`) uses:

- `deploy/render_profile.py`
- `overlay/render.answers.json`
- `overlay/config.ihep.yml`
- `overlay/config.production.yml`
- `overlay/docker-compose.ihep.yml`

The final deployed compose stack is:

1. rendered custom profile from `fastink-code/deploy`
2. IHEP compose overlay
3. filesystem mount overlay

## Required CI variables

For `fastink-code` publishing:

- `DOCKERHUB_USER`
- `DOCKERHUB_PASSWORD`

For release sync:

- `GITLAB_API_TOKEN`
- `GITHUB_TOKEN`
- `GITHUB_HTTP_PROXY` if needed by the runner

For `INK/fastink-deploy` deployment:

- registry credentials usable by `docker login`
- any site-specific overrides such as:
  - `FASTINK_DB_DATA_DEVICE`
  - `FASTINK_DB_PORT_BINDING`
  - `FASTINK_PLUGIN_EDITABLE_DIRS`

## Validation checklist

When changing image definitions or CI:

1. Build all three images locally from `fastink-code`.
2. Confirm the `INK/fastink-deploy` render output resolves with:
   `docker compose -f .generated/docker-compose.yml -f overlay/docker-compose.ihep.yml -f docker-compose.fs.yml config`
3. Confirm the downstream trigger passes explicit image names.
4. Confirm site plugin and preload mounts still match the container entrypoints.

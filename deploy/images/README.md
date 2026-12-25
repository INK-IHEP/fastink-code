# Deploy Images

This directory is for publishable FastINK container images.

Target split:

- `init/`: one-shot deployment initialization image
- `server/`: main FastINK API image
- `cron/`: Redis-backed scheduled task image
- `rootbrowse/`: ROOT browser image
- `htcondor/`: optional local HTCondor all-in-one image
- `xrootd/`: self-maintained XRootD multiuser image
- `repos/`: shared RPM repository definitions for image builds that need them

Design rules:

- keep image definitions in `fastink-code`
- keep secrets and site configuration out of the image
- allow official site deployments to layer plugins and runtime files through `docker-compose`
- keep public deployment templates minimal even when the published images support the full stack
- site deployments should consume these image definitions through `fastink-code/deploy` and `INK/fastink-deploy` overlays

Plugin support for the server image is runtime-driven:

- `PLUGIN_PIP_PACKAGES` installs wheel files or package specs
- `PLUGIN_EDITABLE_DIRS` installs mounted source trees in editable mode

The cron image follows the same layering model. It only ships generic jobs by
default and expects site-specific jobs to be mounted at runtime.

## Local HTCondor AIO Notes

`deploy/images/htcondor/` is intended for local/open-source validation of
FastINK HTCondor submit flows.

Important runtime assumptions:

- the AIO container consumes the shared `/etc-init` account view
- it is expected to receive the same extra filesystem mounts as
  `fastink-server`
- in generic deploy, that usually means at least:

```text
/home/:/home/
```

- it also mounts:

```text
/cvmfs:/cvmfs:ro
```

so that CVMFS-backed job runtimes such as `jupyter` and `rootbrowse` can run
without baking those full software stacks into the AIO image

Current boundary:

- `jupyter` and `rootbrowse` have been validated in local HTCondor AIO using
  shared filesystem semantics and CVMFS
- `vscode` still requires `code-server` inside the execute image

## Base images and build flavor

Deploy build mode resolves every Docker base through
`deploy/lib/base_image_source.py`:

- `public` (the Dockerfile default): `almalinux:9.8`, or
  `htcondor/base:23.0.28-el9` for the AIO image
- `ihep`: the `dockerhub.ihep.ac.cn/ink/base-*` mirrors
- `auto`: probes public first, then IHEP; falls back to public with a warning

`BUILD_FLAVOR=public|ihep` selects site packages for `server` and `rootbrowse`:

- `public`: AlmaLinux/EPEL/HTCondor repositories, EPEL Slurm client, no AFS
- `ihep`: adds the IHEP AFS/Slurm repositories, `openafs-krb5`, and the pinned
  Slurm client

The shared CI runner cannot pull public bases, so dev/release builds pass the
IHEP mirror plus `BUILD_FLAVOR=ihep` explicitly. The MR test image builds the
server with the IHEP base and `BUILD_FLAVOR=public` to cover the non-IHEP
package path.

## Release contract

`fastink-code/.gitlab-ci.yml` is the publishing pipeline for these images.

Tagging policy:

- branch `main`
  - build local runner images only
  - `fastink-init:dev-local`
  - `fastink-server:dev-local`
  - `fastink-redis-cron:dev-local`
  - `fastink-rootbrowse:dev-local`
  - `fastink-htcondor:dev-local`
  - `fastink-xrootd:dev-local`
  - downstream `INK/fastink-deploy` consumes them from the same machine without pull
- git tag `<release>`
  - publish `fastink-init:<release>`
  - publish `fastink-server:<release>`
  - publish `fastink-redis-cron:<release>`
  - publish `fastink-rootbrowse:<release>`
  - publish `fastink-htcondor:<release>`
  - publish `fastink-xrootd:<release>` (rebuilt uncached: current EPEL xrootd)
  - also update `latest`

Consumer contract with `INK/fastink-deploy`:

- `fastink-code` triggers `INK/fastink-deploy` with full image references
- `INK/fastink-deploy` renders a full base stack and deploys those exact image references
- `INK/fastink-deploy` remains responsible for site runtime files, private plugin
  sources, preload scripts, and environment-specific compose settings

## Account sync entrypoints

The `init` image also ships:

- `/usr/local/bin/sync-accounts.sh` — rebuild `/etc-init` from the host account
  database (host files mounted at `/host-etc`), re-applying the fixed service
  identities and publishing each file atomically (one file at a time).
- `/usr/local/bin/sync-accounts-loop.sh` — long-running wrapper used by the
  `fastink-accounts-sync` service (`SLEEP_TIME`, default 60s).

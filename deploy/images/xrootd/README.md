# fastink-xrootd

Self-maintained XRootD image for FastINK. It replaces the external
`dockerhub.ihep.ac.cn/ink/xrootd-multiuser:5.9.0-3` image.

## Versions

| Component | Version |
|---|---|
| Base (public) | `almalinux:9.8` |
| Base (IHEP) | `dockerhub.ihep.ac.cn/ink/base-almalinux:9` |
| XRootD server/client | current EPEL build (no pin; recorded in `/etc/fastink-xrootd-version`) |
| xrootd-multiuser | `2.2.0` (vendored source, tag `v2.2.0-1`) |

The base image is selected by `deploy/lib/base_image_source.py`
(`base_image_source=auto|public|ihep`). The default probes the public
`almalinux:9.8` and falls back to the IHEP base; CI passes the IHEP base
explicitly because its runner cannot reach Docker Hub. The plugin source
is vendored under `vendor/`, so the build does not depend on GitHub being
reachable.

## Build

```bash
# public base
docker build -f deploy/images/xrootd/Dockerfile -t fastink-xrootd:test .

# IHEP base (only when the public registry is unreachable)
docker build \
  --build-arg BASE_IMAGE=dockerhub.ihep.ac.cn/ink/base-almalinux:9 \
  -f deploy/images/xrootd/Dockerfile -t fastink-xrootd:test .
```

The build context is the `fastink-code` repository root.

## Smoke test

```bash
bash deploy/images/xrootd/smoke-test.sh fastink-xrootd:test
```

It verifies:

- `Plugin loaded osg-multiuser` is in the XRootD log (master or proxy log)
- a normal user can `mkdir` a job directory, and the directory is owned by
  that user (not uid 379)
- the user can write inside the new directory
- root requests fail (the multiuser plugin supports normal users only)
- `xrdfs ls -l` matches one of the two layouts `fastink-code` parses: the
  normal one (10-char mode, 7 or 8 fields) and the shortened one for an owner
  without an account (4-char mode, 5 or 6 fields)
- the `/opt` -> `/etc` proxy config copy branch works
- a cmsd-wrapped proxy config fails fast
- the image `HEALTHCHECK` becomes healthy

## Runtime contract

- `XC_ENABLE_MULTIUSER=1` must be set by the deployment.
- The deploy mounts `/etc-init` (account view), `/xrootd` (data root), and
  the rendered `xrootd-proxy.cfg`.
- The proxy config must be xrootd-only. A legacy
  `if exec cmsd ... else ... fi` wrapper is rejected at startup because it
  makes the parser skip `config.d/60-osg-multiuser.cfg` (`ofs.osslib`).
- The healthcheck is a local TCP port check. The multiuser plugin rejects root
  and system UIDs (including the `xrootd` service user), so an xrdfs probe as
  either is not a valid liveness check.

## License

The vendored `xrootd-multiuser` source ships an Apache-2.0 `LICENSE`; it is
installed at `/usr/share/licenses/xrootd-multiuser/LICENSE`. Note that the
upstream spec still says `License: BSD`; the vendored LICENSE is the source of
truth for this image. XRootD itself is installed from EPEL and carries its own
license files in `/usr/share/licenses/`.

## Compatibility and release

- The default pull image is `ink/fastink-xrootd:latest`. CI still runs the
  legacy `--legacy` smoke against `ink/xrootd-multiuser:5.9.0-3` with the new
  compose/config contract until that image is retired.
- The xrootd image is tagged with the release version, like the other images.
  It is rebuilt on every release (`--no-cache --pull`) so the tag is a
  snapshot of the EPEL xrootd build at that moment.
- XRootD itself is not pinned. EPEL keeps only the newest xrootd build, so a
  pinned version disappears as soon as the next one lands
  (`No match for argument: xrootd-server-<version>`) and the image stops
  building. The Dockerfile installs whatever EPEL currently has and records
  the result in `/etc/fastink-xrootd-version`; `--build-arg XROOTD_VERSION=<v>`
  can reproduce a build only while EPEL still carries that package set.
- A major jump changes what the image carries (the multiuser plugin file
  follows the xrootd API major, and the client's `ls -l` format can change).
  The release pipeline rebuilds this image with `--no-cache --pull` before it
  pushes the tag, so each release takes whatever EPEL serves at that moment
  and the smoke test runs against exactly that artifact. The app parses both
  the xrootd 5 and 6 listing shapes.

## Deploy integration

- Pull mode uses the published `ink/fastink-xrootd:latest` image; a
  release pins the release tag.
- Build mode uses this Dockerfile through `deploy`'s image build flow.
- The old `ink/xrootd-multiuser:5.9.0-3` image remains a fallback for one
  release.

#
# Self-maintained xrootd multiuser image.
#
# Base image:
#   public:  almalinux:9.8
#   IHEP:    dockerhub.ihep.ac.cn/ink/base-almalinux:9
# The base is selected by the deploy/CI build wrapper (see
# deploy/lib/base_image_source.py); this Dockerfile only consumes BASE_IMAGE.
#
# The plugin is built from the vendored xrootd-multiuser source tarball so the
# build does not depend on GitHub being reachable.

ARG BASE_IMAGE=almalinux:9.8

FROM ${BASE_IMAGE} AS builder
# EPEL keeps only the newest xrootd build, so a pinned version disappears as
# soon as the next one lands and the image stops building. Install whatever
# EPEL has; XROOTD_VERSION can pin a build only while EPEL still carries it.
ARG XROOTD_VERSION=
ARG XROOTD_MULTIUSER_TARBALL=xrootd-multiuser-2.2.0-1.tar.gz

# Point yum at the site mirrors: the base image ships upstream repo files that
# may be unreachable from the build runner.
COPY deploy/images/repos/ /tmp/fastink-repos/
RUN rm -f /etc/yum.repos.d/almalinux-*.repo && \
    cp /tmp/fastink-repos/alma.repo /tmp/fastink-repos/epel.repo /etc/yum.repos.d/ && \
    rm -rf /tmp/fastink-repos

RUN dnf install -y \
      "xrootd-devel${XROOTD_VERSION:+-${XROOTD_VERSION}}" \
      "xrootd-server-devel${XROOTD_VERSION:+-${XROOTD_VERSION}}" \
      "xrootd-server${XROOTD_VERSION:+-${XROOTD_VERSION}}" \
      cmake gcc-c++ make libcap-devel openssl-devel zlib-devel && \
    dnf clean all

COPY deploy/images/xrootd/vendor/${XROOTD_MULTIUSER_TARBALL} /tmp/xrootd-multiuser.tar.gz
# FindXrootd.cmake looks for the unversioned libXrdServer.so. xrootd-devel 6+
# ships it; 5.x leaves only the versioned runtime file next to it.
RUN if [ ! -e /usr/lib64/libXrdServer.so ]; then \
      ln -sfn "$(ls -1 /usr/lib64/libXrdServer.so.* | sort -V | tail -n 1)" /usr/lib64/libXrdServer.so; \
    fi
RUN mkdir -p /src && \
    tar -xzf /tmp/xrootd-multiuser.tar.gz -C /src --strip-components=1 && \
    sed -i 's/static const int g_minimum_gid = 500;/static const int g_minimum_gid = 1;/' /src/src/UserSentry.hh && \
    cmake -S /src -B /src/build -DCMAKE_BUILD_TYPE=Release && \
    cmake --build /src/build -j"$(nproc)"

FROM ${BASE_IMAGE}
ARG XROOTD_VERSION=

# Same site-mirror override as the builder stage.
COPY deploy/images/repos/ /tmp/fastink-repos/
RUN rm -f /etc/yum.repos.d/almalinux-*.repo && \
    cp /tmp/fastink-repos/alma.repo /tmp/fastink-repos/epel.repo /etc/yum.repos.d/ && \
    rm -rf /tmp/fastink-repos

RUN dnf install -y \
      "xrootd-server${XROOTD_VERSION:+-${XROOTD_VERSION}}" \
      "xrootd-client${XROOTD_VERSION:+-${XROOTD_VERSION}}" \
      krb5-workstation libcap && \
    dnf clean all

# The build id tag no longer encodes the package version; record what landed.
RUN rpm -q --qf '%{VERSION}-%{RELEASE}\n' xrootd-server > /etc/fastink-xrootd-version && \
    cat /etc/fastink-xrootd-version

RUN getent group xrootd >/dev/null || groupadd -g 978 xrootd

RUN getent passwd xrootd >/dev/null || \
    useradd -u 379 -g xrootd -d /var/spool/xrootd -s /sbin/nologin -r \
    -c "XRootD runtime user" xrootd

# The EPEL xrootd package may have created xrootd with a different system
# UID/GID. FastINK's account view fixes xrootd at 379:978, so normalize the
# image user and directories to match.
RUN groupmod -g 978 xrootd && usermod -u 379 -g 978 xrootd

RUN mkdir -p /var/log/xrootd/proxy /var/spool/xrootd /var/run/xrootd /xrootd && \
    chown -R xrootd:xrootd /var/log/xrootd /var/spool/xrootd /var/run/xrootd /xrootd

# The plugin file carries the xrootd API major it was built against (…-5.so,
# …-6.so); take whatever the build produced.
COPY --from=builder /src/build/libXrdMultiuser-*.so /usr/lib64/
# xrootd resolves the plugin by its unversioned name in 60-osg-multiuser.cfg.
RUN ln -sfn "$(basename "$(ls -1 /usr/lib64/libXrdMultiuser-*.so | head -n 1)")" /usr/lib64/libXrdMultiuser.so
COPY --from=builder /src/LICENSE /usr/share/licenses/xrootd-multiuser/LICENSE
COPY deploy/images/xrootd/config/60-osg-multiuser.cfg /etc/xrootd/config.d/60-osg-multiuser.cfg

# Snapshot the account database; the deploy mounts a fresh /etc-init at runtime.
RUN cp -a /etc /etc-init
RUN rm -f /etc/passwd /etc/group /etc/shadow /etc/gshadow && \
    ln -s /etc-init/passwd /etc/passwd && \
    ln -s /etc-init/group /etc/group && \
    ln -s /etc-init/shadow /etc/shadow && \
    ln -s /etc-init/gshadow /etc/gshadow

VOLUME ["/etc-init"]

COPY deploy/images/xrootd/run.sh /srv/run.sh
RUN chmod 0755 /srv/run.sh

# Liveness only: the multiuser plugin rejects root and system UIDs (xrootd
# itself is a system user), so an xrdfs probe as either cannot be used.
# Functional multiuser behavior is covered by smoke-test.sh.
HEALTHCHECK --interval=60s --timeout=5s --retries=3 --start-period=15s \
  CMD bash -c 'exec 3<>/dev/tcp/127.0.0.1/1098'

CMD ["/srv/run.sh"]

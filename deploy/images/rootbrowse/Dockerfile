# Base image defaults to the public AlmaLinux image; deploy build mode
# replaces it with the resolved public or IHEP base.
ARG BASE_IMAGE=almalinux:9.8

FROM ${BASE_IMAGE}

# public: no AFS. ihep: adds the IHEP AFS repo and openafs-krb5.
ARG BUILD_FLAVOR=public

COPY deploy/images/repos/ /tmp/fastink-repos/
RUN rm -f /etc/yum.repos.d/almalinux-*repo && \
    cp /tmp/fastink-repos/alma.repo /tmp/fastink-repos/epel.repo /etc/yum.repos.d/ && \
    if [ "$BUILD_FLAVOR" = "ihep" ]; then \
        cp /tmp/fastink-repos/afs.repo /etc/yum.repos.d/; \
    fi && \
    rm -rf /tmp/fastink-repos

RUN dnf -y update && \
    dnf install -y --allowerasing \
        glibc-langpack-en \
        iproute \
        keyutils \
        krb5-workstation \
        openssh-clients \
        openssh-server \
        procps-ng \
        sudo \
        screen \
        git \
        make \
        cmake \
        gcc-c++ \
        gcc \
        binutils \
        libX11-devel \
        libXpm-devel \
        libXft-devel \
        libXext-devel \
        openssl-devel \
        tcsh \
        xrootd-client \
        xrootd-client-devel \
        xrootd-libs-devel \
        tbb \
        tbb-devel \
        xxhash \
        xxhash-devel && \
    if [ "$BUILD_FLAVOR" = "ihep" ]; then \
        dnf install -y --allowerasing openafs-krb5 && \
        mkdir -p /usr/vice/etc; \
    fi && \
    dnf clean all && \
    rm -rf /var/cache/dnf

ENV LANG=en_US.UTF-8
ENV LC_ALL=en_US.UTF-8

COPY deploy/images/rootbrowse/start-rootbrowse.sh /usr/local/bin/start-rootbrowse.sh
COPY deploy/images/rootbrowse/container-healthcheck.sh /usr/local/bin/container-healthcheck.sh

RUN chmod +x /usr/local/bin/start-rootbrowse.sh /usr/local/bin/container-healthcheck.sh

RUN cp -a /etc /etc-init && \
    rm -f /etc/passwd /etc/group /etc/shadow /etc/gshadow && \
    ln -s /etc-init/passwd /etc/passwd && \
    ln -s /etc-init/group /etc/group && \
    ln -s /etc-init/shadow /etc/shadow && \
    ln -s /etc-init/gshadow /etc/gshadow
VOLUME /etc-init

EXPOSE 2000

CMD ["/usr/local/bin/start-rootbrowse.sh"]

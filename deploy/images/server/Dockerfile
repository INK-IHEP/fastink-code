# Base image defaults to the public AlmaLinux image; deploy build mode
# replaces it with the resolved public or IHEP base.
ARG BASE_IMAGE=almalinux:9.8

FROM ${BASE_IMAGE}

# Slurm client version, pinned for the IHEP flavor. The public flavor uses
# the EPEL slurm package instead.
ARG SLURM_VERSION=25.11.6
# public: Alma/EPEL/HTCondor repos, EPEL slurm, no AFS.
# ihep: adds the IHEP AFS/Slurm repos and the pinned slurm.
ARG BUILD_FLAVOR=public

COPY deploy/images/repos/ /tmp/fastink-repos/
RUN rm -f /etc/yum.repos.d/almalinux-*repo && \
    cp /tmp/fastink-repos/alma.repo /tmp/fastink-repos/epel.repo /tmp/fastink-repos/condor.repo /etc/yum.repos.d/ && \
    if [ "$BUILD_FLAVOR" = "ihep" ]; then \
        cp /tmp/fastink-repos/afs.repo /tmp/fastink-repos/slurm.repo /etc/yum.repos.d/; \
    fi && \
    rm -rf /tmp/fastink-repos

RUN if [ "$BUILD_FLAVOR" = "ihep" ]; then \
        case "${SLURM_VERSION}" in [0-9]*.[0-9]*.[0-9]*) ;; *) echo "invalid SLURM_VERSION: ${SLURM_VERSION}" >&2; exit 1 ;; esac && \
        sed -i "s|/9/25.11.6/|/9/${SLURM_VERSION}/|" /etc/yum.repos.d/slurm.repo; \
    fi && \
    dnf -y update && \
    dnf install -y --allowerasing \
        git \
        keyutils \
        krb5-workstation \
        openssh-clients \
        procps-ng \
        python3.12 \
        python3.12-pip \
        sudo \
        tcsh \
        vim-minimal \
        wget \
        which \
        xrootd-client \
        zip \
        zsh \
        condor && \
    if [ "$BUILD_FLAVOR" = "ihep" ]; then \
        dnf install -y --allowerasing openafs-krb5 "slurm-${SLURM_VERSION}-1.el9" && \
        mkdir -p /usr/vice/etc; \
    else \
        dnf install -y --allowerasing slurm; \
    fi && \
    (getent group slurm >/dev/null || groupadd --system slurm) && \
    (getent passwd slurm >/dev/null || useradd --system --gid slurm --home-dir /var/lib/slurm --shell /sbin/nologin slurm) && \
    dnf clean all && \
    rm -rf /var/cache/dnf

RUN alternatives --install /usr/bin/python python /usr/bin/python3.12 1 && \
    alternatives --set python /usr/bin/python3.12 && \
    alternatives --install /usr/bin/python3 python3 /usr/bin/python3.12 1 && \
    alternatives --set python3 /usr/bin/python3.12

WORKDIR /ink

COPY README.md setup.py /ink/
COPY bin /ink/bin
COPY src /ink/src
COPY tests /ink/tests
COPY tools /ink/tools

RUN pip3.12 install --upgrade pip wheel && \
    pip3.12 install -e /ink

COPY deploy/images/server/start-ink.sh /usr/local/bin/start-ink.sh
RUN chmod +x /usr/local/bin/start-ink.sh

RUN cp -a /etc /etc-init && \
    rm -f /etc/passwd /etc/group /etc/shadow /etc/gshadow && \
    ln -s /etc-init/passwd /etc/passwd && \
    ln -s /etc-init/group /etc/group && \
    ln -s /etc-init/shadow /etc/shadow && \
    ln -s /etc-init/gshadow /etc/gshadow
VOLUME /etc-init

ENV INK_CONFIG_FILE=/ink/config.yml
ENV INK_PRODUCTION=false
ENV WORKERS=4
ENV HOST=0.0.0.0
ENV PORT=8000
ENV INIT_DATABASE_ON_START=true
ENV INSTALL_EDITABLE=false

EXPOSE 8000

CMD ["/usr/local/bin/start-ink.sh"]

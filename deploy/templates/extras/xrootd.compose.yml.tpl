services:
  fastink-xrootd:
    image: {{ xrootd_image }}
    hostname: fastink-xrootd
    restart: unless-stopped
    init: true
    cap_add:
      - CAP_SETGID
      - CAP_SETUID
      - CAP_DAC_OVERRIDE
    volumes:
      - {{ etc_init_dir }}:/etc-init
      - {{ xrootd_data_dir }}:/xrootd
      - {{ xrootd_conf_path }}:/opt/fastink-xrootd/xrootd-proxy.cfg:ro
      - {{ xrootd_sss_keytab_host_path }}:{{ xrootd_sss_keytab_container_path }}:ro
      - {{ xrootd_krb5_keytab_host_path }}:{{ xrootd_krb5_keytab_container_path }}:ro
      - {{ xrootd_vo_list_host_path }}:{{ xrootd_vo_list_container_path }}:ro
    environment:
      XC_ENABLE_MULTIUSER: "1"
      # Changes whenever the rendered proxy config changes; forces compose to
      # recreate this container so the /opt -> /etc copy is refreshed.
      FASTINK_XROOTD_CONFIG_HASH: "{{ xrootd_config_hash | default('') }}"
    command: >-
      sh -c "
      mkdir -p /xrootd && chown xrootd:xrootd /xrootd &&
      if [ ! -f /etc/xrootd/xrootd-proxy.cfg ]; then
        cp /opt/fastink-xrootd/xrootd-proxy.cfg /etc/xrootd/xrootd-proxy.cfg;
      fi;
      exec /srv/run.sh
      "
    ports:
      - "{{ xrootd_port }}:1098"
    healthcheck:
      # Liveness only. The multiuser plugin rejects root and system UIDs
      # (including the xrootd service user), so an xrdfs probe cannot be used.
      test: ["CMD-SHELL", "bash -c 'exec 3<>/dev/tcp/127.0.0.1/1098'"]
      interval: 60s
      timeout: 5s
      retries: 3
      start_period: 10s

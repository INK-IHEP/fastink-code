#!/usr/bin/env bash
set -euo pipefail

# The multiuser plugin is only applied when the xrootd config is parsed in the
# xrootd exec context. A legacy `if exec cmsd ... else ... fi` wrapper leaves
# the parser in the cmsd context and silently skips config.d/60-osg-multiuser.cfg
# (ofs.osslib), so fail fast instead of serving with the wrong uid.
PROXY_CONFIG=/etc/xrootd/xrootd-proxy.cfg
if [[ ! -f "$PROXY_CONFIG" ]]; then
    if [[ -f /opt/fastink-xrootd/xrootd-proxy.cfg ]]; then
        cp /opt/fastink-xrootd/xrootd-proxy.cfg "$PROXY_CONFIG"
    else
        echo "ERROR: missing $PROXY_CONFIG" >&2
        exit 1
    fi
fi

if grep -qE '^[[:space:]]*if[[:space:]]+exec[[:space:]]+cmsd' "$PROXY_CONFIG"; then
    echo "ERROR: $PROXY_CONFIG is cmsd-wrapped; the multiuser plugin will not load" >&2
    exit 1
fi

mkdir -p /xrootd
chown xrootd:xrootd /xrootd

if [[ -f /etc/xrootd/vo-list.cfg ]]; then
    while IFS= read -r entry; do
        entry="${entry%%#*}"
        entry="$(echo "$entry" | xargs)"
        [[ -z "$entry" ]] && continue
        dir1="$(dirname "$entry")"
        dir2="${entry%/}"
        mkdir -p "/xrootd/$dir1"
        ln -sfn "$dir2" "/xrootd/$dir2"
    done < /etc/xrootd/vo-list.cfg
fi

exec /usr/bin/xrootd \
    -l /var/log/xrootd/xrootd.log \
    -c "$PROXY_CONFIG" \
    -k fifo \
    -s /var/run/xrootd/xrootd-proxy.pid \
    -n proxy \
    -R xrootd

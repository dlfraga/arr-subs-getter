#!/bin/bash
set -e

PUID=${PUID:-99}
PGID=${PGID:-100}
UMASK=${UMASK:-022}

umask "$UMASK"

if [ "$(id -u)" = "0" ]; then
    if ! getent group appgroup > /dev/null 2>&1; then
        groupadd -g "$PGID" appgroup 2>/dev/null || true
    fi
    
    if ! getent passwd appuser > /dev/null 2>&1; then
        useradd -u "$PUID" -g "$PGID" -d /app -s /bin/bash appuser 2>/dev/null || true
    fi
    
    chown -R "$PUID:$PGID" /config 2>/dev/null || true
    chown -R "$PUID:$PGID" /app 2>/dev/null || true
    
    exec gosu appuser "$@"
else
    exec "$@"
fi

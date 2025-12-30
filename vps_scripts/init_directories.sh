#!/bin/bash
# =============================================================================
# VPS Directory Initialization Script
#
# Run this once on the VPS to set up the directory structure.
# Usage: sudo bash init_directories.sh
# =============================================================================

set -euo pipefail

BASE_DIR="/srv/workers"
WORKER_USER="worker"  # The user that workers connect as
WORKERS=("w1" "w2")

echo "=== Pull-Based Worker System: VPS Setup ==="
echo ""

# Create base directory
echo "[1/5] Creating base directory structure..."
mkdir -p "$BASE_DIR"

# Create job directories
mkdir -p "$BASE_DIR/jobs/pending"
mkdir -p "$BASE_DIR/jobs/running"
mkdir -p "$BASE_DIR/jobs/completed"
mkdir -p "$BASE_DIR/jobs/failed"

# Create per-worker directories
for worker in "${WORKERS[@]}"; do
    echo "  - Setting up directories for $worker"
    mkdir -p "$BASE_DIR/jobs/pending/$worker"
    mkdir -p "$BASE_DIR/jobs/running/$worker"
    mkdir -p "$BASE_DIR/signals/$worker"
    mkdir -p "$BASE_DIR/logs/$worker"
done

# Create scripts directory
mkdir -p "$BASE_DIR/scripts"

echo ""
echo "[2/5] Setting ownership..."
# If worker user exists, set ownership
if id "$WORKER_USER" &>/dev/null; then
    chown -R "$WORKER_USER:$WORKER_USER" "$BASE_DIR"
    echo "  - Set ownership to $WORKER_USER"
else
    echo "  - Warning: User '$WORKER_USER' does not exist"
    echo "  - You may need to create it: sudo useradd -m -s /bin/bash $WORKER_USER"
fi

echo ""
echo "[3/5] Setting permissions..."
chmod 755 "$BASE_DIR"
chmod -R 755 "$BASE_DIR/jobs"
chmod -R 755 "$BASE_DIR/signals"
chmod -R 755 "$BASE_DIR/logs"
chmod 755 "$BASE_DIR/scripts"

echo ""
echo "[4/5] Creating cron job for recovery daemon..."
# Create cron entry for recovery daemon
CRON_FILE="/etc/cron.d/worker-recovery"
cat > "$CRON_FILE" << 'EOF'
# Worker job recovery daemon
# Runs every minute to recover orphaned/crashed jobs
* * * * * root /usr/bin/python3 /srv/workers/scripts/recovery_daemon.py >> /srv/workers/logs/recovery.log 2>&1
EOF
chmod 644 "$CRON_FILE"
echo "  - Created $CRON_FILE"

echo ""
echo "[5/5] Creating systemd service (optional alternative to cron)..."
# Create systemd service and timer as alternative
SERVICE_FILE="/etc/systemd/system/worker-recovery.service"
TIMER_FILE="/etc/systemd/system/worker-recovery.timer"

cat > "$SERVICE_FILE" << 'EOF'
[Unit]
Description=Worker Job Recovery Daemon
After=network.target

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 /srv/workers/scripts/recovery_daemon.py
User=root
StandardOutput=append:/srv/workers/logs/recovery.log
StandardError=append:/srv/workers/logs/recovery.log

[Install]
WantedBy=multi-user.target
EOF

cat > "$TIMER_FILE" << 'EOF'
[Unit]
Description=Run worker recovery daemon every minute

[Timer]
OnBootSec=60
OnUnitActiveSec=60
AccuracySec=1

[Install]
WantedBy=timers.target
EOF

echo "  - Created systemd service files"
echo "  - To use systemd instead of cron:"
echo "      sudo systemctl daemon-reload"
echo "      sudo systemctl enable --now worker-recovery.timer"
echo "      sudo rm /etc/cron.d/worker-recovery"

echo ""
echo "=== Setup Complete ==="
echo ""
echo "Directory structure:"
tree -L 3 "$BASE_DIR" 2>/dev/null || find "$BASE_DIR" -type d | head -20

echo ""
echo "Next steps:"
echo "  1. Copy recovery_daemon.py to $BASE_DIR/scripts/"
echo "  2. Copy submit_job.py to $BASE_DIR/scripts/"
echo "  3. Configure SSH keys for the worker user"
echo "  4. Test job submission with submit_job.py"

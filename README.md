# Pull-Based Worker System

A production-grade, file-based job queue where Windows workers poll a Linux VPS via SSH/SCP.
Designed for research infrastructure with no inbound network access to worker machines.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                           LINUX VPS                                  │
│  /srv/workers/                                                       │
│  ├── jobs/                                                           │
│  │   ├── pending/w1/, pending/w2/  ← Jobs waiting to be claimed     │
│  │   ├── running/w1/, running/w2/  ← Jobs being executed            │
│  │   ├── completed/{date}/         ← Successful job results         │
│  │   └── failed/{date}/            ← Failed job archives            │
│  ├── signals/w1/, signals/w2/      ← Restart/shutdown signals       │
│  └── logs/                         ← Centralized worker logs        │
└─────────────────────────────────────────────────────────────────────┘
                              ▲
                              │ SSH + SCP (outbound only)
                              │
┌─────────────────────────────────────────────────────────────────────┐
│                        WINDOWS WORKER                                │
│  - Polls VPS every 5 seconds for new jobs                           │
│  - Claims jobs atomically via SSH mv command                        │
│  - Sends heartbeat every 30 seconds                                 │
│  - Uploads results and artifacts on completion                      │
└─────────────────────────────────────────────────────────────────────┘
```

## Quick Start

### 1. VPS Setup

```bash
# Copy scripts to VPS
scp -r vps_scripts/* user@your-vps:/srv/workers/scripts/

# SSH to VPS and run setup
ssh user@your-vps
sudo bash /srv/workers/scripts/init_directories.sh
```

### 2. Worker Setup (Windows)

```powershell
# Install dependencies
pip install -r requirements.txt

# Edit configuration
notepad config.json
# Set: ssh.host, ssh.username, ssh.key_path

# Start workers
python worker.py --worker-id w1
python worker.py --worker-id w2
```

### 3. Submit Jobs (from VPS)

```bash
# Submit a run job
python3 /srv/workers/scripts/submit_job.py run w1 \
    --script experiments/train.py \
    --args "--epochs 100"

# Submit code update
python3 /srv/workers/scripts/submit_job.py update_code w1 \
    --git-ref main

# List pending jobs
python3 /srv/workers/scripts/submit_job.py list
```

## Configuration

Edit `config.json`:

```json
{
    "ssh": {
        "host": "your-vps.example.com",
        "port": 22,
        "username": "worker",
        "key_path": "C:/Users/YOU/.ssh/id_ed25519"
    },
    "vps_base_path": "/srv/workers",
    "workspace_dir": "workspace",
    "log_dir": "logs",
    "poll_interval_seconds": 5,
    "heartbeat_interval_seconds": 30
}
```

## Job Types

### run
Execute a Python script with arguments:
```json
{
    "type": "run",
    "params": {
        "script": "path/to/script.py",
        "args": ["--flag", "value"],
        "env": {"KEY": "VALUE"},
        "collect_artifacts": ["outputs/*.json"]
    }
}
```

### update_code
Update the workspace via git:
```json
{
    "type": "update_code",
    "params": {
        "update_type": "git",
        "git_ref": "v1.2.3",
        "post_update_commands": ["pip install -r requirements.txt"]
    }
}
```

### restart
Gracefully restart the worker:
```json
{
    "type": "restart",
    "params": {
        "reason": "scheduled maintenance",
        "restart_delay_seconds": 5
    }
}
```

## Job Lifecycle

```
PENDING ──(worker claims)──→ RUNNING ──(success)──→ COMPLETED
                                │
                                └──(failure)──→ FAILED
                                        │
                    ┌───────────────────┘
                    │ (recovery daemon)
                    ▼
                PENDING (retry)
```

Jobs are crash-tolerant:
- Heartbeat timeout: 120 seconds
- Recovery daemon runs every minute
- Jobs automatically retry up to 3 times

## PowerShell Launch Commands

```powershell
# Run in foreground (for debugging)
python worker.py --worker-id w1

# Run both workers in background
Start-Process python -ArgumentList "worker.py", "--worker-id", "w1" -NoNewWindow
Start-Process python -ArgumentList "worker.py", "--worker-id", "w2" -NoNewWindow

# Run as scheduled task (persistent)
$action = New-ScheduledTaskAction -Execute "python" -Argument "worker.py --worker-id w1" -WorkingDirectory "C:\dev\remote_workers"
$trigger = New-ScheduledTaskTrigger -AtStartup
Register-ScheduledTask -TaskName "Worker-W1" -Action $action -Trigger $trigger
```

## Files

```
remote_workers/
├── worker.py              # Main worker implementation
├── config.json            # Worker configuration
├── requirements.txt       # Python dependencies
├── workspace/             # Shared workspace for job execution
├── logs/                  # Worker log files
├── examples/              # Example job JSON files
│   ├── run_job.json
│   ├── update_code_job.json
│   └── restart_job.json
└── vps_scripts/           # Scripts to deploy on VPS
    ├── init_directories.sh
    ├── recovery_daemon.py
    └── submit_job.py
```

## Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Job claiming | `mv` command via SSH | Atomic on POSIX filesystems |
| Heartbeat | 30s interval, 120s timeout | Balance latency vs overhead |
| SSH library | paramiko | Pure Python, no admin required |
| State storage | Files only | No database dependency |

## Troubleshooting

**Worker can't connect to VPS:**
- Check SSH key permissions: `chmod 600 ~/.ssh/id_ed25519`
- Test manually: `ssh -i KEY user@host`
- Check VPS firewall allows port 22

**Jobs stuck in running:**
- Check recovery daemon is running: `systemctl status worker-recovery.timer`
- Manually run recovery: `python3 /srv/workers/scripts/recovery_daemon.py --dry-run`

**Worker keeps restarting:**
- Check logs: `type logs\w1.log`
- Increase `error_backoff_seconds` in config

## Security Considerations

- Workers use SSH key authentication (no passwords)
- Workers have minimal VPS permissions (read/write to /srv/workers only)
- No inbound connections required to worker machines
- All communication initiated by worker (outbound only)

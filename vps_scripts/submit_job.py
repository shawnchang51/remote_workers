#!/usr/bin/env python3
"""
VPS-Side Job Submission Helper

Submit jobs to workers from the VPS command line.

Usage:
    # Submit a run job
    python3 submit_job.py run w1 --script experiments/train.py --args "--epochs 100"

    # Submit an update_code job
    python3 submit_job.py update_code w1 --git-ref v1.2.3

    # Submit a restart job
    python3 submit_job.py restart w2 --reason "memory cleanup"

    # Submit from JSON file
    python3 submit_job.py from-file my_job.json

    # List pending jobs
    python3 submit_job.py list w1

    # Send signal to worker
    python3 submit_job.py signal w1 restart
"""

import argparse
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, List, Optional

BASE_DIR = Path("/srv/workers")
WORKERS = ["w1", "w2"]


def utc_now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()


def generate_job_id(job_type: str) -> str:
    """Generate a unique job ID."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    random_suffix = uuid.uuid4().hex[:6]
    return f"{job_type}-{timestamp}-{random_suffix}"


def submit_job(job: Dict[str, Any]) -> str:
    """
    Submit a job to the pending queue.

    Returns the job_id.
    """
    job_id = job['job_id']
    target_worker = job['target_worker']

    pending_dir = BASE_DIR / "jobs" / "pending" / target_worker
    pending_dir.mkdir(parents=True, exist_ok=True)

    job_path = pending_dir / f"{job_id}.json"

    with open(job_path, 'w') as f:
        json.dump(job, f, indent=2)

    return job_id


def create_run_job(
    target_worker: str,
    script: str,
    args: List[str] = None,
    env: Dict[str, str] = None,
    working_dir: str = None,
    artifacts: List[str] = None,
    timeout: int = 3600,
    priority: int = 50,
    metadata: Dict[str, Any] = None,
) -> Dict[str, Any]:
    """Create a 'run' type job."""
    return {
        "job_id": generate_job_id("run"),
        "type": "run",
        "target_worker": target_worker,
        "created_at": utc_now_iso(),
        "timeout_seconds": timeout,
        "priority": priority,
        "params": {
            "script": script,
            "args": args or [],
            "env": env or {},
            "working_dir": working_dir or "",
            "collect_artifacts": artifacts or [],
        },
        "metadata": metadata or {},
    }


def create_update_code_job(
    target_worker: str,
    git_ref: str = None,
    commands: List[str] = None,
    post_commands: List[str] = None,
    timeout: int = 600,
    priority: int = 80,
) -> Dict[str, Any]:
    """Create an 'update_code' type job."""
    if git_ref:
        params = {
            "update_type": "git",
            "git_ref": git_ref,
            "post_update_commands": post_commands or [],
        }
    elif commands:
        params = {
            "update_type": "command",
            "commands": commands,
        }
    else:
        raise ValueError("Either git_ref or commands must be specified")

    return {
        "job_id": generate_job_id("update_code"),
        "type": "update_code",
        "target_worker": target_worker,
        "created_at": utc_now_iso(),
        "timeout_seconds": timeout,
        "priority": priority,
        "params": params,
        "metadata": {},
    }


def create_restart_job(
    target_worker: str,
    reason: str = "requested",
    delay: int = 5,
    priority: int = 90,
) -> Dict[str, Any]:
    """Create a 'restart' type job."""
    return {
        "job_id": generate_job_id("restart"),
        "type": "restart",
        "target_worker": target_worker,
        "created_at": utc_now_iso(),
        "timeout_seconds": 60,
        "priority": priority,
        "params": {
            "reason": reason,
            "restart_delay_seconds": delay,
            "wait_for_current_job": True,
        },
        "metadata": {},
    }


def list_jobs(worker: str = None, status: str = "pending") -> List[Dict[str, Any]]:
    """List jobs for a worker."""
    jobs = []

    workers = [worker] if worker else WORKERS

    for w in workers:
        job_dir = BASE_DIR / "jobs" / status / w

        if not job_dir.exists():
            continue

        if status == "running":
            # Running jobs are in subdirectories
            for job_subdir in job_dir.iterdir():
                if job_subdir.is_dir():
                    job_file = job_subdir / "job.json"
                    if job_file.exists():
                        with open(job_file) as f:
                            job = json.load(f)
                            job['_status'] = status
                            jobs.append(job)
        else:
            # Pending jobs are direct files
            for job_file in job_dir.glob("*.json"):
                with open(job_file) as f:
                    job = json.load(f)
                    job['_status'] = status
                    jobs.append(job)

    return jobs


def send_signal(worker: str, signal_type: str):
    """Send a signal to a worker."""
    if signal_type not in ['restart', 'shutdown']:
        raise ValueError(f"Invalid signal type: {signal_type}")

    signal_dir = BASE_DIR / "signals" / worker
    signal_dir.mkdir(parents=True, exist_ok=True)

    signal_file = signal_dir / f"{signal_type}.signal"

    # Create signal file with metadata
    signal_data = {
        "signal": signal_type,
        "created_at": utc_now_iso(),
    }

    with open(signal_file, 'w') as f:
        json.dump(signal_data, f, indent=2)


def cmd_run(args):
    """Handle 'run' command."""
    job = create_run_job(
        target_worker=args.worker,
        script=args.script,
        args=args.args.split() if args.args else [],
        env=dict(e.split('=', 1) for e in args.env) if args.env else {},
        working_dir=args.working_dir,
        artifacts=args.artifacts.split(',') if args.artifacts else [],
        timeout=args.timeout,
        priority=args.priority,
    )

    job_id = submit_job(job)
    print(f"Submitted job: {job_id}")
    print(f"Target worker: {args.worker}")
    print(f"Script: {args.script}")


def cmd_update_code(args):
    """Handle 'update_code' command."""
    job = create_update_code_job(
        target_worker=args.worker,
        git_ref=args.git_ref,
        commands=args.commands.split(';') if args.commands else None,
        post_commands=args.post_commands.split(';') if args.post_commands else [],
        timeout=args.timeout,
        priority=args.priority,
    )

    job_id = submit_job(job)
    print(f"Submitted job: {job_id}")
    print(f"Target worker: {args.worker}")
    if args.git_ref:
        print(f"Git ref: {args.git_ref}")


def cmd_restart(args):
    """Handle 'restart' command."""
    job = create_restart_job(
        target_worker=args.worker,
        reason=args.reason,
        delay=args.delay,
        priority=args.priority,
    )

    job_id = submit_job(job)
    print(f"Submitted job: {job_id}")
    print(f"Target worker: {args.worker}")
    print(f"Reason: {args.reason}")


def cmd_from_file(args):
    """Handle 'from-file' command."""
    with open(args.file) as f:
        job = json.load(f)

    # Ensure required fields
    if 'job_id' not in job:
        job['job_id'] = generate_job_id(job.get('type', 'custom'))
    if 'created_at' not in job:
        job['created_at'] = utc_now_iso()

    job_id = submit_job(job)
    print(f"Submitted job: {job_id}")
    print(f"Target worker: {job['target_worker']}")
    print(f"Type: {job['type']}")


def cmd_list(args):
    """Handle 'list' command."""
    jobs = list_jobs(worker=args.worker, status=args.status)

    if not jobs:
        print(f"No {args.status} jobs found")
        return

    print(f"Found {len(jobs)} {args.status} job(s):\n")

    for job in sorted(jobs, key=lambda j: j['created_at']):
        print(f"  {job['job_id']}")
        print(f"    Type: {job['type']}")
        print(f"    Worker: {job['target_worker']}")
        print(f"    Created: {job['created_at']}")
        if job['type'] == 'run':
            print(f"    Script: {job['params'].get('script', 'N/A')}")
        print()


def cmd_signal(args):
    """Handle 'signal' command."""
    send_signal(args.worker, args.signal_type)
    print(f"Sent {args.signal_type} signal to {args.worker}")


def cmd_cancel(args):
    """Handle 'cancel' command."""
    # Find and remove job from pending
    for worker in WORKERS:
        job_path = BASE_DIR / "jobs" / "pending" / worker / f"{args.job_id}.json"
        if job_path.exists():
            os.remove(job_path)
            print(f"Cancelled job: {args.job_id}")
            return

    print(f"Job not found in pending: {args.job_id}")
    sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        description="Submit jobs to workers",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # run command
    run_parser = subparsers.add_parser('run', help='Submit a run job')
    run_parser.add_argument('worker', choices=WORKERS, help='Target worker')
    run_parser.add_argument('--script', required=True, help='Python script to run')
    run_parser.add_argument('--args', help='Script arguments (space-separated)')
    run_parser.add_argument('--env', action='append', help='Environment variable (KEY=VALUE)')
    run_parser.add_argument('--working-dir', help='Working directory relative to workspace')
    run_parser.add_argument('--artifacts', help='Artifact patterns to collect (comma-separated)')
    run_parser.add_argument('--timeout', type=int, default=3600, help='Timeout in seconds')
    run_parser.add_argument('--priority', type=int, default=50, help='Priority (0-100)')
    run_parser.set_defaults(func=cmd_run)

    # update_code command
    update_parser = subparsers.add_parser('update_code', help='Submit an update_code job')
    update_parser.add_argument('worker', choices=WORKERS, help='Target worker')
    update_parser.add_argument('--git-ref', help='Git ref to checkout')
    update_parser.add_argument('--commands', help='Commands to run (semicolon-separated)')
    update_parser.add_argument('--post-commands', help='Post-update commands (semicolon-separated)')
    update_parser.add_argument('--timeout', type=int, default=600, help='Timeout in seconds')
    update_parser.add_argument('--priority', type=int, default=80, help='Priority (0-100)')
    update_parser.set_defaults(func=cmd_update_code)

    # restart command
    restart_parser = subparsers.add_parser('restart', help='Submit a restart job')
    restart_parser.add_argument('worker', choices=WORKERS, help='Target worker')
    restart_parser.add_argument('--reason', default='requested', help='Restart reason')
    restart_parser.add_argument('--delay', type=int, default=5, help='Delay before restart')
    restart_parser.add_argument('--priority', type=int, default=90, help='Priority (0-100)')
    restart_parser.set_defaults(func=cmd_restart)

    # from-file command
    file_parser = subparsers.add_parser('from-file', help='Submit job from JSON file')
    file_parser.add_argument('file', help='Path to job JSON file')
    file_parser.set_defaults(func=cmd_from_file)

    # list command
    list_parser = subparsers.add_parser('list', help='List jobs')
    list_parser.add_argument('worker', nargs='?', choices=WORKERS, help='Filter by worker')
    list_parser.add_argument('--status', choices=['pending', 'running'], default='pending')
    list_parser.set_defaults(func=cmd_list)

    # signal command
    signal_parser = subparsers.add_parser('signal', help='Send signal to worker')
    signal_parser.add_argument('worker', choices=WORKERS, help='Target worker')
    signal_parser.add_argument('signal_type', choices=['restart', 'shutdown'], help='Signal type')
    signal_parser.set_defaults(func=cmd_signal)

    # cancel command
    cancel_parser = subparsers.add_parser('cancel', help='Cancel a pending job')
    cancel_parser.add_argument('job_id', help='Job ID to cancel')
    cancel_parser.set_defaults(func=cmd_cancel)

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    args.func(args)


if __name__ == '__main__':
    main()

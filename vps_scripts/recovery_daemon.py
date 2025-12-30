#!/usr/bin/env python3
"""
VPS-Side Recovery Daemon

Recovers orphaned jobs from crashed workers by monitoring heartbeats.
Run via cron or systemd timer every minute.

Jobs are considered orphaned when:
- In 'running' state with no heartbeat for > HEARTBEAT_TIMEOUT seconds
- This indicates the worker crashed or lost connectivity

Recovery process:
1. Archive partial results to failed/{date}/{job_id}_recovered
2. Move job back to pending for retry
3. Increment retry counter in job metadata

Usage:
    python3 recovery_daemon.py
    python3 recovery_daemon.py --dry-run
"""

import argparse
import json
import logging
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, List, Optional

# Configuration
BASE_DIR = Path("/srv/workers")
HEARTBEAT_TIMEOUT = 120  # seconds - job considered orphaned after this
MAX_RETRIES = 3  # Maximum times a job can be recovered before permanent failure
WORKERS = ["w1", "w2"]

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("recovery")


def utc_now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()


def parse_timestamp(ts: str) -> datetime:
    """Parse ISO timestamp string to datetime."""
    # Handle various ISO formats
    ts = ts.replace('Z', '+00:00')
    if '.' in ts:
        # Truncate microseconds if too long
        parts = ts.split('.')
        if '+' in parts[1]:
            micro, tz = parts[1].split('+')
            ts = f"{parts[0]}.{micro[:6]}+{tz}"
        elif '-' in parts[1] and parts[1].count('-') == 1:
            micro, tz = parts[1].split('-')
            ts = f"{parts[0]}.{micro[:6]}-{tz}"
    return datetime.fromisoformat(ts)


def get_heartbeat_age(heartbeat_path: Path) -> Optional[float]:
    """Get age of heartbeat file in seconds. Returns None if missing/invalid."""
    try:
        with open(heartbeat_path) as f:
            data = json.load(f)
        ts = data.get('timestamp')
        if not ts:
            return None
        heartbeat_time = parse_timestamp(ts)
        age = (datetime.now(timezone.utc) - heartbeat_time).total_seconds()
        return age
    except (FileNotFoundError, json.JSONDecodeError, ValueError) as e:
        logger.debug(f"Could not read heartbeat {heartbeat_path}: {e}")
        return None


def load_job(job_path: Path) -> Optional[Dict[str, Any]]:
    """Load job JSON from file."""
    try:
        with open(job_path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError) as e:
        logger.error(f"Could not load job {job_path}: {e}")
        return None


def save_job(job: Dict[str, Any], job_path: Path):
    """Save job JSON to file."""
    with open(job_path, 'w') as f:
        json.dump(job, f, indent=2)


def recover_job(
    worker_id: str,
    job_id: str,
    running_dir: Path,
    heartbeat_age: Optional[float],
    dry_run: bool = False
) -> bool:
    """
    Recover an orphaned job.

    Returns True if job was recovered, False if it should be permanently failed.
    """
    job_path = running_dir / "job.json"
    job = load_job(job_path)

    if not job:
        logger.error(f"Cannot recover {job_id}: failed to load job file")
        return False

    # Check retry count
    recovery_history = job.get('_recovery_history', [])
    retry_count = len(recovery_history)

    if retry_count >= MAX_RETRIES:
        logger.warning(f"Job {job_id} exceeded max retries ({MAX_RETRIES}), moving to permanent failure")

        if not dry_run:
            # Move to failed with special suffix
            date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            failed_dir = BASE_DIR / "jobs" / "failed" / date_str / f"{job_id}_max_retries"
            failed_dir.parent.mkdir(parents=True, exist_ok=True)

            # Add failure metadata
            error_data = {
                "error": f"Job exceeded maximum retry count ({MAX_RETRIES})",
                "failed_at": utc_now_iso(),
                "recovery_history": recovery_history,
            }
            with open(running_dir / "error.json", 'w') as f:
                json.dump(error_data, f, indent=2)

            shutil.move(str(running_dir), str(failed_dir))

        return False

    logger.info(f"Recovering job {job_id} (retry {retry_count + 1}/{MAX_RETRIES})")

    if dry_run:
        logger.info(f"  [DRY RUN] Would archive to failed and requeue to pending")
        return True

    # Archive partial results
    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    archive_dir = BASE_DIR / "jobs" / "failed" / date_str / f"{job_id}_recovered_{retry_count + 1}"
    archive_dir.parent.mkdir(parents=True, exist_ok=True)

    # Copy (not move) the running directory to archive
    if running_dir.exists():
        shutil.copytree(running_dir, archive_dir)
        logger.info(f"  Archived partial results to {archive_dir}")

    # Update job with recovery history
    recovery_entry = {
        "recovered_from": "running",
        "recovered_at": utc_now_iso(),
        "archive_path": str(archive_dir),
        "heartbeat_age_seconds": heartbeat_age,
        "worker_id": worker_id,
    }
    job.setdefault('_recovery_history', []).append(recovery_entry)

    # Remove claim metadata (will be re-added when claimed again)
    job.pop('_claim', None)

    # Move job back to pending
    pending_path = BASE_DIR / "jobs" / "pending" / worker_id / f"{job_id}.json"
    pending_path.parent.mkdir(parents=True, exist_ok=True)

    save_job(job, pending_path)
    logger.info(f"  Requeued to {pending_path}")

    # Remove running directory
    shutil.rmtree(running_dir)

    return True


def scan_running_jobs(dry_run: bool = False) -> Dict[str, int]:
    """
    Scan running jobs and recover orphaned ones.

    Returns dict with counts: {'scanned': N, 'recovered': N, 'failed': N}
    """
    stats = {'scanned': 0, 'recovered': 0, 'failed': 0}

    for worker_id in WORKERS:
        running_base = BASE_DIR / "jobs" / "running" / worker_id

        if not running_base.exists():
            continue

        for job_dir in running_base.iterdir():
            if not job_dir.is_dir():
                continue

            job_id = job_dir.name
            stats['scanned'] += 1

            heartbeat_path = job_dir / "heartbeat"
            heartbeat_age = get_heartbeat_age(heartbeat_path)

            # Check if job is orphaned
            is_orphaned = False
            reason = ""

            if heartbeat_age is None:
                # No heartbeat file or invalid format
                # Check job creation time as fallback
                job_path = job_dir / "job.json"
                if job_path.exists():
                    # If job file is older than timeout, consider orphaned
                    job_mtime = job_path.stat().st_mtime
                    job_age = (datetime.now().timestamp() - job_mtime)
                    if job_age > HEARTBEAT_TIMEOUT:
                        is_orphaned = True
                        reason = f"no heartbeat, job file age {job_age:.0f}s"
            elif heartbeat_age > HEARTBEAT_TIMEOUT:
                is_orphaned = True
                reason = f"heartbeat age {heartbeat_age:.0f}s > {HEARTBEAT_TIMEOUT}s"

            if is_orphaned:
                logger.warning(f"Orphaned job detected: {worker_id}/{job_id} ({reason})")

                if recover_job(worker_id, job_id, job_dir, heartbeat_age, dry_run):
                    stats['recovered'] += 1
                else:
                    stats['failed'] += 1

    return stats


def cleanup_old_jobs(days: int = 30, dry_run: bool = False) -> int:
    """
    Clean up old completed/failed jobs older than specified days.

    Returns number of directories removed.
    """
    removed = 0
    cutoff = datetime.now(timezone.utc).timestamp() - (days * 24 * 60 * 60)

    for status in ['completed', 'failed']:
        status_dir = BASE_DIR / "jobs" / status
        if not status_dir.exists():
            continue

        for date_dir in status_dir.iterdir():
            if not date_dir.is_dir():
                continue

            # Check if date directory is old enough
            try:
                dir_date = datetime.strptime(date_dir.name, "%Y-%m-%d")
                dir_timestamp = dir_date.replace(tzinfo=timezone.utc).timestamp()

                if dir_timestamp < cutoff:
                    if dry_run:
                        logger.info(f"[DRY RUN] Would remove old {status} jobs: {date_dir}")
                    else:
                        shutil.rmtree(date_dir)
                        logger.info(f"Removed old {status} jobs: {date_dir}")
                    removed += 1
            except ValueError:
                # Not a date-formatted directory, skip
                continue

    return removed


def main():
    parser = argparse.ArgumentParser(
        description="Recovery daemon for orphaned worker jobs"
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help="Don't actually move files, just report what would be done"
    )
    parser.add_argument(
        '--cleanup',
        action='store_true',
        help="Also clean up old completed/failed jobs"
    )
    parser.add_argument(
        '--cleanup-days',
        type=int,
        default=30,
        help="Days to keep completed/failed jobs (default: 30)"
    )
    parser.add_argument(
        '--verbose',
        action='store_true',
        help="Enable verbose logging"
    )

    args = parser.parse_args()

    if args.verbose:
        logger.setLevel(logging.DEBUG)

    if args.dry_run:
        logger.info("=== DRY RUN MODE ===")

    logger.info("Recovery daemon starting...")

    # Scan and recover orphaned jobs
    stats = scan_running_jobs(dry_run=args.dry_run)

    logger.info(
        f"Scan complete: {stats['scanned']} running, "
        f"{stats['recovered']} recovered, {stats['failed']} permanently failed"
    )

    # Optional cleanup
    if args.cleanup:
        removed = cleanup_old_jobs(days=args.cleanup_days, dry_run=args.dry_run)
        logger.info(f"Cleanup: removed {removed} old job directories")

    logger.info("Recovery daemon finished")


if __name__ == '__main__':
    main()

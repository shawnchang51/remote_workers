#!/usr/bin/env python3
"""
Pull-Based Worker System

A production-grade worker that polls a VPS for jobs via SSH/SCP.
Supports job types: run, update_code, restart.

Usage:
    python worker.py --worker-id w1
    python worker.py --worker-id w2
"""

import argparse
import json
import logging
import logging.handlers
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Dict, Any, List

import paramiko


# =============================================================================
# Configuration
# =============================================================================

@dataclass
class SSHConfig:
    """SSH connection configuration."""
    host: str
    port: int
    username: str
    key_path: str
    known_hosts_path: Optional[str] = None


@dataclass
class WorkerConfig:
    """Worker configuration."""
    ssh: SSHConfig
    vps_base_path: str = "/srv/workers"
    workspace_dir: str = "workspace"
    log_dir: str = "logs"
    poll_interval_seconds: int = 5
    heartbeat_interval_seconds: int = 30
    error_backoff_seconds: int = 10

    @classmethod
    def load(cls, config_path: str) -> "WorkerConfig":
        """Load configuration from JSON file."""
        with open(config_path, 'r') as f:
            data = json.load(f)

        ssh_config = SSHConfig(**data['ssh'])

        return cls(
            ssh=ssh_config,
            vps_base_path=data.get('vps_base_path', cls.vps_base_path),
            workspace_dir=data.get('workspace_dir', cls.workspace_dir),
            log_dir=data.get('log_dir', cls.log_dir),
            poll_interval_seconds=data.get('poll_interval_seconds', cls.poll_interval_seconds),
            heartbeat_interval_seconds=data.get('heartbeat_interval_seconds', cls.heartbeat_interval_seconds),
            error_backoff_seconds=data.get('error_backoff_seconds', cls.error_backoff_seconds),
        )


# =============================================================================
# Data Models
# =============================================================================

@dataclass
class ClaimMetadata:
    """Metadata added when a job is claimed."""
    claimed_at: str
    claimed_by: str
    worker_pid: int
    worker_hostname: str
    claim_token: str


@dataclass
class Job:
    """Job specification."""
    job_id: str
    type: str
    target_worker: str
    created_at: str
    params: Dict[str, Any] = field(default_factory=dict)
    timeout_seconds: int = 3600
    priority: int = 50
    metadata: Dict[str, Any] = field(default_factory=dict)
    _claim: Optional[Dict[str, Any]] = None
    _recovery_history: List[Dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Job":
        """Create Job from dictionary."""
        return cls(
            job_id=data['job_id'],
            type=data['type'],
            target_worker=data['target_worker'],
            created_at=data['created_at'],
            params=data.get('params', {}),
            timeout_seconds=data.get('timeout_seconds', 3600),
            priority=data.get('priority', 50),
            metadata=data.get('metadata', {}),
            _claim=data.get('_claim'),
            _recovery_history=data.get('_recovery_history', []),
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert Job to dictionary."""
        result = {
            'job_id': self.job_id,
            'type': self.type,
            'target_worker': self.target_worker,
            'created_at': self.created_at,
            'params': self.params,
            'timeout_seconds': self.timeout_seconds,
            'priority': self.priority,
            'metadata': self.metadata,
        }
        if self._claim:
            result['_claim'] = self._claim
        if self._recovery_history:
            result['_recovery_history'] = self._recovery_history
        return result


@dataclass
class JobResult:
    """Result of job execution."""
    success: bool
    exit_code: Optional[int] = None
    stdout: str = ""
    stderr: str = ""
    artifacts: List[str] = field(default_factory=list)
    error_message: Optional[str] = None
    duration_seconds: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        """Convert JobResult to dictionary."""
        return asdict(self)


# =============================================================================
# SSH Client
# =============================================================================

class SSHClient:
    """SSH/SCP client wrapper using paramiko."""

    def __init__(self, config: SSHConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self._client: Optional[paramiko.SSHClient] = None
        self._sftp: Optional[paramiko.SFTPClient] = None
        self._lock = threading.Lock()

    def _ensure_connected(self):
        """Ensure SSH connection is established."""
        if self._client is not None:
            try:
                # Test if connection is still alive
                self._client.get_transport().send_ignore()
                return
            except Exception:
                self._close()

        self._client = paramiko.SSHClient()

        # Load host keys
        if self.config.known_hosts_path:
            self._client.load_host_keys(self.config.known_hosts_path)
        else:
            self._client.load_system_host_keys()

        # Allow unknown hosts in development (remove in production)
        self._client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        self.logger.debug(f"Connecting to {self.config.host}:{self.config.port}")

        self._client.connect(
            hostname=self.config.host,
            port=self.config.port,
            username=self.config.username,
            key_filename=self.config.key_path,
            look_for_keys=False,
            allow_agent=False,
        )

        self._sftp = self._client.open_sftp()
        self.logger.debug("SSH connection established")

    def _close(self):
        """Close SSH connection."""
        if self._sftp:
            try:
                self._sftp.close()
            except Exception:
                pass
            self._sftp = None

        if self._client:
            try:
                self._client.close()
            except Exception:
                pass
            self._client = None

    def exec_command(self, command: str, timeout: int = 30) -> tuple:
        """Execute command over SSH. Returns (exit_code, stdout, stderr)."""
        with self._lock:
            self._ensure_connected()

            self.logger.debug(f"SSH exec: {command}")

            stdin, stdout, stderr = self._client.exec_command(command, timeout=timeout)
            exit_code = stdout.channel.recv_exit_status()
            stdout_text = stdout.read().decode('utf-8', errors='replace')
            stderr_text = stderr.read().decode('utf-8', errors='replace')

            return exit_code, stdout_text, stderr_text

    def upload_file(self, local_path: str, remote_path: str):
        """Upload a file via SFTP."""
        with self._lock:
            self._ensure_connected()
            self.logger.debug(f"SFTP upload: {local_path} -> {remote_path}")
            self._sftp.put(local_path, remote_path)

    def upload_string(self, content: str, remote_path: str):
        """Upload string content to remote file."""
        with self._lock:
            self._ensure_connected()
            self.logger.debug(f"SFTP upload string -> {remote_path}")
            with self._sftp.file(remote_path, 'w') as f:
                f.write(content)

    def download_file(self, remote_path: str, local_path: str):
        """Download a file via SFTP."""
        with self._lock:
            self._ensure_connected()
            self.logger.debug(f"SFTP download: {remote_path} -> {local_path}")
            self._sftp.get(remote_path, local_path)

    def download_string(self, remote_path: str) -> str:
        """Download remote file content as string."""
        with self._lock:
            self._ensure_connected()
            self.logger.debug(f"SFTP download string <- {remote_path}")
            with self._sftp.file(remote_path, 'r') as f:
                return f.read().decode('utf-8', errors='replace')

    def list_dir(self, remote_path: str) -> List[str]:
        """List directory contents."""
        with self._lock:
            self._ensure_connected()
            try:
                return self._sftp.listdir(remote_path)
            except FileNotFoundError:
                return []

    def mkdir_p(self, remote_path: str):
        """Create directory and parents (like mkdir -p)."""
        exit_code, _, stderr = self.exec_command(f"mkdir -p {remote_path}")
        if exit_code != 0:
            raise IOError(f"Failed to create directory {remote_path}: {stderr}")

    def mv(self, src: str, dst: str) -> bool:
        """Atomic move. Returns True if successful."""
        exit_code, _, _ = self.exec_command(f"mv {src} {dst}")
        return exit_code == 0

    def rm_rf(self, path: str):
        """Remove file or directory recursively."""
        self.exec_command(f"rm -rf {path}")

    def close(self):
        """Close the SSH connection."""
        with self._lock:
            self._close()


# =============================================================================
# Heartbeat Thread
# =============================================================================

class HeartbeatThread(threading.Thread):
    """Background thread that sends periodic heartbeats to VPS."""

    def __init__(
        self,
        ssh: SSHClient,
        worker_id: str,
        job_id: str,
        heartbeat_path: str,
        interval: int,
        logger: logging.Logger
    ):
        super().__init__(daemon=True)
        self.ssh = ssh
        self.worker_id = worker_id
        self.job_id = job_id
        self.heartbeat_path = heartbeat_path
        self.interval = interval
        self.logger = logger
        self._stop_event = threading.Event()
        self._status = "running"
        self._progress_message = ""

    def run(self):
        """Run heartbeat loop."""
        while not self._stop_event.wait(self.interval):
            try:
                heartbeat = {
                    "timestamp": utc_now_iso(),
                    "worker_id": self.worker_id,
                    "job_id": self.job_id,
                    "pid": os.getpid(),
                    "status": self._status,
                    "progress": self._progress_message,
                }
                self.ssh.upload_string(
                    json.dumps(heartbeat, indent=2),
                    self.heartbeat_path
                )
            except Exception as e:
                self.logger.warning(f"Failed to send heartbeat: {e}")

    def update_status(self, status: str, progress: str = ""):
        """Update the status reported in heartbeat."""
        self._status = status
        self._progress_message = progress

    def stop(self):
        """Stop the heartbeat thread."""
        self._stop_event.set()


# =============================================================================
# Worker
# =============================================================================

class Worker:
    """Main worker process."""

    def __init__(self, worker_id: str, config: WorkerConfig):
        self.worker_id = worker_id
        self.config = config
        self.base_dir = Path(__file__).parent.resolve()
        self.workspace_dir = self.base_dir / config.workspace_dir
        self.log_dir = self.base_dir / config.log_dir

        # Create directories
        self.workspace_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)

        # Set up logging
        self.logger = self._setup_logging()

        # SSH client
        self.ssh = SSHClient(config.ssh, self.logger)

        # State
        self.current_job: Optional[Job] = None
        self.heartbeat_thread: Optional[HeartbeatThread] = None
        self.shutdown_requested = False
        self.restart_requested = False

        # Signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _setup_logging(self) -> logging.Logger:
        """Set up logging with file rotation."""
        logger = logging.getLogger(f"worker.{self.worker_id}")
        logger.setLevel(logging.DEBUG)

        # Prevent propagation to avoid duplicate logs
        logger.propagate = False

        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_formatter = logging.Formatter(
            '%(asctime)s | %(levelname)-8s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(console_formatter)
        logger.addHandler(console_handler)

        # File handler with rotation
        log_file = self.log_dir / f"{self.worker_id}.log"
        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        )
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter(
            '%(asctime)s | %(levelname)-8s | %(funcName)s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

        return logger

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, requesting graceful shutdown")
        self.shutdown_requested = True

    def _vps_path(self, *parts: str) -> str:
        """Construct VPS path."""
        return f"{self.config.vps_base_path}/{'/'.join(parts)}"

    def run(self):
        """Main worker loop."""
        self.logger.info(f"Worker {self.worker_id} starting")
        self.logger.info(f"Workspace: {self.workspace_dir}")
        self.logger.info(f"VPS: {self.config.ssh.host}")

        consecutive_errors = 0
        max_consecutive_errors = 10

        while not self.shutdown_requested:
            try:
                # Check for signals from VPS
                signal_type = self._check_signals()
                if signal_type == 'shutdown':
                    self.logger.info("Shutdown signal received from VPS")
                    break
                elif signal_type == 'restart':
                    self.logger.info("Restart signal received from VPS")
                    self.restart_requested = True
                    break

                # Try to claim a job
                job = self._claim_next_job()

                if job:
                    consecutive_errors = 0
                    self._execute_job(job)
                else:
                    # No job available, wait before next poll
                    time.sleep(self.config.poll_interval_seconds)

                consecutive_errors = 0

            except KeyboardInterrupt:
                self.logger.info("Keyboard interrupt received")
                break
            except Exception as e:
                consecutive_errors += 1
                self.logger.exception(f"Error in main loop: {e}")

                if consecutive_errors >= max_consecutive_errors:
                    self.logger.error(f"Too many consecutive errors ({consecutive_errors}), shutting down")
                    break

                time.sleep(self.config.error_backoff_seconds)

        # Cleanup
        self.ssh.close()
        self.logger.info(f"Worker {self.worker_id} shut down")

        # Handle restart
        if self.restart_requested:
            self._do_restart()

    def _check_signals(self) -> Optional[str]:
        """Check for signals from VPS."""
        signals_dir = self._vps_path("signals", self.worker_id)

        try:
            files = self.ssh.list_dir(signals_dir)
        except Exception:
            return None

        # Priority order: shutdown > restart
        for signal_name in ['shutdown', 'restart']:
            signal_file = f"{signal_name}.signal"
            if signal_file in files:
                # Remove the signal file
                self.ssh.rm_rf(f"{signals_dir}/{signal_file}")
                return signal_name

        return None

    def _claim_next_job(self) -> Optional[Job]:
        """Attempt to claim the next pending job."""
        pending_dir = self._vps_path("jobs", "pending", self.worker_id)

        try:
            files = self.ssh.list_dir(pending_dir)
        except Exception as e:
            self.logger.debug(f"Error listing pending jobs: {e}")
            return None

        # Filter and sort JSON files
        job_files = sorted([f for f in files if f.endswith('.json')])

        if not job_files:
            return None

        # Try to claim the first job
        job_file = job_files[0]
        job_id = job_file.replace('.json', '')

        self.logger.info(f"Attempting to claim job: {job_id}")

        src = f"{pending_dir}/{job_file}"
        running_dir = self._vps_path("jobs", "running", self.worker_id, job_id)
        dst = f"{running_dir}/job.json"

        # Create running directory and move job file atomically
        self.ssh.mkdir_p(running_dir)

        if not self.ssh.mv(src, dst):
            self.logger.warning(f"Failed to claim job {job_id} (may have been recovered)")
            return None

        # Download and parse job
        try:
            job_content = self.ssh.download_string(dst)
            job = Job.from_dict(json.loads(job_content))
        except Exception as e:
            self.logger.error(f"Failed to parse job {job_id}: {e}")
            # Move to failed
            self._fail_job_early(job_id, str(e))
            return None

        # Add claim metadata
        import socket
        job._claim = {
            "claimed_at": utc_now_iso(),
            "claimed_by": self.worker_id,
            "worker_pid": os.getpid(),
            "worker_hostname": socket.gethostname(),
            "claim_token": uuid.uuid4().hex,
        }

        # Upload updated job with claim metadata
        self.ssh.upload_string(json.dumps(job.to_dict(), indent=2), dst)

        self.logger.info(f"Successfully claimed job: {job_id}")
        return job

    def _fail_job_early(self, job_id: str, error_message: str):
        """Move a job to failed state when it can't even be parsed."""
        running_dir = self._vps_path("jobs", "running", self.worker_id, job_id)
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        failed_dir = self._vps_path("jobs", "failed", date_str, job_id)

        # Create error file
        error_data = {
            "error": error_message,
            "failed_at": utc_now_iso(),
            "worker_id": self.worker_id,
        }
        self.ssh.upload_string(json.dumps(error_data, indent=2), f"{running_dir}/error.json")

        # Move to failed
        self.ssh.mkdir_p(self._vps_path("jobs", "failed", date_str))
        self.ssh.mv(running_dir, failed_dir)

    def _execute_job(self, job: Job):
        """Execute a claimed job."""
        self.current_job = job
        self.logger.info(f"Executing job {job.job_id} (type: {job.type})")

        start_time = time.time()
        running_dir = self._vps_path("jobs", "running", self.worker_id, job.job_id)
        heartbeat_path = f"{running_dir}/heartbeat"

        # Start heartbeat
        self.heartbeat_thread = HeartbeatThread(
            self.ssh,
            self.worker_id,
            job.job_id,
            heartbeat_path,
            self.config.heartbeat_interval_seconds,
            self.logger
        )
        self.heartbeat_thread.start()

        try:
            # Execute based on job type
            if job.type == 'run':
                result = self._execute_run_job(job)
            elif job.type == 'update_code':
                result = self._execute_update_code_job(job)
            elif job.type == 'restart':
                result = self._execute_restart_job(job)
            else:
                result = JobResult(
                    success=False,
                    error_message=f"Unknown job type: {job.type}"
                )

            result.duration_seconds = time.time() - start_time

            # Stop heartbeat
            self.heartbeat_thread.stop()
            self.heartbeat_thread.join(timeout=5)

            # Complete or fail the job
            if result.success:
                self._complete_job(job, result)
            else:
                self._fail_job(job, result)

        except Exception as e:
            self.logger.exception(f"Job {job.job_id} failed with exception: {e}")

            if self.heartbeat_thread:
                self.heartbeat_thread.stop()
                self.heartbeat_thread.join(timeout=5)

            result = JobResult(
                success=False,
                error_message=str(e),
                duration_seconds=time.time() - start_time
            )
            self._fail_job(job, result)
        finally:
            self.current_job = None
            self.heartbeat_thread = None

    def _execute_run_job(self, job: Job) -> JobResult:
        """Execute a 'run' type job (Python script execution)."""
        params = job.params
        script = params.get('script')
        args = params.get('args', [])
        env_vars = params.get('env', {})
        working_dir = params.get('working_dir', '')
        collect_artifacts = params.get('collect_artifacts', [])

        if not script:
            return JobResult(success=False, error_message="No script specified")

        # Determine working directory
        if working_dir:
            work_path = self.workspace_dir / working_dir
        else:
            work_path = self.workspace_dir

        script_path = work_path / script

        if not script_path.exists():
            return JobResult(
                success=False,
                error_message=f"Script not found: {script_path}"
            )

        # Build command
        cmd = [sys.executable, str(script_path)] + [str(a) for a in args]

        # Set up environment
        env = os.environ.copy()
        env.update(env_vars)

        self.logger.info(f"Running: {' '.join(cmd)}")
        self.logger.info(f"Working directory: {work_path}")

        # Update heartbeat status
        if self.heartbeat_thread:
            self.heartbeat_thread.update_status("executing", f"Running {script}")

        # Execute subprocess
        try:
            process = subprocess.Popen(
                cmd,
                cwd=str(work_path),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            try:
                stdout, stderr = process.communicate(timeout=job.timeout_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                stdout, stderr = process.communicate()
                return JobResult(
                    success=False,
                    exit_code=-1,
                    stdout=stdout,
                    stderr=stderr,
                    error_message=f"Job timed out after {job.timeout_seconds} seconds"
                )

        except Exception as e:
            return JobResult(success=False, error_message=str(e))

        # Collect artifacts
        artifacts = []
        for pattern in collect_artifacts:
            for match in work_path.glob(pattern):
                if match.is_file():
                    artifacts.append(str(match.relative_to(work_path)))

        success = process.returncode == 0

        return JobResult(
            success=success,
            exit_code=process.returncode,
            stdout=stdout,
            stderr=stderr,
            artifacts=artifacts,
            error_message=None if success else f"Exit code: {process.returncode}"
        )

    def _execute_update_code_job(self, job: Job) -> JobResult:
        """Execute an 'update_code' type job."""
        params = job.params
        update_type = params.get('update_type', 'git')

        if update_type == 'git':
            return self._git_update(params)
        elif update_type == 'command':
            return self._command_update(params)
        else:
            return JobResult(
                success=False,
                error_message=f"Unknown update type: {update_type}"
            )

    def _git_update(self, params: Dict[str, Any]) -> JobResult:
        """Update code via git."""
        git_ref = params.get('git_ref', 'main')
        post_commands = params.get('post_update_commands', [])

        if not (self.workspace_dir / '.git').exists():
            return JobResult(
                success=False,
                error_message="Workspace is not a git repository"
            )

        commands = [
            ['git', 'fetch', 'origin'],
            ['git', 'checkout', git_ref],
        ]

        # If it's a branch, pull
        if not self._is_commit_hash(git_ref):
            commands.append(['git', 'pull', 'origin', git_ref])

        # Run git commands
        all_output = []
        for cmd in commands:
            self.logger.info(f"Running: {' '.join(cmd)}")
            result = subprocess.run(
                cmd,
                cwd=str(self.workspace_dir),
                capture_output=True,
                text=True
            )
            all_output.append(f"$ {' '.join(cmd)}\n{result.stdout}\n{result.stderr}")

            if result.returncode != 0:
                return JobResult(
                    success=False,
                    exit_code=result.returncode,
                    stdout='\n'.join(all_output),
                    stderr=result.stderr,
                    error_message=f"Git command failed: {' '.join(cmd)}"
                )

        # Run post-update commands
        for cmd_str in post_commands:
            self.logger.info(f"Running post-update: {cmd_str}")
            result = subprocess.run(
                cmd_str,
                cwd=str(self.workspace_dir),
                shell=True,
                capture_output=True,
                text=True
            )
            all_output.append(f"$ {cmd_str}\n{result.stdout}\n{result.stderr}")

            if result.returncode != 0:
                return JobResult(
                    success=False,
                    exit_code=result.returncode,
                    stdout='\n'.join(all_output),
                    stderr=result.stderr,
                    error_message=f"Post-update command failed: {cmd_str}"
                )

        # Get current commit
        result = subprocess.run(
            ['git', 'rev-parse', 'HEAD'],
            cwd=str(self.workspace_dir),
            capture_output=True,
            text=True
        )
        current_commit = result.stdout.strip()

        return JobResult(
            success=True,
            exit_code=0,
            stdout='\n'.join(all_output) + f"\nCurrent commit: {current_commit}",
            stderr=""
        )

    def _command_update(self, params: Dict[str, Any]) -> JobResult:
        """Update code via custom commands."""
        commands = params.get('commands', [])

        all_output = []
        for cmd_str in commands:
            self.logger.info(f"Running: {cmd_str}")
            result = subprocess.run(
                cmd_str,
                cwd=str(self.workspace_dir),
                shell=True,
                capture_output=True,
                text=True
            )
            all_output.append(f"$ {cmd_str}\n{result.stdout}\n{result.stderr}")

            if result.returncode != 0:
                return JobResult(
                    success=False,
                    exit_code=result.returncode,
                    stdout='\n'.join(all_output),
                    stderr=result.stderr,
                    error_message=f"Command failed: {cmd_str}"
                )

        return JobResult(
            success=True,
            exit_code=0,
            stdout='\n'.join(all_output),
            stderr=""
        )

    def _is_commit_hash(self, ref: str) -> bool:
        """Check if ref looks like a commit hash."""
        return len(ref) == 40 and all(c in '0123456789abcdef' for c in ref.lower())

    def _execute_restart_job(self, job: Job) -> JobResult:
        """Execute a 'restart' type job."""
        params = job.params
        reason = params.get('reason', 'requested')
        delay = params.get('restart_delay_seconds', 5)

        self.logger.info(f"Restart requested: {reason}")
        self.logger.info(f"Will restart in {delay} seconds after job completion")

        self.restart_requested = True

        return JobResult(
            success=True,
            exit_code=0,
            stdout=f"Restart scheduled. Reason: {reason}. Delay: {delay}s",
            stderr=""
        )

    def _complete_job(self, job: Job, result: JobResult):
        """Mark a job as completed and upload results."""
        self.logger.info(f"Job {job.job_id} completed successfully")

        running_dir = self._vps_path("jobs", "running", self.worker_id, job.job_id)
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        completed_dir = self._vps_path("jobs", "completed", date_str, job.job_id)

        # Upload result
        result_data = {
            "success": True,
            "completed_at": utc_now_iso(),
            "duration_seconds": result.duration_seconds,
            "exit_code": result.exit_code,
            "artifact_count": len(result.artifacts),
        }
        self.ssh.upload_string(json.dumps(result_data, indent=2), f"{running_dir}/result.json")

        # Upload stdout/stderr
        self.ssh.upload_string(result.stdout, f"{running_dir}/stdout.log")
        self.ssh.upload_string(result.stderr, f"{running_dir}/stderr.log")

        # Upload artifacts
        if result.artifacts:
            self.ssh.mkdir_p(f"{running_dir}/artifacts")
            for artifact_path in result.artifacts:
                local_path = self.workspace_dir / artifact_path
                if local_path.exists():
                    remote_path = f"{running_dir}/artifacts/{Path(artifact_path).name}"
                    try:
                        self.ssh.upload_file(str(local_path), remote_path)
                    except Exception as e:
                        self.logger.warning(f"Failed to upload artifact {artifact_path}: {e}")

        # Move to completed
        self.ssh.mkdir_p(self._vps_path("jobs", "completed", date_str))
        self.ssh.mv(running_dir, completed_dir)

    def _fail_job(self, job: Job, result: JobResult):
        """Mark a job as failed and upload error details."""
        self.logger.error(f"Job {job.job_id} failed: {result.error_message}")

        running_dir = self._vps_path("jobs", "running", self.worker_id, job.job_id)
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        failed_dir = self._vps_path("jobs", "failed", date_str, job.job_id)

        # Upload error
        error_data = {
            "success": False,
            "failed_at": utc_now_iso(),
            "duration_seconds": result.duration_seconds,
            "exit_code": result.exit_code,
            "error_message": result.error_message,
        }
        self.ssh.upload_string(json.dumps(error_data, indent=2), f"{running_dir}/error.json")

        # Upload stdout/stderr
        self.ssh.upload_string(result.stdout, f"{running_dir}/stdout.log")
        self.ssh.upload_string(result.stderr, f"{running_dir}/stderr.log")

        # Move to failed
        self.ssh.mkdir_p(self._vps_path("jobs", "failed", date_str))
        self.ssh.mv(running_dir, failed_dir)

    def _do_restart(self):
        """Perform worker restart."""
        self.logger.info("Performing restart...")

        # Create a batch file that will restart the worker
        restart_script = self.base_dir / f"restart_{self.worker_id}.bat"

        script_content = f"""@echo off
timeout /t 5 /nobreak > nul
cd /d "{self.base_dir}"
python worker.py --worker-id {self.worker_id}
"""

        restart_script.write_text(script_content)

        # Start the restart script detached
        subprocess.Popen(
            [str(restart_script)],
            shell=True,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS,
            close_fds=True,
            start_new_session=True
        )


# =============================================================================
# Utilities
# =============================================================================

def utc_now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()


# =============================================================================
# Main
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Pull-based worker process",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python worker.py --worker-id w1
    python worker.py --worker-id w2 --config my_config.json
        """
    )
    parser.add_argument(
        '--worker-id',
        required=True,
        choices=['w1', 'w2'],
        help='Worker identifier'
    )
    parser.add_argument(
        '--config',
        default='config.json',
        help='Path to configuration file (default: config.json)'
    )

    args = parser.parse_args()

    # Load configuration
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = Path(__file__).parent / config_path

    if not config_path.exists():
        print(f"Error: Configuration file not found: {config_path}", file=sys.stderr)
        sys.exit(1)

    try:
        config = WorkerConfig.load(str(config_path))
    except Exception as e:
        print(f"Error loading configuration: {e}", file=sys.stderr)
        sys.exit(1)

    # Create and run worker
    worker = Worker(args.worker_id, config)
    worker.run()


if __name__ == '__main__':
    main()

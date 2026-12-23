"""Safety checks for the single local Windows demo. No automatic cleanup."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess

from taxi_settings import COLLECTIONS, DATABASE, PORT, PROJECT, ROOT, RUN, SAVED


def checkpoint():
    target = ROOT / RUN
    for path in (*reversed(target.relative_to(PROJECT).parents), target):
        path = PROJECT / path
        try:
            meta = path.lstat()
        except FileNotFoundError:
            continue
        if (not stat.S_ISDIR(meta.st_mode) or path.resolve(strict=True) != path
                or getattr(meta, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            raise ValueError("Unsafe checkpoint path.")
    return target


def generation():
    try:
        info = checkpoint().stat()
    except FileNotFoundError:
        return None
    return info.st_ino, info.st_birthtime_ns


def check_processes(processes):
    for item in processes:
        cmd = (item.get("cmd") or "").lower()
        if not cmd and item.get("broker"):
            continue
        if (not cmd or "taxiproducer" in cmd or "taxistreaming" in cmd
                or RUN in cmd or "sbt-launch" in cmd or "spark-submit" in cmd
                or ("@" in cmd and "org.jetbrains" not in cmd)):
            raise ValueError("Stop local demo jobs first. An active or unidentified JVM prevents cleanup.")


def require_idle():
    if os.name != "nt":
        raise ValueError("Cannot verify local Windows processes.")
    script = """
    $ErrorActionPreference='Stop'
    $brokers=@(Get-NetTCPConnection -State Listen -ErrorAction Stop |
        Where-Object LocalPort -eq 9092 | ForEach-Object OwningProcess)
    $jobs=@(Get-CimInstance Win32_Process -Filter "Name='java.exe' OR Name='javaw.exe'" |
        ForEach-Object { @{cmd=$_.CommandLine; broker=($brokers -contains $_.ProcessId)} })
    ConvertTo-Json -Compress -InputObject $jobs
    """
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
            capture_output=True, check=True, timeout=45, creationflags=subprocess.CREATE_NO_WINDOW
        )
        jobs = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise ValueError("Could not verify local Java processes. Cleanup blocked.") from exc
    check_processes(jobs)


def check_tree(target):
    import _winapi
    def inspect(path):
        if path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("Checkpoint contains a link or junction.")
        # OPEN_EXISTING, no sharing, FILE_FLAG_BACKUP_SEMANTICS for directories.
        handle = _winapi.CreateFile(str(path), 0, 0, 0, 3, 0x02000000, 0)
        _winapi.CloseHandle(handle)
        if path.is_dir():
            for child in path.iterdir():
                inspect(child)
    inspect(target)


@contextmanager
def cleanup_lock():
    import msvcrt
    checkpoint()
    ROOT.mkdir(parents=True, exist_ok=True)
    lock = ROOT / ("." + RUN + ".lock")
    if lock.is_symlink() or (lock.exists() and not lock.is_file()):
        raise ValueError("Unsafe demo lock path.")
    with lock.open("a+b") as handle:
        handle.seek(0)
        try:
            # Scala owns 0 (stream), 1 (producer), 2 (ready). Never unlink.
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 3)
        except OSError as exc:
            raise ValueError("Live Demo is busy. Stop both jobs or wait for cleanup.") from exc
        yield  # closing the handle releases the lock even after an exception


def reset(db, confirmed, expected):
    if RUN == SAVED or confirmed is not True or db.name != DATABASE or DATABASE != "chicago_taxi_final":
        raise ValueError("Only a new final demo session can be cleaned.")
    if db.client.address not in (("localhost", PORT), ("127.0.0.1", PORT)):
        raise ValueError("Confirmation and the correct database are required.")
    if expected is None:
        raise ValueError("No local checkpoint for this session. Check your working directory.")
    with cleanup_lock():
        target = checkpoint()
        query = {"benchmark_run": RUN}
        def remaining():
            return any(db[name].count_documents(query) for name in COLLECTIONS)
    
        if generation() != expected:
            raise ValueError("Session changed. Refresh and confirm again.")
        require_idle()
        if checkpoint() != target or generation() != expected:
            raise ValueError("Session changed during validation.")
        current = generation()
        check_tree(target)
        require_idle()
        if generation() != current or current is None:
            raise ValueError("Checkpoint changed during cleanup.")
        for name in COLLECTIONS:
            db[name].delete_many(query)
        if remaining() or generation() != current:
            raise ValueError("Incomplete reset. Keep Streaming stopped.")
        check_tree(target)
        shutil.rmtree(target)
        if generation() is not None or remaining():
            raise ValueError("Could not verify an empty session.")

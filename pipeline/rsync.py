#!/usr/bin/env python3

import logging
import os
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path


# ============================================================
# Configuration
# ============================================================

SOURCE_DIR = Path("/path/on/edge/computer")

# Example:
# DESTINATION = "abc12345@ws123.diamond.ac.uk:/dls/i13-1/data/2026/..."
DESTINATION = "FEDID@DIAMOND_HOST:/dls/i13-1/data/2026/..."

# How often to inspect the source directory.
SCAN_INTERVAL_SECONDS = 60

# A file must be completely unchanged for this long before transfer.
# Increase this if acquisition files occasionally pause while being written.
STABLE_SECONDS = 300

# Prevent a transfer from hanging indefinitely.
RSYNC_TIMEOUT_SECONDS = 3600

LOG_FILE = Path("/var/tmp/edge_rsync.log")

# Optional filename patterns to ignore.
EXCLUDED_SUFFIXES = {
    ".tmp",
    ".partial",
    ".part",
    ".swp",
}

# Set to True if source files should be removed after successful transfer.
# Keeping this False is safer.
REMOVE_SOURCE_FILES = False


# ============================================================
# Internal state
# ============================================================

# relative_path -> (size, modification_time_ns, first_seen_unchanged_time, synced)
file_states: dict[str, tuple[int, int, float, bool]] = {}

running = True


def stop_service(signum, frame):
    """Handle systemd stop, SIGTERM or Ctrl+C cleanly."""
    global running
    running = False
    logging.info("Received signal %s; stopping", signum)


def configure_logging():
    logging.basicConfig(
        filename=LOG_FILE,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )


def validate_configuration():
    if not SOURCE_DIR.is_dir():
        raise RuntimeError(f"Source directory does not exist: {SOURCE_DIR}")

    for executable in ("rsync", "sshpass", "ssh"):
        if shutil.which(executable) is None:
            raise RuntimeError(
                f"Required command is not installed or not in PATH: {executable}"
            )

    if not os.environ.get("SSHPASS"):
        raise RuntimeError(
            "SSHPASS is not set. Supply it securely through the systemd "
            "EnvironmentFile described below."
        )


def should_consider(path: Path) -> bool:
    """Return False for known temporary files and symlinks."""
    if not path.is_file() or path.is_symlink():
        return False

    if path.suffix.lower() in EXCLUDED_SUFFIXES:
        return False

    if path.name.startswith("."):
        return False

    return True


def find_stable_files() -> list[str]:
    """
    Return paths, relative to SOURCE_DIR, which have had unchanged size and
    modification time for at least STABLE_SECONDS and have not already been
    transferred.
    """
    now = time.monotonic()
    current_paths = set()
    stable_files = []

    for path in SOURCE_DIR.rglob("*"):
        if not should_consider(path):
            continue

        try:
            stat = path.stat()
        except FileNotFoundError:
            # The acquisition process may rename a file while scanning.
            continue
        except OSError as exc:
            logging.warning("Could not inspect %s: %s", path, exc)
            continue

        relative_path = path.relative_to(SOURCE_DIR).as_posix()
        current_paths.add(relative_path)

        signature = (stat.st_size, stat.st_mtime_ns)
        previous = file_states.get(relative_path)

        if previous is None or previous[:2] != signature:
            # New file, or it has changed since the previous scan: (re)arm it.
            file_states[relative_path] = (
                stat.st_size,
                stat.st_mtime_ns,
                now,
                False,
            )
            continue

        unchanged_since = previous[2]
        already_synced = previous[3]

        if not already_synced and now - unchanged_since >= STABLE_SECONDS:
            stable_files.append(relative_path)

    # Remove state for files which have disappeared.
    for missing_path in set(file_states) - current_paths:
        del file_states[missing_path]

    return stable_files


def mark_synced(relative_paths: list[str]) -> None:
    """Record that these files were transferred so they are not resent."""
    for relative_path in relative_paths:
        state = file_states.get(relative_path)
        if state is not None:
            file_states[relative_path] = (state[0], state[1], state[2], True)


def run_rsync(relative_paths: list[str]) -> bool:
    """
    Transfer only the selected files.

    A NUL-separated --files-from list safely handles spaces, quotes and
    unusual characters in filenames.
    """
    if not relative_paths:
        return True

    list_file_name = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix="edge-rsync-",
            delete=False,
        ) as list_file:
            list_file_name = list_file.name

            for relative_path in relative_paths:
                list_file.write(relative_path.encode("utf-8"))
                list_file.write(b"\0")

        command = [
            "sshpass",
            "-e",
            "rsync",
            "--archive",
            "--relative",
            "--from0",
            f"--files-from={list_file_name}",
            "--partial",
            "--delay-updates",
            "--timeout=300",
            "--protect-args",
            "-e",
            (
                "ssh "
                "-o BatchMode=no "
                "-o NumberOfPasswordPrompts=1 "
                "-o ConnectTimeout=30 "
                "-o ServerAliveInterval=30 "
                "-o ServerAliveCountMax=3"
            ),
            str(SOURCE_DIR) + "/",
            DESTINATION,
        ]

        if REMOVE_SOURCE_FILES:
            command.insert(3, "--remove-source-files")

        logging.info(
            "Starting rsync for %d stable file(s)",
            len(relative_paths),
        )

        result = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=RSYNC_TIMEOUT_SECONDS,
            check=False,
        )

        if result.stdout.strip():
            logging.info("rsync output: %s", result.stdout.strip())

        if result.returncode != 0:
            logging.error(
                "rsync failed with exit code %d: %s",
                result.returncode,
                result.stderr.strip(),
            )
            return False

        logging.info(
            "Successfully synchronised %d file(s)",
            len(relative_paths),
        )
        return True

    except subprocess.TimeoutExpired:
        logging.error(
            "rsync exceeded the configured timeout of %d seconds",
            RSYNC_TIMEOUT_SECONDS,
        )
        return False

    except OSError as exc:
        logging.exception("Could not run rsync: %s", exc)
        return False

    finally:
        if list_file_name is not None:
            try:
                os.unlink(list_file_name)
            except FileNotFoundError:
                pass


def main():
    configure_logging()
    validate_configuration()

    signal.signal(signal.SIGTERM, stop_service)
    signal.signal(signal.SIGINT, stop_service)

    logging.info(
        "Starting edge rsync service: %s -> %s",
        SOURCE_DIR,
        DESTINATION,
    )

    while running:
        try:
            stable_files = find_stable_files()

            if stable_files:
                if run_rsync(stable_files):
                    mark_synced(stable_files)
            else:
                logging.debug("No stable files found")

        except Exception:
            # Keep the monitor alive following an unexpected scan error.
            logging.exception("Unexpected error during synchronisation cycle")

        # Using short sleeps allows SIGTERM to stop the service promptly.
        sleep_remaining = SCAN_INTERVAL_SECONDS

        while running and sleep_remaining > 0:
            sleep_period = min(1, sleep_remaining)
            time.sleep(sleep_period)
            sleep_remaining -= sleep_period

    logging.info("Edge rsync service stopped")


if __name__ == "__main__":
    main()
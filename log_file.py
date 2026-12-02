from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import sys
import threading

LOG_DIR = Path(__file__).resolve().parent / "logs"
MAX_LOG_BYTES = 20 * 1024 * 1024
BACKUP_COUNT = 2


class TeeStream:
    def __init__(self, terminal, logger: logging.Logger) -> None:
        self.terminal = terminal
        self.logger = logger
        self.pending = threading.local()

    def write(self, text: str) -> int:
        self.terminal.write(text)
        data = getattr(self.pending, "text", "") + text
        *lines, self.pending.text = data.split("\n")
        for line in lines:
            self.logger.info(line)
        return len(text)

    def flush(self) -> None:
        self.terminal.flush()

    def __getattr__(self, name: str):
        return getattr(self.terminal, name)


def start_log_file(name: str) -> Path | None:
    path = LOG_DIR / f"{name}.log"
    try:
        LOG_DIR.mkdir(exist_ok=True)
        handler = RotatingFileHandler(path, maxBytes=MAX_LOG_BYTES, backupCount=BACKUP_COUNT, encoding="utf-8")
    except OSError as e:
        print(f"Warning: cannot write log file {path}: {e}")
        return None

    handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    logger = logging.getLogger(f"terminal.{name}")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.propagate = False

    sys.stdout = TeeStream(sys.stdout, logger)
    sys.stderr = TeeStream(sys.stderr, logger)
    print(f"Saving log to {path}")
    return path

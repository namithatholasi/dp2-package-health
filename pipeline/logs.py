"""Log every task to the Prefect logger AND to its own file in logs/."""

import logging

from prefect import get_run_logger

from .config import LOG_DIR


class TaskLogger:
    """Sends each message to the Prefect run logger and to logs/<name>.log."""

    def __init__(self, name: str):
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        self.prefect = get_run_logger()
        self.file = logging.getLogger(f"pipeline.{name}")
        self.file.setLevel(logging.INFO)
        self.file.propagate = False
        log_path = LOG_DIR / f"{name}.log"
        if not any(getattr(h, "baseFilename", None) == str(log_path) for h in self.file.handlers):
            handler = logging.FileHandler(log_path, encoding="utf-8")
            handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
            self.file.addHandler(handler)

    def info(self, msg: str, *args) -> None:
        self.prefect.info(msg, *args)
        self.file.info(msg, *args)

    def warning(self, msg: str, *args) -> None:
        self.prefect.warning(msg, *args)
        self.file.warning(msg, *args)

    def error(self, msg: str, *args) -> None:
        self.prefect.error(msg, *args)
        self.file.error(msg, *args)

    def block(self, title: str, text: str) -> None:
        """Log a multi-line block such as a printed table."""
        self.info("%s\n%s", title, text)

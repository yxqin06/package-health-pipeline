# TASKLOG CLASS
import logging
from pathlib import Path
from prefect import get_run_logger

class Tasklog:
    def __init__(self, name):
        self.prefect = get_run_logger()
        self.file = logging.getLogger(f"pipeline.{name}")
        if not self.file.handlers:  # retries rerun the task, don't add a second file handler
            Path("logs").mkdir(exist_ok=True)
            handler = logging.FileHandler(f"logs/{name}.log")
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            self.file.addHandler(handler)
            self.file.setLevel(logging.INFO)
            self.file.propagate = False # keep these lines out of other loggers
    def info(self, msg):
        self.prefect.info(msg)
        self.file.info(msg)

    def warning(self, msg):
        self.prefect.warning(msg)
        self.file.warning(msg)

    def error(self, msg):
        self.prefect.error(msg)
        self.file.error(msg)
        
import logging
from datetime import datetime


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
        ))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


def log_pipeline_start(logger: logging.Logger, layer: str, table: str):
    logger.info(f"Pipeline START | layer={layer} | table={table} | ts={datetime.utcnow().isoformat()}")


def log_pipeline_end(logger: logging.Logger, layer: str, table: str, rows: int):
    logger.info(f"Pipeline END   | layer={layer} | table={table} | rows_written={rows} | ts={datetime.utcnow().isoformat()}")

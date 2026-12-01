# logger.py
import logging
from pathlib import Path

def get_logger(module_name: str) -> logging.Logger:
    BASE_DIR = Path(__file__).resolve().parent.parent
    log_dir = BASE_DIR / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(module_name)
    logger.setLevel(logging.INFO)

    # Prevent duplicate logs if imported multiple times
    if not logger.handlers:
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(funcName)s:%(lineno)d | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )

        # File handler for audit trail
        file_handler = logging.FileHandler(log_dir / "etl_audit.log", encoding="utf-8")
        file_handler.setFormatter(formatter)

        # Console handler for terminal monitoring
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger

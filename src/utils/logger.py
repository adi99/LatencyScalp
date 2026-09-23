"""Logging configuration."""

import logging
import sys
from pathlib import Path
from typing import Optional


class _ConsoleSafeFormatter(logging.Formatter):
    """Keep logging operational when a Windows console cannot encode Unicode."""

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
        return message.encode(encoding, errors="backslashreplace").decode(encoding)


def get_logger(name: str, log_file: Optional[str] = None, level: str = "INFO") -> logging.Logger:
    """
    Get configured logger.
    
    Args:
        name: Logger name
        log_file: Optional log file path
        level: Log level
        
    Returns:
        Configured logger
    """
    logger = logging.getLogger(name)
    
    # Only configure if not already configured
    if not logger.handlers:
        logger.setLevel(getattr(logging, level.upper()))
        
        # Console handler with color
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.DEBUG)
        
        # Format with colors
        console_format = _ConsoleSafeFormatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(console_format)
        logger.addHandler(console_handler)
        
        # File handler if specified
        if log_file:
            log_path = Path(log_file)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setLevel(logging.DEBUG)
            file_format = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            file_handler.setFormatter(file_format)
            logger.addHandler(file_handler)
    
    return logger

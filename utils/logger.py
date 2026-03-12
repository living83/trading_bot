"""
logger.py — 로깅 유틸리티
- trading.log : 매매 이벤트 (INFO 이상)
- error.log   : 에러 전용 (ERROR 이상)
- 콘솔 : 컬러 출력 (INFO 이상)
- 날짜별 자동 롤링 (자정 기준)
"""

import logging
import logging.handlers
from pathlib import Path

from config.settings import settings

_loggers: dict[str, logging.Logger] = {}


def get_logger(name: str) -> logging.Logger:
    """이름별 로거를 반환 (이미 생성된 경우 재사용)"""
    if name in _loggers:
        return _loggers[name]

    log_dir: Path = settings.LOG_DIR
    log_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False

    fmt = logging.Formatter(
        fmt="[%(asctime)s] %(levelname)-8s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # ── 콘솔 핸들러 ──────────────────────────────
    ch = logging.StreamHandler()
    ch.setLevel(getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO))
    ch.setFormatter(_ColorFormatter(fmt))
    logger.addHandler(ch)

    # ── trading.log (자정 롤링) ───────────────────
    trading_fh = logging.handlers.TimedRotatingFileHandler(
        filename=log_dir / "trading.log",
        when="midnight",
        backupCount=30,
        encoding="utf-8",
    )
    trading_fh.setLevel(logging.INFO)
    trading_fh.setFormatter(fmt)
    logger.addHandler(trading_fh)

    # ── error.log (에러 전용) ─────────────────────
    error_fh = logging.handlers.TimedRotatingFileHandler(
        filename=log_dir / "error.log",
        when="midnight",
        backupCount=30,
        encoding="utf-8",
    )
    error_fh.setLevel(logging.ERROR)
    error_fh.setFormatter(fmt)
    logger.addHandler(error_fh)

    _loggers[name] = logger
    return logger


class _ColorFormatter(logging.Formatter):
    """콘솔 컬러 포매터 (Windows ANSI 지원)"""

    COLORS = {
        "DEBUG":    "\033[37m",    # 회색
        "INFO":     "\033[36m",    # 청록
        "WARNING":  "\033[33m",    # 노랑
        "ERROR":    "\033[31m",    # 빨강
        "CRITICAL": "\033[35m",    # 보라
    }
    RESET = "\033[0m"

    def __init__(self, base_fmt: logging.Formatter):
        super().__init__()
        self._base = base_fmt

    def format(self, record: logging.LogRecord) -> str:
        color = self.COLORS.get(record.levelname, "")
        msg = self._base.format(record)
        return f"{color}{msg}{self.RESET}"

"""
settings.py — 키움증권 자동매매 시스템 설정
환경변수(.env) 또는 기본값으로 모든 파라미터를 관리합니다.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# 프로젝트 루트 기준 .env 파일 로드
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


class Settings:
    """전역 설정 싱글톤"""

    # ─────────────────────────────────────────
    # 키움증권 계정
    # ─────────────────────────────────────────
    ACCOUNT_NUMBER: str = os.getenv("KIWOOM_ACCOUNT", "")          # 예: "1234567890"
    ACCOUNT_PWD: str    = os.getenv("KIWOOM_PWD", "")              # 계좌 비밀번호
    CERT_PWD: str       = os.getenv("KIWOOM_CERT_PWD", "")         # 공동인증서 비밀번호
    IS_REAL: bool       = os.getenv("KIWOOM_REAL", "false").lower() == "true"

    # ─────────────────────────────────────────
    # 텔레그램
    # ─────────────────────────────────────────
    TELEGRAM_TOKEN: str   = os.getenv("TELEGRAM_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # ─────────────────────────────────────────
    # 운영 모드
    # ─────────────────────────────────────────
    DRY_RUN: bool = os.getenv("DRY_RUN", "true").lower() == "true"   # True=모의, False=실전

    # ─────────────────────────────────────────
    # 매매 파라미터
    # ─────────────────────────────────────────
    WATCH_LIST: list[str] = [
        code.strip()
        for code in os.getenv("WATCH_LIST", "005930,000660,035420").split(",")
        if code.strip()
    ]  # 감시 종목 코드 (삼성전자, SK하이닉스, NAVER)

    MAX_POSITIONS: int   = int(os.getenv("MAX_POSITIONS", "5"))     # 최대 동시 보유 종목 수
    ORDER_AMOUNT: int    = int(os.getenv("ORDER_AMOUNT", "500000"))  # 종목당 매수 금액 (원)

    # 리스크 한도
    STOP_LOSS_PCT: float  = float(os.getenv("STOP_LOSS_PCT", "-3.0"))   # 손절 기준 (%)
    TAKE_PROFIT_PCT: float = float(os.getenv("TAKE_PROFIT_PCT", "5.0")) # 익절 기준 (%)
    MAX_DAILY_LOSS: float  = float(os.getenv("MAX_DAILY_LOSS", "-5.0")) # 일일 최대 손실 (%)

    # ─────────────────────────────────────────
    # 스케줄 시간 (KST)
    # ─────────────────────────────────────────
    PRE_MARKET_TIME: str  = "08:50"   # 장전 데이터 준비
    MARKET_OPEN_TIME: str = "09:00"   # 장 시작
    MARKET_CLOSE_TIME: str = "15:30"  # 장 종료 / 청산
    CYCLE_INTERVAL_SEC: int = 60       # 매매 사이클 간격 (초)

    # ─────────────────────────────────────────
    # 전략 파라미터
    # ─────────────────────────────────────────
    MA_SHORT: int = int(os.getenv("MA_SHORT", "5"))    # 단기 이동평균 (분봉)
    MA_LONG: int  = int(os.getenv("MA_LONG", "20"))    # 장기 이동평균 (분봉)
    RSI_PERIOD: int = int(os.getenv("RSI_PERIOD", "14"))
    RSI_OVERSOLD: float  = float(os.getenv("RSI_OVERSOLD", "30.0"))
    RSI_OVERBOUGHT: float = float(os.getenv("RSI_OVERBOUGHT", "70.0"))

    # ─────────────────────────────────────────
    # 로그
    # ─────────────────────────────────────────
    LOG_DIR: Path = BASE_DIR / "logs"
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")

    def __repr__(self) -> str:
        mode = "실전" if self.IS_REAL and not self.DRY_RUN else "모의(DRY_RUN)"
        return (
            f"<Settings mode={mode} account={self.ACCOUNT_NUMBER[:4]}**** "
            f"watchlist={self.WATCH_LIST} max_pos={self.MAX_POSITIONS}>"
        )


# 전역 인스턴스
settings = Settings()

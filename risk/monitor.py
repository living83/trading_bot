"""
monitor.py — 리스크 감시 모듈
매 사이클마다 보유 종목 손익률을 감시하고,
손절/익절 조건 도달 시 즉시 매도 신호를 반환합니다.

감시 항목:
  1. 종목별 손절선 (기본 -3%)
  2. 종목별 익절선 (기본 +5%)
  3. 계좌 일일 최대 손실 한도 (기본 -5%)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from config.settings import settings
from utils.logger import get_logger
import utils.telegram as tg

log = get_logger("risk")


@dataclass
class RiskEvent:
    code: str
    name: str
    pnl_pct: float
    action: str          # "STOP_LOSS" | "TAKE_PROFIT" | "DAILY_LIMIT"
    reason: str


class RiskMonitor:
    """보유 종목 리스크 감시"""

    def __init__(self, initial_balance: int = 0):
        self._initial_balance: int = initial_balance   # 당일 시작 잔고
        self._triggered: set[str] = set()               # 이미 처리된 종목 코드
        self._trading_halted: bool = False              # 거래 중지 플래그

    # ─────────────────────────────────────────
    # 공개 API
    # ─────────────────────────────────────────

    @property
    def is_halted(self) -> bool:
        """거래 중지 여부"""
        return self._trading_halted

    def check(self, holdings: list[dict], current_balance: int) -> list[RiskEvent]:
        """
        보유 종목 전체를 점검하고 리스크 이벤트 목록을 반환합니다.
        반환된 이벤트에 대해 Orchestrator가 매도를 실행합니다.

        Args:
            holdings: DataCollector.get_balance()["holdings"]
            current_balance: 현재 총 평가 금액
        """
        if self._trading_halted:
            return []

        events: list[RiskEvent] = []

        # ── 1. 계좌 일일 손실 한도 점검 ────────────────
        if self._initial_balance > 0:
            daily_pnl_pct = (
                (current_balance - self._initial_balance)
                / self._initial_balance * 100
            )
            if daily_pnl_pct <= settings.MAX_DAILY_LOSS:
                log.critical(
                    "일일 최대 손실 초과: %.2f%% (한도: %.2f%%)",
                    daily_pnl_pct, settings.MAX_DAILY_LOSS,
                )
                self._trading_halted = True
                tg.notify_risk(
                    "ALL", "전체계좌",
                    daily_pnl_pct,
                    f"거래 중지 (일일 손실 {daily_pnl_pct:.2f}%)",
                )
                # 전 종목 강제 청산 이벤트
                for h in holdings:
                    events.append(RiskEvent(
                        code=h["code"], name=h["name"],
                        pnl_pct=h["pnl_pct"],
                        action="DAILY_LIMIT",
                        reason=f"일일 손실 한도 초과 ({daily_pnl_pct:.2f}%)",
                    ))
                return events

        # ── 2. 종목별 손절/익절 점검 ────────────────────
        for h in holdings:
            code = h["code"]
            if code in self._triggered:
                continue

            pnl = h["pnl_pct"]

            if pnl <= settings.STOP_LOSS_PCT:
                log.warning(
                    "[%s] 손절 발동: %.2f%% (한계: %.2f%%)",
                    code, pnl, settings.STOP_LOSS_PCT,
                )
                self._triggered.add(code)
                tg.notify_risk(code, h["name"], pnl, "손절 매도")
                events.append(RiskEvent(
                    code=code, name=h["name"], pnl_pct=pnl,
                    action="STOP_LOSS",
                    reason=f"손절 (손익률 {pnl:.2f}%)",
                ))

            elif pnl >= settings.TAKE_PROFIT_PCT:
                log.info(
                    "[%s] 익절 발동: %.2f%% (목표: %.2f%%)",
                    code, pnl, settings.TAKE_PROFIT_PCT,
                )
                self._triggered.add(code)
                tg.notify_risk(code, h["name"], pnl, "익절 매도")
                events.append(RiskEvent(
                    code=code, name=h["name"], pnl_pct=pnl,
                    action="TAKE_PROFIT",
                    reason=f"익절 (손익률 {pnl:.2f}%)",
                ))

        return events

    def release(self, code: str) -> None:
        """매도 완료 후 해당 종목 리스크 상태 초기화"""
        self._triggered.discard(code)

    def reset_daily(self, balance: int) -> None:
        """당일 시작 시 초기화 (09:00 호출)"""
        self._initial_balance = balance
        self._triggered.clear()
        self._trading_halted = False
        log.info("리스크 모니터 초기화 — 시작 잔고=%s원", f"{balance:,}")

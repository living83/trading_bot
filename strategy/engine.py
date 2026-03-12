"""
engine.py — 매매 전략 판단 엔진
기술적 분석 기반 신호 생성:
  - MA 크로스 (단기/장기 이동평균 골든크로스/데드크로스)
  - RSI 과매도/과매수
  - 종합 신호: BUY / SELL / HOLD

모든 계산은 분봉 종가 리스트(최신→과거 순)를 기반으로 합니다.
"""

from __future__ import annotations

from enum import Enum
from dataclasses import dataclass, field
from typing import Optional

from config.settings import settings
from utils.logger import get_logger

log = get_logger("strategy")


class Signal(str, Enum):
    BUY  = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"


@dataclass
class SignalResult:
    code: str
    signal: Signal
    reason: str
    price: int = 0
    rsi: float = 0.0
    ma_short: float = 0.0
    ma_long: float = 0.0


@dataclass
class TickState:
    """종목별 이전 사이클 상태 보관"""
    prev_ma_cross: Optional[str] = None   # "golden" | "dead" | None
    last_signal: Signal = Signal.HOLD


class StrategyEngine:
    """기술적 분석 기반 매매 신호 생성"""

    def __init__(self):
        self._states: dict[str, TickState] = {}

    def evaluate(self, code: str, closes: list[float], current_price: int) -> SignalResult:
        """
        분봉 종가 리스트와 현재가를 받아 매매 신호를 반환합니다.

        Args:
            code: 종목코드
            closes: 분봉 종가 리스트 (최신→과거, 최소 MA_LONG+1 개 필요)
            current_price: 현재가
        Returns:
            SignalResult
        """
        if code not in self._states:
            self._states[code] = TickState()

        state = self._states[code]
        ma_s = settings.MA_SHORT
        ma_l = settings.MA_LONG

        # 데이터 부족 시 HOLD
        if len(closes) < ma_l + 1:
            return SignalResult(
                code=code,
                signal=Signal.HOLD,
                reason=f"데이터 부족({len(closes)}/{ma_l+1})",
                price=current_price,
            )

        # 이동평균 계산 (최신 N개 평균)
        ma_short_now  = _average(closes[:ma_s])
        ma_long_now   = _average(closes[:ma_l])
        ma_short_prev = _average(closes[1:ma_s+1])
        ma_long_prev  = _average(closes[1:ma_l+1])

        # RSI 계산
        rsi = _rsi(closes, settings.RSI_PERIOD)

        # 골든/데드 크로스 판단
        cross_now  = "golden" if ma_short_now  > ma_long_now  else "dead"
        cross_prev = "golden" if ma_short_prev > ma_long_prev else "dead"
        cross_changed = cross_now != cross_prev

        signal = Signal.HOLD
        reason = "신호 없음"

        # ── 매수 조건 ────────────────────────────────
        if cross_changed and cross_now == "golden" and rsi < settings.RSI_OVERBOUGHT:
            signal = Signal.BUY
            reason = f"골든크로스 + RSI={rsi:.1f}"

        elif rsi <= settings.RSI_OVERSOLD and state.last_signal != Signal.BUY:
            signal = Signal.BUY
            reason = f"RSI 과매도({rsi:.1f})"

        # ── 매도 조건 ────────────────────────────────
        elif cross_changed and cross_now == "dead":
            signal = Signal.SELL
            reason = f"데드크로스 + RSI={rsi:.1f}"

        elif rsi >= settings.RSI_OVERBOUGHT and state.last_signal == Signal.BUY:
            signal = Signal.SELL
            reason = f"RSI 과매수({rsi:.1f})"

        state.prev_ma_cross = cross_now
        state.last_signal   = signal

        result = SignalResult(
            code=code,
            signal=signal,
            reason=reason,
            price=current_price,
            rsi=rsi,
            ma_short=round(ma_short_now, 1),
            ma_long=round(ma_long_now, 1),
        )

        if signal != Signal.HOLD:
            log.info(
                "[%s] %s | 이유=%s | 현재가=%d | RSI=%.1f | MA%d=%.1f | MA%d=%.1f",
                code, signal.value, reason, current_price,
                rsi, ma_s, ma_short_now, ma_l, ma_long_now,
            )

        return result

    def reset(self, code: str) -> None:
        """종목 상태 초기화"""
        self._states.pop(code, None)


# ─────────────────────────────────────────────────────────────────
# 수학 유틸리티
# ─────────────────────────────────────────────────────────────────

def _average(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def _rsi(closes: list[float], period: int = 14) -> float:
    """RSI 계산 (closes는 최신→과거 순)"""
    if len(closes) < period + 1:
        return 50.0  # 데이터 부족 시 중립

    # 과거→최신 순으로 변환
    data = list(reversed(closes[: period + 1]))
    gains, losses = [], []
    for i in range(1, len(data)):
        diff = data[i] - data[i - 1]
        gains.append(max(diff, 0))
        losses.append(max(-diff, 0))

    avg_gain = _average(gains)
    avg_loss = _average(losses)

    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - 100 / (1 + rs), 2)

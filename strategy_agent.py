"""
strategy_agent.py — 전략 판단 에이전트

Redis에서 DataAgent가 수집한 시세/거래량 데이터를 읽고,
strategy.yaml의 파라미터를 기반으로 매수 신호를 생성하여
Redis 신호 큐(signal_queue)에 넣습니다.

처리 흐름 (매 사이클 호출):
  1. strategy.yaml 변경 여부 감지 → 자동 hot-reload
  2. 감시 종목 순회:
     a. 이미 보유 중인 종목 → 스킵
     b. 최대 보유 종목 수 초과 → 신규 매수 차단
     c. 현재가 > 전일 고가 × 돌파율 확인 (돌파 조건)
     d. 현재 거래량 ≥ 전일 평균 거래량 × 배수 확인 (거짓 돌파 필터)
     e. MA + RSI 신호 확인
     f. 모든 조건 통과 → 매수 신호 생성 → Redis 큐 push
  3. order_agent가 큐에서 신호를 pop하여 주문 실행

Redis 키:
  signal_queue              → List  (BuySignal JSON, order_agent가 BLPOP)
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import redis
import yaml

from config.settings import settings
from data_agent import DataAgent, _get_redis
from strategy.engine import Signal, StrategyEngine
from utils.logger import get_logger

log = get_logger("strategy_agent")

STRATEGY_YAML = Path(__file__).parent / "strategy.yaml"
SIGNAL_QUEUE_KEY = "signal_queue"


# ─────────────────────────────────────────────────────────────────
# 데이터 클래스
# ─────────────────────────────────────────────────────────────────

@dataclass
class BuySignal:
    """order_agent로 전달되는 매수 신호"""
    code: str
    price: int
    reason: str
    order_amount: int
    timestamp: str = ""

    def to_json(self) -> str:
        d = asdict(self)
        d["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return json.dumps(d, ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str) -> "BuySignal":
        return cls(**json.loads(raw))


# ─────────────────────────────────────────────────────────────────
# StrategyAgent
# ─────────────────────────────────────────────────────────────────

class StrategyAgent:
    """
    전략 판단 에이전트.
    Orchestrator에서 매 사이클(1분)마다 run()을 호출합니다.
    """

    def __init__(self, redis_client: redis.Redis):
        self._redis   = redis_client
        self._engine  = StrategyEngine()
        self._params  = self._load_params()
        self._yaml_mtime: float = STRATEGY_YAML.stat().st_mtime if STRATEGY_YAML.exists() else 0.0
        log.info("StrategyAgent 초기화 완료 — 파라미터 로드됨")

    # ── 공개 API ──────────────────────────────────────────────────

    def run(
        self,
        watch_list: list[str] | None = None,
        held_codes: set[str] | None = None,
    ) -> list[BuySignal]:
        """
        매매 사이클 실행.

        Args:
            watch_list: 감시 종목 리스트.
                        None 또는 빈 리스트이면 strategy.yaml watch_list.codes →
                        settings.WATCH_LIST 순으로 자동 폴백.
            held_codes: 현재 보유 중인 종목 코드 집합 (None이면 빈 집합)

        Returns:
            발행된 BuySignal 목록 (Redis signal_queue에도 push됨)
        """
        self._hot_reload()
        held_codes = held_codes or set()

        # ── 감시 종목 결정 (YAML > settings 폴백) ─────────────────
        if not watch_list:
            yaml_codes = self._params.get("watch_list", {}).get("codes", [])
            watch_list = [str(c) for c in yaml_codes if c] or settings.WATCH_LIST
        if not watch_list:
            log.warning("감시 종목 없음 — watch_list 설정을 확인하세요")
            return []

        params   = self._params
        max_pos   = params["position"]["max_positions"]
        order_amt = params["position"]["order_amount"]

        signals: list[BuySignal] = []

        for code in watch_list:
            try:
                # ── 1. 이미 보유 중 → 스킵 ────────────────────────
                if code in held_codes:
                    log.debug("[%s] 보유 중 → 스킵", code)
                    continue

                # ── 2. 최대 보유 수 초과 → 신규 매수 차단 ──────────
                if len(held_codes) + len(signals) >= max_pos:
                    log.debug("최대 보유 종목 수 초과(%d) → 신규 매수 차단", max_pos)
                    break

                # ── 3. Redis에서 시세 데이터 읽기 ───────────────────
                price        = DataAgent.read_price(code, self._redis)
                cur_vol      = DataAgent.read_volume(code, self._redis)
                prev_high    = DataAgent.read_prev_high(code, self._redis)
                prev_avg_vol = DataAgent.read_prev_avg_vol(code, self._redis)
                closes       = DataAgent.read_minute_closes(code, self._redis)

                if not price:
                    log.debug("[%s] 현재가 없음 → 스킵", code)
                    continue

                # ── 4. 돌파 조건 확인 ────────────────────────────────
                breakout_ok, breakout_reason = self._check_breakout(
                    code, price, prev_high
                )
                if params["filter"]["require_breakout"] and not breakout_ok:
                    continue

                # ── 5. 거래량 필터 (거짓 돌파 차단) ─────────────────
                volume_ok, volume_reason = self._check_volume(
                    code, cur_vol, prev_avg_vol
                )
                if params["filter"]["require_volume"] and not volume_ok:
                    continue

                # ── 6. MA + RSI 기술적 신호 ──────────────────────────
                ma_ok, ma_reason = self._check_ma_rsi(code, closes, price)
                if params["filter"]["require_ma_signal"] and not ma_ok:
                    continue

                # ── 7. 매수 신호 생성 ────────────────────────────────
                reason_parts = [r for r in [breakout_reason, volume_reason, ma_reason] if r]
                reason = " | ".join(reason_parts) if reason_parts else "조건 충족"

                signal = BuySignal(
                    code=code,
                    price=price,
                    reason=reason,
                    order_amount=order_amt,
                )
                signals.append(signal)
                self._push_signal(signal)

                log.info(
                    "✅ [%s] 매수 신호 발행 — 가격=%d | 사유=%s",
                    code, price, reason,
                )

            except Exception as exc:
                log.error("[%s] 전략 판단 중 오류: %s", code, exc)

        return signals

    # ── 조건 판단 내부 메서드 ─────────────────────────────────────

    def _check_breakout(
        self, code: str, price: int, prev_high: int
    ) -> tuple[bool, str]:
        """현재가 > 전일 고가 × 돌파율 초과 여부"""
        if prev_high <= 0:
            return True, ""   # 데이터 없으면 필터 통과

        ratio     = self._params["breakout"]["breakout_ratio"]
        threshold = int(prev_high * ratio)
        ok = price > threshold

        if ok:
            return True, f"돌파({price:,}>{threshold:,})"
        else:
            log.debug(
                "[%s] 돌파 미달 — 현재가=%d 기준=%d(전일고가%d×%.3f)",
                code, price, threshold, prev_high, ratio,
            )
            return False, ""

    def _check_volume(
        self, code: str, cur_vol: int, prev_avg_vol: int
    ) -> tuple[bool, str]:
        """현재 거래량 ≥ 전일 평균 거래량 × 배수 여부"""
        if prev_avg_vol <= 0:
            return True, ""   # 데이터 없으면 필터 통과

        mult      = self._params["breakout"]["volume_multiplier"]
        threshold = int(prev_avg_vol * mult)
        ok = cur_vol >= threshold

        if ok:
            return True, f"거래량확인({cur_vol:,}≥{threshold:,})"
        else:
            log.debug(
                "[%s] 거래량 미달 — 현재=%d 기준=%d(평균%d×%.1f)",
                code, cur_vol, threshold, prev_avg_vol, mult,
            )
            return False, ""

    def _check_ma_rsi(
        self, code: str, closes: list[float], price: int
    ) -> tuple[bool, str]:
        """MA 크로스 + RSI 신호 확인"""
        if not closes:
            return True, ""   # 분봉 데이터 없으면 필터 통과

        result = self._engine.evaluate(code, closes, price)
        if result.signal == Signal.BUY:
            return True, result.reason
        return False, ""

    # ── Redis 신호 발행 ───────────────────────────────────────────

    def _push_signal(self, signal: BuySignal) -> None:
        """Redis 리스트(LPUSH)에 신호 저장 — order_agent가 BRPOP으로 수신"""
        try:
            self._redis.lpush(SIGNAL_QUEUE_KEY, signal.to_json())
            self._redis.expire(SIGNAL_QUEUE_KEY, 3600)   # 1시간 TTL
        except Exception as exc:
            log.error("신호 큐 push 실패 [%s]: %s", signal.code, exc)

    # ── strategy.yaml hot-reload ──────────────────────────────────

    def _hot_reload(self) -> None:
        """파일 변경 시 파라미터 자동 재로드"""
        if not STRATEGY_YAML.exists():
            return
        mtime = STRATEGY_YAML.stat().st_mtime
        if mtime != self._yaml_mtime:
            self._params   = self._load_params()
            self._yaml_mtime = mtime
            log.info("strategy.yaml 변경 감지 → 파라미터 재로드")

    def _load_params(self) -> dict[str, Any]:
        """strategy.yaml 파싱"""
        if not STRATEGY_YAML.exists():
            log.warning("strategy.yaml 없음 — 기본값 사용")
            return _default_params()
        try:
            with open(STRATEGY_YAML, encoding="utf-8") as f:
                data = yaml.safe_load(f)
            log.debug("strategy.yaml 로드 완료: %s", data)
            return data
        except Exception as exc:
            log.error("strategy.yaml 파싱 실패: %s — 기본값 사용", exc)
            return _default_params()


    # ── 리스크 파라미터 공개 프로퍼티 ──────────────────────────────

    @property
    def stop_loss_pct(self) -> float:
        """strategy.yaml risk.stop_loss_pct (기본 -3.0)"""
        return float(self._params.get("risk", {}).get("stop_loss_pct", -3.0))

    @property
    def take_profit_pct(self) -> float:
        """strategy.yaml risk.take_profit_pct (기본 5.0)"""
        return float(self._params.get("risk", {}).get("take_profit_pct", 5.0))

    @property
    def max_daily_loss_pct(self) -> float:
        """strategy.yaml risk.max_daily_loss_pct (기본 -5.0)"""
        return float(self._params.get("risk", {}).get("max_daily_loss_pct", -5.0))

    @property
    def watch_list(self) -> list[str]:
        """strategy.yaml watch_list.codes (없으면 settings 폴백)"""
        codes = self._params.get("watch_list", {}).get("codes", [])
        return [str(c) for c in codes] if codes else settings.WATCH_LIST


# ─────────────────────────────────────────────────────────────────
# 기본 파라미터 (YAML 없을 때 폴백)
# ─────────────────────────────────────────────────────────────────

def _default_params() -> dict:
    return {
        "watch_list": {"codes": []},      # 빈 리스트 → settings.WATCH_LIST 폴백
        "breakout":   {"breakout_ratio": 1.005, "volume_multiplier": 1.5},
        "ma_rsi":     {"ma_short": 5, "ma_long": 20, "rsi_period": 14,
                       "rsi_oversold": 30.0, "rsi_overbought": 70.0},
        "position":   {"max_positions": 5, "order_amount": 500_000},
        "risk":       {"stop_loss_pct": -3.0, "take_profit_pct": 5.0,
                       "max_daily_loss_pct": -5.0},
        "filter":     {"require_breakout": True, "require_volume": True,
                       "require_ma_signal": True},
    }


# ─────────────────────────────────────────────────────────────────
# 단독 실행 테스트
# ─────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    try:
        r = _get_redis()
    except Exception as e:
        print(f"Redis 연결 실패: {e}")
        raise SystemExit(1)

    agent = StrategyAgent(r)

    print("\n[전략 에이전트 테스트]")
    print(f"감시 종목 (YAML): {agent.watch_list}")
    print(f"손절률: {agent.stop_loss_pct}%  익절률: {agent.take_profit_pct}%")
    print(f"일일한도: {agent.max_daily_loss_pct}%")

    # watch_list를 None으로 넘기면 YAML 자동 사용
    sigs = agent.run(watch_list=None, held_codes=set())
    if sigs:
        for s in sigs:
            print(f"  → 매수신호: {s.code} | {s.price:,}원 | {s.reason}")
    else:
        print("  → 발생된 신호 없음 (조건 미충족 또는 Redis 데이터 부족)")

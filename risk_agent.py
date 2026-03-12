"""
risk_agent.py — 리스크 관리 에이전트

역할:
  1. fill_events 큐(order_agent 발행)를 소비해 보유 포지션 동기화
  2. 보유 종목별 현재가 대비 손익률 실시간 계산
  3. 손절 기준 도달 → 즉시 매도 신호 → sell_queue push
  4. 익절 기준 도달 → 즉시 매도 신호 → sell_queue push
  5. 일일 누적 손실 한도 초과 → 전 종목 강제 청산 + order_agent 차단
  6. 비정상 주문 패턴 감지 (단시간 과다 주문) → order_agent 차단
  7. 리스크 이벤트 발생 시 텔레그램 긴급 알림

Redis 키:
  fill_events              → List  (FillEvent JSON, order_agent가 LPUSH)
  positions:{code}         → Hash  {qty, avg_price, entry_time}
  stock:{code}:price       → 현재가 (data_agent가 갱신)
  sell_queue               → List  (SellSignal JSON, order_agent가 RPOP)
  order_agent:blocked      → "1" 이면 order_agent 신규 주문 차단
  risk:daily_start_balance → 당일 시작 잔고 (int)
"""

from __future__ import annotations

import json
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

import redis

from config.settings import settings
from data_agent import DataAgent, _get_redis
from order_agent import SellSignal
from utils.logger import get_logger
import utils.telegram as tg

log = get_logger("risk_agent")

# Redis 키
_KEY_BLOCKED        = "order_agent:blocked"
_KEY_DAILY_BALANCE  = "risk:daily_start_balance"
_KEY_FILL_EVENTS    = "fill_events"

# 비정상 주문 패턴 기준 (N초 안에 M건 이상이면 차단)
_PATTERN_WINDOW_SEC = 60
_PATTERN_MAX_ORDERS = 10


# ─────────────────────────────────────────────────────────────────
# 내부 포지션 상태
# ─────────────────────────────────────────────────────────────────

@dataclass
class _Position:
    code: str
    qty: int
    avg_price: int
    entry_time: str = ""
    # 리스크 처리 완료 플래그 (중복 매도 방지)
    triggered: bool = False


# ─────────────────────────────────────────────────────────────────
# RiskAgent
# ─────────────────────────────────────────────────────────────────

class RiskAgent:
    """
    리스크 관리 에이전트.
    Orchestrator에서 매 사이클마다 run()을 호출합니다.
    """

    def __init__(self, redis_client: redis.Redis, start_balance: int = 0):
        self._redis          = redis_client
        self._positions: dict[str, _Position] = {}
        self._order_times: deque[float] = deque()  # 비정상 패턴 감지용 타임스탬프

        # 당일 시작 잔고 저장 (일일 손실 한도 계산 기준)
        self._start_balance  = start_balance
        if start_balance > 0:
            self._redis.setex(_KEY_DAILY_BALANCE, 86400, str(start_balance))

        log.info(
            "RiskAgent 초기화 — 시작잔고=%s원 손절=%.1f%% 익절=%.1f%% 일손실=%.1f%%",
            f"{start_balance:,}",
            settings.STOP_LOSS_PCT,
            settings.TAKE_PROFIT_PCT,
            settings.MAX_DAILY_LOSS,
        )

    # ── 공개 API ──────────────────────────────────────────────────

    def run(self) -> list[str]:
        """
        매 사이클(1분)마다 호출.
        Returns:
            발행된 리스크 이벤트 사유 목록
        """
        events: list[str] = []

        # 1. fill_events 소비 → 포지션 동기화
        self._consume_fill_events()

        # 2. 차단 상태이면 손절/익절만 허용하고 신규 매수 차단 유지
        if self.is_blocked:
            log.warning("order_agent 차단 상태 — 손절/익절 감시만 수행")

        # 3. 각 보유 종목 손익 점검
        for code, pos in list(self._positions.items()):
            if pos.triggered:
                continue
            try:
                current_price = DataAgent.read_price(code, self._redis)
                if current_price <= 0:
                    continue

                pnl_pct = (current_price - pos.avg_price) / pos.avg_price * 100

                # ── 손절 ──────────────────────────────────────────
                if pnl_pct <= settings.STOP_LOSS_PCT:
                    reason = f"손절 (손익률 {pnl_pct:.2f}% ≤ {settings.STOP_LOSS_PCT}%)"
                    log.warning("[%s] %s", code, reason)
                    self._emit_sell(code, pos.qty, reason)
                    tg.notify_risk(code, code, pnl_pct, "손절 매도")
                    pos.triggered = True
                    events.append(f"STOP_LOSS:{code}:{pnl_pct:.2f}%")

                # ── 익절 ──────────────────────────────────────────
                elif pnl_pct >= settings.TAKE_PROFIT_PCT:
                    reason = f"익절 (손익률 {pnl_pct:.2f}% ≥ {settings.TAKE_PROFIT_PCT}%)"
                    log.info("[%s] %s", code, reason)
                    self._emit_sell(code, pos.qty, reason)
                    tg.notify_risk(code, code, pnl_pct, "익절 매도")
                    pos.triggered = True
                    events.append(f"TAKE_PROFIT:{code}:{pnl_pct:.2f}%")

            except Exception as exc:
                log.error("[%s] 리스크 점검 오류: %s", code, exc)

        # 4. 일일 누적 손실 한도 점검
        daily_event = self._check_daily_loss()
        if daily_event:
            events.append(daily_event)

        return events

    def record_order_attempt(self) -> None:
        """
        order_agent가 주문을 시도할 때마다 호출하여 비정상 패턴을 감지합니다.
        단시간(_PATTERN_WINDOW_SEC초) 내 _PATTERN_MAX_ORDERS건 초과 시 차단.
        """
        now = time.monotonic()
        self._order_times.append(now)

        # 윈도우 바깥 기록 제거
        while self._order_times and now - self._order_times[0] > _PATTERN_WINDOW_SEC:
            self._order_times.popleft()

        if len(self._order_times) > _PATTERN_MAX_ORDERS:
            reason = (
                f"비정상 주문 패턴 감지: "
                f"{_PATTERN_WINDOW_SEC}초 내 {len(self._order_times)}건 주문"
            )
            log.critical(reason)
            self._block_order_agent(reason)

    def reset_daily(self, start_balance: int) -> None:
        """09:00 호출 — 당일 기준 초기화"""
        self._start_balance = start_balance
        self._redis.setex(_KEY_DAILY_BALANCE, 86400, str(start_balance))
        # 포지션 트리거 초기화 (전날 잔여 포지션 대비)
        for pos in self._positions.values():
            pos.triggered = False
        self.unblock_order_agent()
        log.info("RiskAgent 일일 초기화 — 시작잔고=%s원", f"{start_balance:,}")

    @property
    def is_blocked(self) -> bool:
        """order_agent 차단 여부 조회"""
        try:
            return bool(self._redis.get(_KEY_BLOCKED))
        except Exception:
            return False

    def unblock_order_agent(self) -> None:
        """order_agent 차단 해제"""
        try:
            self._redis.delete(_KEY_BLOCKED)
            log.info("order_agent 차단 해제")
        except Exception as exc:
            log.error("차단 해제 실패: %s", exc)

    # ── fill_events 소비 ──────────────────────────────────────────

    def _consume_fill_events(self) -> None:
        """fill_events 큐에서 체결 이벤트를 꺼내 포지션 동기화"""
        while True:
            try:
                raw = self._redis.rpop(_KEY_FILL_EVENTS)
            except Exception as exc:
                log.error("fill_events RPOP 실패: %s", exc)
                break
            if not raw:
                break
            try:
                evt = json.loads(raw)
                code   = evt.get("code", "")
                action = evt.get("action", "")
                qty    = int(evt.get("qty", 0))
                price  = int(evt.get("price", 0))

                if action == "매수":
                    if code in self._positions:
                        pos = self._positions[code]
                        new_qty = pos.qty + qty
                        new_avg = (pos.avg_price * pos.qty + price * qty) // new_qty
                        pos.qty = new_qty
                        pos.avg_price = new_avg
                        pos.triggered = False
                    else:
                        self._positions[code] = _Position(
                            code=code, qty=qty, avg_price=price,
                            entry_time=datetime.now().strftime("%H:%M:%S"),
                        )
                    log.debug("[%s] 포지션 취득 — %d주 @%d", code, qty, price)

                elif action == "매도":
                    if code in self._positions:
                        pos = self._positions[code]
                        pos.qty -= qty
                        if pos.qty <= 0:
                            del self._positions[code]
                    log.debug("[%s] 포지션 감소 — %d주", code, qty)

            except Exception as exc:
                log.error("FillEvent 파싱 실패: %s | raw=%s", exc, raw[:80])

    # ── 일일 손실 한도 ────────────────────────────────────────────

    def _check_daily_loss(self) -> str:
        """
        현재 평가금액 vs 시작 잔고로 일일 손실률 계산.
        한도 초과 시 전 종목 강제 청산 + order_agent 차단.
        """
        if self._start_balance <= 0 or not self._positions:
            return ""
        try:
            # 현재 평가금액 = 보유 종목 평가액 합산
            eval_sum = 0
            for code, pos in self._positions.items():
                cur_price = DataAgent.read_price(code, self._redis)
                if cur_price > 0:
                    eval_sum += cur_price * pos.qty

            if eval_sum <= 0:
                return ""

            pnl_pct = (eval_sum - self._start_balance) / self._start_balance * 100

            if pnl_pct <= settings.MAX_DAILY_LOSS:
                reason = (
                    f"일일 손실 한도 초과 (평가손익 {pnl_pct:.2f}% "
                    f"≤ {settings.MAX_DAILY_LOSS}%)"
                )
                log.critical(reason)
                self._force_liquidate_all(reason)
                self._block_order_agent(reason)
                tg.notify_error(reason, critical=True)
                return f"DAILY_LIMIT:{pnl_pct:.2f}%"

        except Exception as exc:
            log.error("일일 손실 점검 오류: %s", exc)
        return ""

    def _force_liquidate_all(self, reason: str) -> None:
        """전 종목 즉시 매도 신호 발행"""
        positions_snapshot = list(self._positions.items())
        log.critical("전량 강제 청산 시작 — %d개 종목", len(positions_snapshot))
        for code, pos in positions_snapshot:
            if pos.qty > 0:
                self._emit_sell(code, pos.qty, reason)
                pos.triggered = True
        tg.notify_stop(f"전량 강제 청산: {reason}")

    # ── order_agent 차단 ──────────────────────────────────────────

    def _block_order_agent(self, reason: str) -> None:
        """
        Redis에 차단 플래그를 세팅.
        order_agent는 매 주문 전 is_blocked를 확인해야 합니다.
        """
        try:
            self._redis.setex(_KEY_BLOCKED, 86400, "1")
            log.critical("🚫 order_agent 차단 — 사유: %s", reason)
            tg.notify_error(f"🚫 order_agent 차단\n{reason}", critical=True)
        except Exception as exc:
            log.error("차단 플래그 세팅 실패: %s", exc)

    # ── 매도 신호 발행 ────────────────────────────────────────────

    def _emit_sell(self, code: str, qty: int, reason: str) -> None:
        """sell_queue에 매도 신호 push (order_agent가 처리)"""
        sig = SellSignal(
            code=code,
            qty=qty,
            reason=reason,
            order_type="시장가",
        )
        try:
            self._redis.lpush("sell_queue", sig.to_json())
            self._redis.expire("sell_queue", 3600)
            log.info("[%s] 매도 신호 발행 → sell_queue (%d주, %s)", code, qty, reason)
        except Exception as exc:
            log.error("[%s] 매도 신호 push 실패: %s", code, exc)


# ─────────────────────────────────────────────────────────────────
# 단독 실행 테스트
# ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    try:
        r = _get_redis()
    except Exception as e:
        print(f"Redis 연결 실패: {e}")
        raise SystemExit(1)

    agent = RiskAgent(r, start_balance=10_000_000)

    # 테스트 포지션 직접 주입
    agent._positions["005930"] = _Position(
        code="005930", qty=10, avg_price=70_000,
        entry_time="09:05:00",
    )
    r.set("stock:005930:price", "67_900")   # -3% 손절 시나리오

    print("\n[리스크 에이전트 테스트]")
    events = agent.run()
    print(f"  발생 이벤트: {events if events else '없음'}")
    print(f"  차단 상태:   {agent.is_blocked}")

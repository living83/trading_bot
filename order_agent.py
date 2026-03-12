"""
order_agent.py — 주문 실행 에이전트

역할:
  1. Redis signal_queue에서 BuySignal을 꺼내 매수 주문 실행
  2. RiskAgent/Orchestrator가 요청한 매도 주문 실행
  3. 시장가 / 지정가 선택 가능
  4. 미체결 주문 60초 후 자동 취소
  5. 체결 확인 후 보유 포지션 Redis 업데이트
  6. 체결 결과를 fill_events 큐에 push → risk_agent가 구독
  7. 모든 주문 이력 SQLite DB에 저장

Redis 키:
  signal_queue          → List  (BuySignal JSON, strategy_agent가 LPUSH)
  sell_queue            → List  (SellSignal JSON, orchestrator/risk_agent가 LPUSH)
  positions:{code}      → Hash  {qty, avg_price, entry_time}
  fill_events           → List  (FillEvent JSON, risk_agent가 RPOP)
  pending_orders:{ono}  → Hash  {code, action, qty, price, sent_at}

SQLite:
  logs/orders.db
  테이블: orders (주문 이력), positions (보유 종목 스냅샷)
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import redis

from config.settings import settings
from data_agent import _get_redis
from strategy_agent import BuySignal
from utils.logger import get_logger
import utils.telegram as tg

if TYPE_CHECKING:
    from kiwoom import Kiwoom

log = get_logger("order_agent")

DB_PATH = settings.LOG_DIR / "orders.db"

# 주문 타입 (키움 SendOrder 규격)
_ORDER_TYPE = {"매수": 1, "매도": 2}
_HOGA       = {"시장가": "03", "지정가": "00"}

# 미체결 자동취소 대기 시간 (초)
PENDING_TIMEOUT_SEC = 60


# ─────────────────────────────────────────────────────────────────
# 데이터 클래스
# ─────────────────────────────────────────────────────────────────

@dataclass
class SellSignal:
    """risk_agent / orchestrator가 요청하는 매도 신호"""
    code: str
    qty: int
    reason: str
    order_type: Literal["시장가", "지정가"] = "시장가"
    limit_price: int = 0          # 지정가일 때만 사용
    timestamp: str = ""

    def to_json(self) -> str:
        d = asdict(self)
        d["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return json.dumps(d, ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str) -> "SellSignal":
        return cls(**json.loads(raw))


@dataclass
class FillEvent:
    """체결 이벤트 — risk_agent에 전달"""
    code: str
    action: str            # 매수 / 매도
    qty: int
    price: int
    order_no: str
    reason: str
    timestamp: str = ""

    def to_json(self) -> str:
        d = asdict(self)
        d["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return json.dumps(d, ensure_ascii=False)


@dataclass
class _PendingOrder:
    order_no: str
    code: str
    action: str            # 매수 / 매도
    qty: int
    price: int
    sent_at: float         # time.monotonic() 기준
    reason: str = ""


# ─────────────────────────────────────────────────────────────────
# OrderAgent
# ─────────────────────────────────────────────────────────────────

class OrderAgent:
    """
    주문 실행 에이전트.
    Orchestrator에서 매 사이클마다 process() 를 호출하거나,
    별도 스레드에서 run_blocking() 으로 독립 실행 가능합니다.
    """

    def __init__(self, kiwoom: "Kiwoom", redis_client: redis.Redis,
                 on_order_attempt=None):
        self.kw     = kiwoom
        self._redis = redis_client

        # risk_agent.record_order_attempt 콜백 (비정상 패턴 감지용)
        self._on_order_attempt = on_order_attempt

        # 미체결 주문 추적 {order_no: _PendingOrder}
        self._pending: dict[str, _PendingOrder] = {}
        self._lock = threading.Lock()

        # 키움 체결 이벤트 연결
        kiwoom.OnReceiveChejanData.connect(self._on_chejan)

        # DB 초기화
        self._init_db()

        log.info("OrderAgent 초기화 완료 — DB=%s", DB_PATH)

    # ── 공개 API ──────────────────────────────────────────────────

    def process(self) -> None:
        """
        매 사이클(1분)마다 호출.
          1. signal_queue에서 매수 신호 처리
          2. sell_queue에서 매도 신호 처리
          3. 미체결 60초 초과 주문 자동 취소
        """
        self._drain_buy_queue()
        self._drain_sell_queue()
        self._cancel_stale_orders()

    def send_buy(
        self,
        code: str,
        qty: int,
        price: int,
        order_type: str = "시장가",
        reason: str = "",
    ) -> str:
        """
        매수 주문 실행.
        Returns:
            주문번호 (실패 시 빈 문자열)
        """
        _price = 0 if order_type == "시장가" else price
        order_no = self._send_order(
            req_name="주식매수",
            code=code,
            action="매수",
            qty=qty,
            price=_price,
            hoga=_HOGA[order_type],
            reason=reason,
        )
        if order_no:
            log.info("[%s] 매수 주문 — %d주 %s (번호=%s)", code, qty, order_type, order_no)
        return order_no

    def send_sell(
        self,
        code: str,
        qty: int,
        price: int = 0,
        order_type: str = "시장가",
        reason: str = "",
    ) -> str:
        """
        매도 주문 실행.
        Returns:
            주문번호 (실패 시 빈 문자열)
        """
        _price = 0 if order_type == "시장가" else price
        order_no = self._send_order(
            req_name="주식매도",
            code=code,
            action="매도",
            qty=qty,
            price=_price,
            hoga=_HOGA[order_type],
            reason=reason,
        )
        if order_no:
            log.info("[%s] 매도 주문 — %d주 %s (번호=%s)", code, qty, order_type, order_no)
        return order_no

    def push_sell_signal(self, signal: SellSignal) -> None:
        """외부(risk_agent, orchestrator)에서 매도 신호를 sell_queue에 직접 넣기"""
        try:
            self._redis.lpush("sell_queue", signal.to_json())
            self._redis.expire("sell_queue", 3600)
        except Exception as exc:
            log.error("sell_queue push 실패: %s", exc)

    # ── 큐 드레인 ─────────────────────────────────────────────────

    def _drain_buy_queue(self) -> None:
        """signal_queue에서 BuySignal 전부 소비 (차단 상태이면 스킵)"""
        # risk_agent가 세팅한 차단 플래그 확인
        if self._is_blocked():
            log.warning("order_agent 차단 상태 — 신규 매수 큐 비우고 건너뜀")
            self._flush_queue("signal_queue")   # 큐만 비움, 주문 안 함
            return

        while True:
            raw = self._rpop("signal_queue")
            if not raw:
                break
            try:
                sig = BuySignal.from_json(raw)
                qty = sig.order_amount // sig.price if sig.price > 0 else 0
                if qty <= 0:
                    log.warning("[%s] 매수 수량 0 — 건너뜀", sig.code)
                    continue
                order_type = "시장가"   # BuySignal은 기본 시장가
                self.send_buy(sig.code, qty, sig.price, order_type, sig.reason)
            except Exception as exc:
                log.error("BuySignal 처리 실패: %s | raw=%s", exc, raw[:80])

    def _drain_sell_queue(self) -> None:
        """sell_queue에서 SellSignal 전부 소비"""
        while True:
            raw = self._rpop("sell_queue")
            if not raw:
                break
            try:
                sig = SellSignal.from_json(raw)
                self.send_sell(
                    sig.code, sig.qty, sig.limit_price,
                    sig.order_type, sig.reason
                )
            except Exception as exc:
                log.error("SellSignal 처리 실패: %s | raw=%s", exc, raw[:80])

    # ── 미체결 자동 취소 ──────────────────────────────────────────

    def _cancel_stale_orders(self) -> None:
        """PENDING_TIMEOUT_SEC 초과 미체결 주문 자동 취소"""
        now = time.monotonic()
        with self._lock:
            stale = [
                p for p in self._pending.values()
                if now - p.sent_at >= PENDING_TIMEOUT_SEC
            ]
        for p in stale:
            log.warning(
                "[%s] 미체결 %d초 초과 — 자동 취소 (주문번호=%s)",
                p.code, PENDING_TIMEOUT_SEC, p.order_no,
            )
            self._cancel_order(p)

    def _cancel_order(self, p: _PendingOrder) -> None:
        """키움 주문 취소 (SendOrder order_type=3 매수취소 / 4 매도취소)"""
        cancel_type = 3 if p.action == "매수" else 4
        try:
            if settings.DRY_RUN:
                log.info("[DRY_RUN] 취소 — %s %s", p.code, p.order_no)
            else:
                self.kw.SendOrder(
                    "주문취소",
                    "0104",
                    settings.ACCOUNT_NUMBER,
                    cancel_type,
                    p.code,
                    p.qty,
                    0, "03", p.order_no,
                )
            self._db_update_order_status(p.order_no, "취소")
            tg.notify_order(p.code, p.code, f"{p.action}취소", p.qty, p.price,
                            f"미체결 {PENDING_TIMEOUT_SEC}초 초과")
        except Exception as exc:
            log.error("주문 취소 실패 [%s / %s]: %s", p.code, p.order_no, exc)
        finally:
            with self._lock:
                self._pending.pop(p.order_no, None)

    # ── 체결 이벤트 (키움 OnReceiveChejanData) ────────────────────

    def _on_chejan(self, gubun: str, item_cnt: int, fid_list: str) -> None:
        """
        gubun="0": 주문 접수/체결
        gubun="1": 잔고 변경
        """
        if gubun != "0":
            return
        try:
            order_no  = self.kw.dynamicCall("GetChejanData(int)", 9203).strip()
            code      = self.kw.dynamicCall("GetChejanData(int)", 9001).strip().replace("A", "")
            status    = self.kw.dynamicCall("GetChejanData(int)", 913).strip()   # 체결구분
            filled_qty = int(self.kw.dynamicCall("GetChejanData(int)", 911).strip() or "0")
            filled_price = abs(int(self.kw.dynamicCall("GetChejanData(int)", 910).strip() or "0"))

            log.debug("체결 이벤트 — [%s] no=%s status=%s qty=%d price=%d",
                      code, order_no, status, filled_qty, filled_price)

            # 체결 완료(전체 or 부분) 처리
            if filled_qty > 0 and status in ("체결", "전체체결"):
                with self._lock:
                    pending = self._pending.pop(order_no, None)
                action = pending.action if pending else "알수없음"
                reason = pending.reason if pending else ""

                # 포지션 업데이트
                self._update_position(code, action, filled_qty, filled_price)

                # DB 저장
                self._db_update_order_status(order_no, f"체결({filled_qty})")

                # fill_events 큐에 push → risk_agent
                evt = FillEvent(
                    code=code, action=action,
                    qty=filled_qty, price=filled_price,
                    order_no=order_no, reason=reason,
                )
                self._push_fill_event(evt)

                # 텔레그램 알림
                name = self._get_name(code)
                tg.notify_order(code, name, action, filled_qty, filled_price, reason)

        except Exception as exc:
            log.error("체결 이벤트 처리 실패: %s", exc)

    # ── 포지션 관리 (Redis) ───────────────────────────────────────

    def _update_position(self, code: str, action: str, qty: int, price: int) -> None:
        """Redis positions:{code} 해시 업데이트"""
        key = f"positions:{code}"
        try:
            if action == "매수":
                existing = self._redis.hgetall(key)
                if existing:
                    prev_qty  = int(existing.get("qty", 0))
                    prev_avg  = int(existing.get("avg_price", price))
                    new_qty   = prev_qty + qty
                    new_avg   = (prev_avg * prev_qty + price * qty) // new_qty
                else:
                    new_qty, new_avg = qty, price
                self._redis.hset(key, mapping={
                    "qty": new_qty,
                    "avg_price": new_avg,
                    "entry_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                })
                self._redis.expire(key, 86400)   # 당일 유효

            elif action == "매도":
                existing = self._redis.hgetall(key)
                if existing:
                    prev_qty = int(existing.get("qty", 0))
                    new_qty  = max(prev_qty - qty, 0)
                    if new_qty == 0:
                        self._redis.delete(key)
                    else:
                        self._redis.hset(key, "qty", new_qty)
                        self._redis.expire(key, 86400)

            log.debug("[%s] 포지션 업데이트 — action=%s qty=%d", code, action, qty)
        except Exception as exc:
            log.error("포지션 업데이트 실패 [%s]: %s", code, exc)

    # ── fill_events → risk_agent ──────────────────────────────────

    def _push_fill_event(self, evt: FillEvent) -> None:
        try:
            self._redis.lpush("fill_events", evt.to_json())
            self._redis.expire("fill_events", 3600)
        except Exception as exc:
            log.error("fill_events push 실패: %s", exc)

    # ── 키움 주문 공통 ────────────────────────────────────────────

    def _send_order(
        self,
        req_name: str,
        code: str,
        action: str,
        qty: int,
        price: int,
        hoga: str,
        reason: str = "",
    ) -> str:
        """SendOrder 호출 → 주문번호 반환"""
        if qty <= 0:
            return ""

        # 비정상 패턴 감지 콜백 (risk_agent 연동)
        if self._on_order_attempt:
            try:
                self._on_order_attempt()
            except Exception:
                pass

        if settings.DRY_RUN:
            fake_no = f"DRY{int(time.time())}"
            log.info("[DRY_RUN] %s — %s %d주 price=%d (no=%s)", action, code, qty, price, fake_no)
            self._db_insert_order(fake_no, code, action, qty, price, hoga, reason, "DRY_RUN")
            return fake_no

        try:
            ret = self.kw.SendOrder(
                req_name,
                "0105",
                settings.ACCOUNT_NUMBER,
                _ORDER_TYPE[action],
                code, qty, price, hoga, "",
            )
            if ret != 0:
                log.error("%s 주문 실패 ret=%d [%s]", action, ret, code)
                return ""

            # 주문번호는 OnReceiveChejanData에서 수신 — 임시 추적
            tmp_no = f"PEND_{code}_{int(time.monotonic()*1000)}"
            pending = _PendingOrder(
                order_no=tmp_no, code=code, action=action,
                qty=qty, price=price, sent_at=time.monotonic(), reason=reason,
            )
            with self._lock:
                self._pending[tmp_no] = pending

            self._db_insert_order(tmp_no, code, action, qty, price, hoga, reason, "접수")
            return tmp_no

        except Exception as exc:
            log.error("%s 주문 예외 [%s]: %s", action, code, exc)
            return ""

    # ── SQLite DB ─────────────────────────────────────────────────

    def _init_db(self) -> None:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS orders (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    order_no    TEXT,
                    code        TEXT,
                    action      TEXT,
                    qty         INTEGER,
                    price       INTEGER,
                    hoga        TEXT,
                    reason      TEXT,
                    status      TEXT,
                    created_at  TEXT DEFAULT (datetime('now','localtime')),
                    updated_at  TEXT DEFAULT (datetime('now','localtime'))
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS positions (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    code        TEXT,
                    action      TEXT,
                    qty         INTEGER,
                    price       INTEGER,
                    recorded_at TEXT DEFAULT (datetime('now','localtime'))
                )
            """)
            conn.commit()
        log.info("DB 초기화 완료 — %s", DB_PATH)

    def _db_insert_order(
        self,
        order_no: str, code: str, action: str,
        qty: int, price: int, hoga: str, reason: str, status: str,
    ) -> None:
        try:
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    """INSERT INTO orders
                       (order_no, code, action, qty, price, hoga, reason, status)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (order_no, code, action, qty, price, hoga, reason, status),
                )
                conn.commit()
        except Exception as exc:
            log.error("DB insert 실패: %s", exc)

    def _db_update_order_status(self, order_no: str, status: str) -> None:
        try:
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    """UPDATE orders SET status=?, updated_at=datetime('now','localtime')
                       WHERE order_no=?""",
                    (status, order_no),
                )
                conn.commit()
        except Exception as exc:
            log.error("DB update 실패 [%s]: %s", order_no, exc)

    # ── 유틸 ──────────────────────────────────────────────────────

    def _is_blocked(self) -> bool:
        """Redis order_agent:blocked 플래그 확인"""
        try:
            return bool(self._redis.get("order_agent:blocked"))
        except Exception:
            return False

    def _flush_queue(self, queue_key: str) -> None:
        """큐 전체를 주문 없이 비움"""
        try:
            self._redis.delete(queue_key)
        except Exception as exc:
            log.error("큐 flush 실패 [%s]: %s", queue_key, exc)

    def _rpop(self, queue_key: str) -> str | None:
        """Redis RPOP (None-safe)"""
        try:
            return self._redis.rpop(queue_key)
        except Exception as exc:
            log.error("RPOP 실패 [%s]: %s", queue_key, exc)
            return None

    def _get_name(self, code: str) -> str:
        try:
            return self.kw.dynamicCall("GetMasterCodeName(QString)", code).strip()
        except Exception:
            return code

    # ── 블로킹 독립 실행 (선택적) ─────────────────────────────────

    def run_blocking(self, interval_sec: int = 5) -> None:
        """
        OrderAgent를 별도 스레드에서 독립 실행할 때 사용.
        Orchestrator의 process() 대신 이 메서드를 스레드로 띄웁니다.
        """
        log.info("OrderAgent 독립 실행 모드 (interval=%ds)", interval_sec)
        while True:
            try:
                self.process()
            except Exception as exc:
                log.error("OrderAgent 루프 예외: %s", exc)
            time.sleep(interval_sec)

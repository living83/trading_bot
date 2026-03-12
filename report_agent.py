"""
report_agent.py — 리포팅 에이전트

역할:
  1. Redis fill_events, risk_events 큐를 소비해 실시간 텔레그램 알림
  2. 모든 거래·리스크 이벤트를 MySQL에 영구 저장
  3. 장 종료 후 일일 정산 리포트 텔레그램 전송
  4. FastAPI 대시보드 API 제공 (별도 스레드에서 uvicorn 실행)
     GET /positions  — 현재 보유 종목
     GET /trades     — 거래 이력
     GET /summary    — 일별 수익률

MySQL 테이블:
  trades         — 개별 체결 주문 이력
  risk_events    — 손절/익절/일일손실 이벤트 이력
  daily_summary  — 일별 정산 요약

Redis 큐:
  fill_events    — OrderAgent가 push한 체결 이벤트 (공유 소비)
  report_events  — risk_agent 등이 push한 리포트 전용 이벤트
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, date
from typing import Any

import pymysql
import redis
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from config.settings import settings
from data_agent import _get_redis
from utils.logger import get_logger
import utils.telegram as tg

log = get_logger("report_agent")

# ─────────────────────────────────────────────────────────────────
# MySQL 설정
# ─────────────────────────────────────────────────────────────────
_DB_CFG = {
    "host":     os.getenv("MYSQL_HOST", "localhost"),
    "port":     int(os.getenv("MYSQL_PORT", "3306")),
    "user":     os.getenv("MYSQL_USER", "trader"),
    "password": os.getenv("MYSQL_PASSWORD", ""),
    "database": os.getenv("MYSQL_DATABASE", "trading_bot"),
    "charset":  "utf8mb4",
    "autocommit": True,
}


def _get_db() -> pymysql.connections.Connection:
    return pymysql.connect(**_DB_CFG)


# ─────────────────────────────────────────────────────────────────
# FastAPI 앱
# ─────────────────────────────────────────────────────────────────
_app = FastAPI(
    title="Trading Bot Dashboard",
    description="키움증권 자동매매 대시보드 API",
    version="1.0.0",
)
_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# FastAPI 라우터가 ReportAgent 인스턴스를 참조할 수 있도록 전역 저장
_agent_ref: "ReportAgent | None" = None


@_app.get("/positions", summary="현재 보유 종목")
def get_positions():
    """Redis positions:{code} 해시에서 현재 보유 종목 조회"""
    if _agent_ref is None:
        raise HTTPException(503, "ReportAgent 초기화 안 됨")
    return _agent_ref.get_positions()


@_app.get("/trades", summary="거래 이력")
def get_trades(date: str | None = None, code: str | None = None, limit: int = 100):
    """
    MySQL trades 테이블 조회.
    - date: YYYY-MM-DD 형식 (없으면 오늘)
    - code: 종목코드 필터 (없으면 전체)
    - limit: 최대 반환 건수
    """
    if _agent_ref is None:
        raise HTTPException(503, "ReportAgent 초기화 안 됨")
    return _agent_ref.get_trades(date=date, code=code, limit=limit)


@_app.get("/summary", summary="일별 수익률 정산")
def get_summary(days: int = 30):
    """MySQL daily_summary 테이블에서 최근 N일 정산 요약 조회"""
    if _agent_ref is None:
        raise HTTPException(503, "ReportAgent 초기화 안 됨")
    return _agent_ref.get_daily_summary(days=days)


@_app.get("/health", summary="헬스체크")
def health():
    return {"status": "ok", "time": datetime.now().isoformat()}


# ─────────────────────────────────────────────────────────────────
# ReportAgent
# ─────────────────────────────────────────────────────────────────

class ReportAgent:
    """
    리포팅 에이전트.
    Orchestrator에서 매 사이클마다 process()를 호출합니다.
    FastAPI 서버는 __init__에서 백그라운드 스레드로 자동 시작됩니다.
    """

    API_HOST = os.getenv("REPORT_API_HOST", "0.0.0.0")
    API_PORT = int(os.getenv("REPORT_API_PORT", "8000"))

    def __init__(self, redis_client: redis.Redis):
        global _agent_ref
        self._redis = redis_client
        _agent_ref  = self

        # MySQL 스키마 초기화
        self._init_db()

        # FastAPI 백그라운드 스레드
        self._start_api_server()

        log.info(
            "ReportAgent 초기화 완료 — API: http://%s:%d",
            self.API_HOST, self.API_PORT,
        )

    # ── 공개 API ──────────────────────────────────────────────────

    def process(self) -> None:
        """매 사이클(1분)마다 호출: fill_events / report_events 소비"""
        self._consume_fill_events()
        self._consume_report_events()

    def send_daily_report(self, report: dict) -> None:
        """
        장 종료 후 Orchestrator/DailySettlement에서 호출.
        일일 정산 결과를 MySQL 저장 + 텔레그램 발송합니다.
        """
        self._db_insert_daily_summary(report)
        tg.notify_daily_report(report)
        log.info("일일 정산 리포트 발송 완료: %s", report.get("date"))

    # ── FastAPI 응답 메서드 ───────────────────────────────────────

    def get_positions(self) -> list[dict]:
        """Redis positions:* 해시 스캔"""
        results = []
        try:
            for key in self._redis.scan_iter("positions:*"):
                data = self._redis.hgetall(key)
                code = key.split(":")[-1]
                results.append({
                    "code":        code,
                    "qty":         int(data.get("qty", 0)),
                    "avg_price":   int(data.get("avg_price", 0)),
                    "entry_time":  data.get("entry_time", ""),
                    "current_price": int(
                        self._redis.get(f"stock:{code}:price") or 0
                    ),
                })
        except Exception as exc:
            log.error("positions 조회 실패: %s", exc)
        return results

    def get_trades(
        self,
        date: str | None = None,
        code: str | None = None,
        limit: int = 100,
    ) -> list[dict]:
        """MySQL trades 테이블 조회"""
        today = date or datetime.now().strftime("%Y-%m-%d")
        sql = "SELECT * FROM trades WHERE trade_date = %s"
        params: list[Any] = [today]
        if code:
            sql += " AND code = %s"
            params.append(code)
        sql += " ORDER BY created_at DESC LIMIT %s"
        params.append(limit)
        return self._query(sql, params)

    def get_daily_summary(self, days: int = 30) -> list[dict]:
        """MySQL daily_summary 조회 (최근 N일)"""
        sql = """
            SELECT * FROM daily_summary
            ORDER BY summary_date DESC
            LIMIT %s
        """
        return self._query(sql, [days])

    # ── Redis 이벤트 소비 ─────────────────────────────────────────

    def _consume_fill_events(self) -> None:
        """fill_events에서 체결 이벤트 소비 → MySQL + 텔레그램"""
        while True:
            raw = self._rpop("fill_events_report")   # 전용 보고용 복사본
            if not raw:
                break
            try:
                evt = json.loads(raw)
                self._db_insert_trade(evt)
                # 텔레그램은 order_agent에서 즉시 발송하므로 여기서는 DB 저장만
                log.debug("fill_event DB 저장 — %s", evt.get("code"))
            except Exception as exc:
                log.error("fill_event 처리 실패: %s", exc)

    def _consume_report_events(self) -> None:
        """report_events 큐에서 리스크 이벤트 소비 → MySQL + 텔레그램"""
        while True:
            raw = self._rpop("report_events")
            if not raw:
                break
            try:
                evt = json.loads(raw)
                evt_type = evt.get("type", "")

                # 리스크 이벤트 DB 저장
                if evt_type in ("STOP_LOSS", "TAKE_PROFIT", "DAILY_LIMIT", "PATTERN_BLOCK"):
                    self._db_insert_risk_event(evt)
                    # 긴급 텔레그램 알림
                    critical = evt_type in ("DAILY_LIMIT", "PATTERN_BLOCK")
                    tg.notify_error(
                        f"[{evt_type}] {evt.get('code','ALL')} — {evt.get('reason','')}",
                        critical=critical,
                    )
                    log.info("리스크 이벤트 처리 — type=%s", evt_type)
            except Exception as exc:
                log.error("report_event 처리 실패: %s", exc)

    # ── MySQL CRUD ────────────────────────────────────────────────

    def _init_db(self) -> None:
        """MySQL 테이블 생성 (없으면)"""
        try:
            with _get_db() as conn:
                with conn.cursor() as cur:
                    # trades
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS trades (
                            id          BIGINT AUTO_INCREMENT PRIMARY KEY,
                            trade_date  DATE NOT NULL,
                            code        VARCHAR(10) NOT NULL,
                            name        VARCHAR(50),
                            action      VARCHAR(10) NOT NULL,   -- 매수/매도
                            qty         INT NOT NULL,
                            price       INT NOT NULL,
                            amount      BIGINT NOT NULL,
                            order_no    VARCHAR(30),
                            reason      VARCHAR(200),
                            created_at  DATETIME DEFAULT NOW(),
                            INDEX idx_date (trade_date),
                            INDEX idx_code (code)
                        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """)

                    # risk_events
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS risk_events (
                            id          BIGINT AUTO_INCREMENT PRIMARY KEY,
                            event_date  DATE NOT NULL,
                            event_type  VARCHAR(30) NOT NULL,
                            code        VARCHAR(10),
                            pnl_pct     DECIMAL(8,2),
                            reason      VARCHAR(200),
                            created_at  DATETIME DEFAULT NOW(),
                            INDEX idx_date (event_date)
                        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """)

                    # daily_summary
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS daily_summary (
                            id           BIGINT AUTO_INCREMENT PRIMARY KEY,
                            summary_date DATE NOT NULL UNIQUE,
                            total_pnl    BIGINT NOT NULL DEFAULT 0,
                            pnl_pct      DECIMAL(8,2) NOT NULL DEFAULT 0,
                            trade_count  INT NOT NULL DEFAULT 0,
                            balance      BIGINT NOT NULL DEFAULT 0,
                            buy_total    BIGINT NOT NULL DEFAULT 0,
                            sell_total   BIGINT NOT NULL DEFAULT 0,
                            created_at   DATETIME DEFAULT NOW(),
                            INDEX idx_date (summary_date)
                        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """)
            log.info("MySQL DB 초기화 완료")
        except Exception as exc:
            log.error("MySQL 초기화 실패 — 리포팅 DB 없이 동작: %s", exc)

    def _db_insert_trade(self, evt: dict) -> None:
        sql = """
            INSERT INTO trades
              (trade_date, code, name, action, qty, price, amount, order_no, reason)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        qty   = int(evt.get("qty", 0))
        price = int(evt.get("price", 0))
        self._execute(sql, [
            datetime.now().strftime("%Y-%m-%d"),
            evt.get("code", ""),
            evt.get("name", evt.get("code", "")),
            evt.get("action", ""),
            qty, price, qty * price,
            evt.get("order_no", ""),
            evt.get("reason", ""),
        ])

    def _db_insert_risk_event(self, evt: dict) -> None:
        sql = """
            INSERT INTO risk_events (event_date, event_type, code, pnl_pct, reason)
            VALUES (%s, %s, %s, %s, %s)
        """
        self._execute(sql, [
            datetime.now().strftime("%Y-%m-%d"),
            evt.get("type", ""),
            evt.get("code", ""),
            evt.get("pnl_pct", 0.0),
            evt.get("reason", ""),
        ])

    def _db_insert_daily_summary(self, report: dict) -> None:
        sql = """
            INSERT INTO daily_summary
              (summary_date, total_pnl, pnl_pct, trade_count, balance, buy_total, sell_total)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
              total_pnl=VALUES(total_pnl), pnl_pct=VALUES(pnl_pct),
              trade_count=VALUES(trade_count), balance=VALUES(balance),
              buy_total=VALUES(buy_total), sell_total=VALUES(sell_total)
        """
        self._execute(sql, [
            report.get("date", datetime.now().strftime("%Y-%m-%d")),
            report.get("total_pnl", 0),
            report.get("pnl_pct", 0.0),
            report.get("trade_count", 0),
            report.get("balance", 0),
            report.get("buy_total", 0),
            report.get("sell_total", 0),
        ])

    def _execute(self, sql: str, params: list) -> None:
        try:
            with _get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute(sql, params)
        except Exception as exc:
            log.error("MySQL 실행 실패: %s | SQL=%s", exc, sql[:60])

    def _query(self, sql: str, params: list) -> list[dict]:
        try:
            with _get_db() as conn:
                with conn.cursor(pymysql.cursors.DictCursor) as cur:
                    cur.execute(sql, params)
                    return cur.fetchall()
        except Exception as exc:
            log.error("MySQL 조회 실패: %s", exc)
            return []

    # ── Redis 유틸 ────────────────────────────────────────────────

    def _rpop(self, key: str) -> str | None:
        try:
            return self._redis.rpop(key)
        except Exception:
            return None

    # ── FastAPI 서버 (백그라운드 스레드) ──────────────────────────

    def _start_api_server(self) -> None:
        """uvicorn을 daemon 스레드로 실행"""
        config = uvicorn.Config(
            app=_app,
            host=self.API_HOST,
            port=self.API_PORT,
            log_level="warning",
            loop="asyncio",
        )
        server = uvicorn.Server(config)

        def _run():
            import asyncio
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(server.serve())

        t = threading.Thread(target=_run, daemon=True, name="ReportAPI")
        t.start()
        log.info(
            "FastAPI 서버 시작 — http://%s:%d  (docs: /docs)",
            self.API_HOST, self.API_PORT,
        )


# ─────────────────────────────────────────────────────────────────
# orchestrator.py 연동 헬퍼: fill_event를 report_events_report 큐에도 복사
# ─────────────────────────────────────────────────────────────────

def mirror_fill_event(redis_client: redis.Redis, fill_event_json: str) -> None:
    """
    order_agent의 _push_fill_event에서 호출하거나,
    orchestrator 사이클에서 fill_events를 소비 후 재발행할 때 사용.
    ReportAgent 전용 큐(fill_events_report)에 복사합니다.
    """
    try:
        redis_client.lpush("fill_events_report", fill_event_json)
        redis_client.expire("fill_events_report", 3600)
    except Exception as exc:
        log.warning("fill_events_report mirror 실패: %s", exc)


def push_report_event(redis_client: redis.Redis, event: dict) -> None:
    """
    risk_agent 등에서 리스크 이벤트를 ReportAgent에 알리기 위한 헬퍼.
    예: push_report_event(r, {"type":"STOP_LOSS","code":"005930","pnl_pct":-3.5,"reason":"..."})
    """
    try:
        redis_client.lpush("report_events", json.dumps(event, ensure_ascii=False))
        redis_client.expire("report_events", 3600)
    except Exception as exc:
        log.warning("report_events push 실패: %s", exc)


# ─────────────────────────────────────────────────────────────────
# 단독 실행 테스트
# ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    try:
        r = _get_redis()
    except Exception as e:
        print(f"Redis 연결 실패: {e}")
        raise SystemExit(1)

    agent = ReportAgent(r)

    print(f"\n✅ ReportAgent 실행 중")
    print(f"   API: http://localhost:{agent.API_PORT}/docs")
    print(f"   엔드포인트:")
    print(f"     GET /positions")
    print(f"     GET /trades")
    print(f"     GET /summary")
    print("\nCtrl+C로 종료")

    import time
    try:
        while True:
            agent.process()
            time.sleep(5)
    except KeyboardInterrupt:
        print("종료")

"""
orchestrator.py — 자동매매 총괄 컨트롤러
키움증권 API(PyQt5 기반) 자동매매 시스템의 메인 진입점입니다.

실행 흐름:
  08:50  pre_market()   — 장전 데이터 수집 (DataAgent)
  09:00  market_open()  — 자동매매 ON, 리스크 초기화
  매분   trading_cycle() — 시세수집 → 전략판단 → 주문 → 리스크감시
  15:30  market_close() — 전량 청산 + 일일 정산
  예외   safe_stop()    — 즉시 중지 + 텔레그램 알림

실행:
  python orchestrator.py
"""

from __future__ import annotations

import signal
import sys
import time
import traceback
from datetime import datetime

import schedule
from PyQt5.QtWidgets import QApplication
from PyQt5.QtCore import QTimer

from config.settings import settings
from data_agent import DataAgent
from kiwoom import Kiwoom
from order_agent import OrderAgent, SellSignal
from report_agent import ReportAgent
from risk_agent import RiskAgent
from settlement.daily import DailySettlement
from strategy.engine import Signal, StrategyEngine
from strategy_agent import StrategyAgent
from utils.logger import get_logger
import utils.telegram as tg

log = get_logger("orchestrator")


class Orchestrator:
    """자동매매 총괄 컨트롤러"""

    def __init__(self, app: QApplication, kiwoom: Kiwoom):
        self.app      = app
        self.kw       = kiwoom
        self.running  = False

        # ── 에이전트 초기화 ───────────────────────────────────────
        self.data_agent  = DataAgent(kiwoom)          # Step1: 시세 수집 → Redis
        self._redis      = self.data_agent.get_redis()

        # Step2: 전략 판단 (매수 신호 → signal_queue)
        self.strategy_agent = StrategyAgent(self._redis) if self._redis else None
        # Step2-B: 매도 신호 (StrategyEngine 직접)
        self._sell_engine = StrategyEngine()

        # Step3: 리스크 감시 (fill_events → 손절/익절/차단)
        self.risk_agent  = RiskAgent(self._redis) if self._redis else None

        # Step4: 주문 실행 (signal_queue/sell_queue → 키움 주문)
        self.order_agent = OrderAgent(
            kiwoom, self._redis,
            on_order_attempt=self.risk_agent.record_order_attempt if self.risk_agent else None,
        ) if self._redis else None

        # Step5: 리포팅 (MySQL + FastAPI + 텔레그램)
        self.report_agent = ReportAgent(self._redis) if self._redis else None

        # 일일 정산
        self.settlement  = DailySettlement()

        # 보유 종목 캐시
        self._holdings: list[dict] = []

        log.info("Orchestrator 초기화 완료 — %r", settings)

    # ─────────────────────────────────────────────────────────────
    # 스케줄 이벤트
    # ─────────────────────────────────────────────────────────────

    def pre_market(self) -> None:
        """08:50 — 장전 데이터 수집"""
        log.info("=" * 60)
        log.info("▶ [08:50] 장전 데이터 수집 시작")
        log.info("=" * 60)
        try:
            self.data_agent.pre_market_load(settings.WATCH_LIST)
            log.info("▶ 장전 데이터 수집 완료")
        except Exception as exc:
            self._handle_error(exc, "장전 데이터 수집 실패")

    def market_open(self) -> None:
        """09:00 — 자동매매 시작"""
        log.info("=" * 60)
        log.info("▶ [09:00] 장 시작 — 자동매매 ON")
        log.info("=" * 60)
        try:
            balance_info = self._get_balance_via_kiwoom()
            start_cash   = balance_info.get("cash", 0)

            # 리스크/정산 일일 초기화
            if self.risk_agent:
                self.risk_agent.reset_daily(start_cash)
            self.settlement.set_start_balance(start_cash)

            self.running = True
            mode = "모의(DRY_RUN)" if settings.DRY_RUN else "실전"
            tg.notify_start(mode)
            log.info("자동매매 활성화 — 모드=%s 감시종목=%s", mode, settings.WATCH_LIST)
        except Exception as exc:
            self._handle_error(exc, "장 시작 처리 실패")

    def trading_cycle(self) -> None:
        """09:00~15:30 매분 실행 — 핵심 매매 사이클"""
        if not self.running:
            return
        if self.risk.is_halted:
            log.warning("거래 중지 상태 — 사이클 건너뜀")
            return

        cycle_start = datetime.now().strftime("%H:%M:%S")
        log.info("── 매매 사이클 시작 [%s] ──", cycle_start)

        try:
            # ── Step 1: 시세 수집 (DataAgent → Redis) ────────────
            self.data_agent.refresh(settings.WATCH_LIST)

            # ── Step 2: 잔고 조회 ─────────────────────────────────
            balance_info    = self._get_balance_via_kiwoom()
            self._holdings  = balance_info.get("holdings", [])
            held_codes      = {h["code"] for h in self._holdings}

            # ── Step 3: 리스크 감시 (RiskAgent) ──────────────────
            if self.risk_agent:
                risk_events = self.risk_agent.run()
                if risk_events:
                    log.warning("리스크 이벤트 발생: %s", risk_events)
                # 일일 한도 초과로 전량 차단된 경우 사이클 중단
                if self.risk_agent.is_blocked:
                    self.safe_stop("일일 최대 손실 한도 초과 — 거래 차단")
                    return

            # ── Step 4-A: 매수 전략 판단 (StrategyAgent) ─────────
            if self.strategy_agent:
                self.strategy_agent.run(
                    watch_list=settings.WATCH_LIST,
                    held_codes=held_codes,
                )
                # 신호는 signal_queue에 push됨 → OrderAgent가 처리

            # ── Step 4-B: 매도 전략 판단 (StrategyEngine) ────────
            for h in self._holdings:
                code = h["code"]
                try:
                    price  = DataAgent.read_price(code, self._redis) if self._redis else h["current_price"]
                    closes = DataAgent.read_minute_closes(code, self._redis) if self._redis else []
                    result = self._sell_engine.evaluate(code, closes, price)
                    if result.signal == Signal.SELL:
                        sig = SellSignal(
                            code=code, qty=h["qty"],
                            reason=result.reason, order_type="시장가",
                        )
                        if self.order_agent:
                            self.order_agent.push_sell_signal(sig)
                        self.settlement.record_trade(
                            code, h["name"], "매도",
                            h["qty"], price, result.reason,
                        )
                except Exception as exc:
                    log.error("[%s] 매도 판단 중 오류: %s", code, exc)

            # ── Step 5: 주문 처리 (OrderAgent) ───────────────────
            if self.order_agent:
                self.order_agent.process()

            # ── Step 6: 리포팅 (ReportAgent) ──────────────────
            if self.report_agent:
                self.report_agent.process()

            log.info("── 매매 사이클 완료 [%s] ──", cycle_start)

        except Exception as exc:
            self._handle_error(exc, "trading_cycle 예외")

    def market_close(self) -> None:
        """15:30 — 장 종료: 전량 청산 + 일일 정산"""
        log.info("=" * 60)
        log.info("▶ [15:30] 장 마감 — 전량 청산 시작")
        log.info("=" * 60)
        self.running = False

        try:
            # 전량 청산 → sell_queue에 SellSignal push
            balance_info = self._get_balance_via_kiwoom()
            holdings     = balance_info.get("holdings", [])
            if holdings and self.order_agent:
                for h in holdings:
                    sig = SellSignal(
                        code=h["code"], qty=h["qty"],
                        reason="장 마감 청산", order_type="시장가",
                    )
                    self.order_agent.push_sell_signal(sig)
                self.order_agent.process()   # 즉시 처리
                log.info("전량 청산 신호 발행 완료 — %d개 종목", len(holdings))

            # 청산 완료 대기 후 잔고로 정산
            time.sleep(3)
            final_balance = self._get_balance_via_kiwoom()
            report = self.settlement.run(final_balance)

            # ReportAgent로 일일 리포트 발송 + MySQL 저장
            if self.report_agent:
                self.report_agent.send_daily_report(report)

            log.info("▶ 일일 정산 완료")
        except Exception as exc:
            self._handle_error(exc, "장 마감 처리 실패", critical=False)
        finally:
            # 당일 스케줄 종료
            self._stop_scheduler()

    def safe_stop(self, reason: str) -> None:
        """예외 / 긴급 상황 시 즉시 자동매매 중지"""
        log.critical("🛑 자동매매 긴급 중지: %s", reason)
        self.running = False
        tg.notify_stop(reason)

    # ─────────────────────────────────────────────────────────────
    # 내부 유틸
    # ─────────────────────────────────────────────────────────────


    def _get_balance_via_kiwoom(self) -> dict:
        """opw00018 계좌 잔고 조회 (DataCollector 로직 인라인)"""
        from data.collector import DataCollector
        collector = DataCollector(self.kw)
        return collector.get_balance()

    def _get_name(self, code: str) -> str:
        """종목명 조회 (GetMasterCodeName)"""
        try:
            return self.kw.dynamicCall("GetMasterCodeName(QString)", code).strip()
        except Exception:
            return code

    def _handle_error(self, exc: Exception, context: str, critical: bool = True) -> None:
        """에러 처리 공통 함수"""
        tb = traceback.format_exc()
        log.error("%s\n%s", context, tb)
        tg.notify_error(f"{context}: {exc}", critical=critical)
        if critical:
            self.safe_stop(f"예외 발생 — {context}")

    def _stop_scheduler(self) -> None:
        """스케줄러 및 QTimer 종료"""
        schedule.clear()
        log.info("스케줄러 종료 완료")


# ─────────────────────────────────────────────────────────────────
# 메인 진입점
# ─────────────────────────────────────────────────────────────────

def _setup_schedule(orch: Orchestrator) -> None:
    """dayly 스케줄 등록"""
    schedule.every().day.at(settings.PRE_MARKET_TIME).do(orch.pre_market)
    schedule.every().day.at(settings.MARKET_OPEN_TIME).do(orch.market_open)
    schedule.every(settings.CYCLE_INTERVAL_SEC).seconds.do(orch.trading_cycle)
    schedule.every().day.at(settings.MARKET_CLOSE_TIME).do(orch.market_close)
    log.info(
        "스케줄 등록 완료 — 장전=%s 장시작=%s 사이클=%d초 장마감=%s",
        settings.PRE_MARKET_TIME,
        settings.MARKET_OPEN_TIME,
        settings.CYCLE_INTERVAL_SEC,
        settings.MARKET_CLOSE_TIME,
    )


def _run_schedule_via_qtimer(app: QApplication) -> None:
    """QTimer로 schedule.run_pending()을 매초 실행 (PyQt5 이벤트 루프 병행)"""
    timer = QTimer()
    timer.timeout.connect(schedule.run_pending)
    timer.start(1000)   # 1초마다 스케줄 체크
    app.exec_()


def main() -> None:
    log.info("=" * 60)
    log.info(" 키움증권 자동매매 시스템 시작")
    log.info(" 시각: %s", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    log.info(" 모드: %s", "DRY_RUN(모의)" if settings.DRY_RUN else "실전")
    log.info("=" * 60)

    app = QApplication.instance() or QApplication(sys.argv)

    # 키움 API 로그인
    kw = Kiwoom()
    if not kw.login():
        log.critical("로그인 실패 — 종료")
        sys.exit(1)

    log.info("로그인 성공 — 계좌: %s", settings.ACCOUNT_NUMBER[:4] + "****")

    orch = Orchestrator(app, kw)

    # SIGINT(Ctrl+C) 처리
    def _sigint_handler(sig, frame):
        log.info("Ctrl+C 감지 — 안전 종료 중...")
        orch.safe_stop("사용자 중단(Ctrl+C)")
        app.quit()

    signal.signal(signal.SIGINT, _sigint_handler)

    # 스케줄 등록 + 실행
    _setup_schedule(orch)

    # ★ 개발/테스트 시 즉시 실행이 필요하면 아래 주석 해제
    # orch.pre_market()
    # orch.market_open()

    log.info("스케줄러 대기 중... (Ctrl+C로 종료)")
    _run_schedule_via_qtimer(app)


if __name__ == "__main__":
    main()

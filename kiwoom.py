"""
kiwoom.py — 키움 Open API+ 래퍼 (PyQt5 기반)
실제 키움 COM 객체(QAxWidget)를 래핑하여
동기적 이벤트 대기를 제공합니다.

키움 Open API+ 설치 필수:
  https://www1.kiwoom.com/nkw.templateFrameSet.do?m=m1408000000

이 파일은 반드시 32-bit Python 환경에서 실행해야 합니다.
(키움 API가 32-bit COM만 지원)
"""

from __future__ import annotations

import sys
from PyQt5.QtWidgets import QApplication
from PyQt5.QAxContainer import QAxWidget
from PyQt5.QtCore import QEventLoop

from utils.logger import get_logger

log = get_logger("kiwoom")


class Kiwoom(QAxWidget):
    """
    키움 Open API+ COM 객체 래퍼.
    CommRqData 후 OnReceiveTRData 이벤트까지 블로킹 대기합니다.
    """

    def __init__(self):
        super().__init__()
        self.setControl("KHOPENAPI.KHOpenAPICtrl.1")
        self._event_loop: QEventLoop | None = None

        # 이벤트 연결
        self.OnEventConnect.connect(self._on_login)
        self.OnReceiveTRData.connect(self._on_tr_data)
        self.OnReceiveChejanData.connect(self._on_chejan)
        self.OnReceiveMsg.connect(self._on_msg)

        # 데이터 버퍼
        self._tr_rqname: str = ""
        self._tr_data: dict = {}

    # ─────────────────────────────────────────
    # 로그인
    # ─────────────────────────────────────────

    def login(self) -> bool:
        """로그인 요청 (CommConnect) + 완료 대기"""
        log.info("키움 API 로그인 요청...")
        self._event_loop = QEventLoop()
        self.dynamicCall("CommConnect()")
        self._event_loop.exec_()
        return True

    def _on_login(self, err_code: int) -> None:
        log.info("로그인 이벤트 수신 — err_code=%d", err_code)
        if err_code == 0:
            log.info("✅ 로그인 성공")
        else:
            log.error("❌ 로그인 실패 — err=%d", err_code)
        if self._event_loop:
            self._event_loop.exit()

    # ─────────────────────────────────────────
    # TR 요청 공통
    # ─────────────────────────────────────────

    def waitfor_event(self, timeout: int = 5) -> None:
        """TR 이벤트 수신까지 이벤트 루프 실행"""
        self._event_loop = QEventLoop()
        # QTimer로 타임아웃 처리
        from PyQt5.QtCore import QTimer
        timer = QTimer()
        timer.setSingleShot(True)
        timer.timeout.connect(self._event_loop.quit)
        timer.start(timeout * 1000)
        self._event_loop.exec_()
        timer.stop()

    def _on_tr_data(
        self,
        screen_no: str,
        rqname: str,
        trcode: str,
        record_name: str,
        prev_next: str,
        data_len: int,
        err_code: str,
        msg: str,
        spl_msg: str,
    ) -> None:
        log.debug("TR 수신 — rqname=%s trcode=%s", rqname, trcode)
        if self._event_loop:
            self._event_loop.exit()

    def _on_chejan(self, gubun: str, item_cnt: int, fid_list: str) -> None:
        """체결/잔고 이벤트 (주문 후 체결 확인)"""
        log.debug("체결 이벤트 — gubun=%s", gubun)

    def _on_msg(self, screen_no: str, rqname: str, trcode: str, msg: str) -> None:
        log.debug("API 메시지 — [%s] %s", rqname, msg)

    # ─────────────────────────────────────────
    # API 호출 단축 메서드
    # ─────────────────────────────────────────

    def SetInputValue(self, id: str, value: str) -> None:
        self.dynamicCall("SetInputValue(QString, QString)", id, value)

    def CommRqData(self, rqname: str, trcode: str, prev_next: int, screen_no: str) -> int:
        return self.dynamicCall(
            "CommRqData(QString, QString, int, QString)",
            rqname, trcode, prev_next, screen_no,
        )

    def GetCommData(self, trcode: str, rqname: str, index: int, item: str) -> str:
        return self.dynamicCall(
            "GetCommData(QString, QString, int, QString)",
            trcode, rqname, index, item,
        )

    def GetRepeatCnt(self, trcode: str, rqname: str) -> int:
        return self.dynamicCall(
            "GetRepeatCnt(QString, QString)",
            trcode, rqname,
        )

    def SendOrder(
        self,
        rqname: str,
        screen_no: str,
        acc_no: str,
        order_type: int,
        code: str,
        qty: int,
        price: int,
        hoga_gb: str,
        org_order_no: str,
    ) -> int:
        return self.dynamicCall(
            "SendOrder(QString, QString, QString, int, QString, int, int, QString, QString)",
            rqname, screen_no, acc_no, order_type,
            code, qty, price, hoga_gb, org_order_no,
        )

    def GetLoginInfo(self, tag: str) -> str:
        return self.dynamicCall("GetLoginInfo(QString)", tag)

    def is_connected(self) -> bool:
        state = self.dynamicCall("GetConnectState()")
        return state == 1


def create_app() -> tuple[QApplication, Kiwoom]:
    """QApplication + Kiwoom 인스턴스를 생성합니다."""
    app = QApplication.instance() or QApplication(sys.argv)
    kw = Kiwoom()
    return app, kw

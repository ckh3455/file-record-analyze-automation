# -*- coding: utf-8 -*-
"""월별 탭(서울/전국) 읽기·정리와 '일괄거래' 장부 기록. 시트에 접근하는 부분."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from typing import Callable, Dict, List, Optional

import gspread

import bulk_trades as bt

# 예전 전국 탭의 가나다순 배열(합계가 마지막)
ALPHA_ORDER = [
    "강원특별자치도", "경기도", "경상남도", "경상북도", "광주광역시", "대구광역시", "대전광역시",
    "부산광역시", "서울특별시", "세종특별자치시", "울산광역시", "인천광역시", "전라남도",
    "전북특별자치도", "제주특별자치도", "충청남도", "충청북도", "총합계",
]
# 새 순서지만 예전 명칭(광주·전남 분리)
OLD_NAME_ORDER = [
    "전국", "서울특별시", "부산광역시", "대구광역시", "인천광역시", "광주광역시",
    "대전광역시", "울산광역시", "세종특별자치시", "경기도", "강원도",
    "충청북도", "충청남도", "전북특별자치도", "전라남도",
    "경상북도", "경상남도", "제주특별자치도",
]
_KNOWN_NATION = set(ALPHA_ORDER) | set(OLD_NAME_ORDER) | set(bt.NATION_REGIONS) | {"전라북도", "합계"}


def a1_col(n: int) -> str:
    s = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _num(v) -> Optional[float]:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).replace(",", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


def _canon(name: str) -> str:
    n = bt.normalize_province(name)
    return "전국" if n in bt.NATION_TOTAL_NAMES else n


# ---------------------------------------------------------------- 탭 찾기
def find_month_tab(sh: gspread.Spreadsheet, level: str, year: int, month: int) -> Optional[gspread.Worksheet]:
    """'서울 26년 10월', '서울 2026년 10월'. 연도 없는 탭('서울 10월', '01.서울 5월')은 2023년 것으로만 쓴다."""
    def squash(t: str) -> str:
        return re.sub(r"\s+", "", t)

    titles = {squash(ws.title): ws for ws in sh.worksheets()}
    for cand in (f"{level}{year % 100}년{month}월", f"{level}{year}년{month}월"):
        if cand in titles:
            return titles[cand]
    if year == 2023:
        pat = re.compile(rf"^(\d+\.)?{level}{month}월$")
        for t, ws in titles.items():
            if pat.match(t):
                return ws
    return None


# ---------------------------------------------------------------- 탭 읽기
@dataclass
class TabData:
    ws: gspread.Worksheet
    level: str
    header: List[str]                 # B열부터의 지역명(새 명칭)
    dates: List[Optional[date]]       # 2행부터
    cols: Dict[str, List[Optional[float]]] = field(default_factory=dict)
    notes: List[str] = field(default_factory=list)
    changed: bool = False             # 전국 탭 정리로 값이 바뀌는지
    raw_header: List[str] = field(default_factory=list)
    old_block_width: int = 0

    def col_index0(self, name: str) -> Optional[int]:
        return self.header.index(name) + 1 if name in self.header else None


def _read_raw(ws: gspread.Worksheet, retry: Callable):
    fmt = retry(ws.get_all_values) or []
    raw = retry(ws.get_values, value_render_option="UNFORMATTED_VALUE") or []
    return fmt, raw


def read_seoul_tab(ws: gspread.Worksheet, year: int, month: int, retry: Callable) -> TabData:
    fmt, raw = _read_raw(ws, retry)
    head = [str(x).strip() for x in (fmt[0] if fmt else [])]
    names: List[str] = []
    for h in head[1:]:
        if h in bt.SEOUL_REGIONS:
            names.append(h)
        else:
            break
    td = TabData(ws=ws, level="서울", header=names, dates=[], raw_header=head)
    n_rows = max(len(fmt), len(raw))
    for r in range(1, n_rows):
        a = fmt[r][0] if r < len(fmt) and fmt[r] else ""
        td.dates.append(bt.parse_tab_date(a, year, month))
    for j, name in enumerate(names, start=1):
        colv = []
        for r in range(1, n_rows):
            row = raw[r] if r < len(raw) else []
            colv.append(_num(row[j]) if j < len(row) else None)
        td.cols[name] = colv
    if names != bt.SEOUL_REGIONS[:len(names)] or len(names) < len(bt.SEOUL_REGIONS):
        td.notes.append(f"제목 줄이 표준과 다름: {head[:28]}")
    return td


# 지역 명칭이 바뀐 뒤 예전 스크립트가 0으로 적어 온 칸(실제 건수는 기록되지 않았다)
_RENAMED = ("강원특별자치도", "전남광주통합특별시")


def _try_order(vals: List[Optional[float]], order: List[str], allow_gap: bool = False) -> Optional[Dict[str, Optional[float]]]:
    if len(vals) < len(order):
        vals = vals + [None] * (len(order) - len(vals))
    m: Dict[str, Optional[float]] = {}
    for name, v in zip(order, vals):
        c = _canon(name)
        m[c] = (m.get(c) or 0.0) + (v or 0.0)
    if "전국" not in m:
        return None
    parts = sum(v for k, v in m.items() if k != "전국")
    if abs(m["전국"] - parts) < 0.5:
        return m
    if allow_gap and m["전국"] > parts:
        zeros = [k for k in _RENAMED if not m.get(k)]
        if zeros:
            for k in zeros:
                m[k] = None  # 기록되지 않은 칸은 0이 아니라 빈칸으로 둔다
            return m
    return None


def read_nation_tab(ws: gspread.Worksheet, year: int, month: int, retry: Callable) -> TabData:
    """전국 탭을 읽어 새 명칭·새 순서로 맞춘 모습을 만든다(쓰기는 write_nation_tab)."""
    fmt, raw = _read_raw(ws, retry)
    head = [str(x).strip() for x in (fmt[0] if fmt else [])]
    block: List[str] = []
    for h in head[1:]:
        if h in _KNOWN_NATION:
            block.append(h)
        else:
            break
    td = TabData(ws=ws, level="전국", header=list(bt.NATION_REGIONS), dates=[], raw_header=head,
                 old_block_width=len(block))
    for name in bt.NATION_REGIONS:
        td.cols[name] = []
    orders = [block, ALPHA_ORDER, OLD_NAME_ORDER, list(bt.NATION_REGIONS)]
    n_rows = max(len(fmt), len(raw))
    stats = {"제목순서": 0, "가나다순": 0, "예전명칭순": 0, "새순서": 0, "일부지역 미기록": 0, "판별불가": 0}
    labels = ["제목순서", "가나다순", "예전명칭순", "새순서"]
    width = max(len(block), 18)
    for r in range(1, n_rows):
        a = fmt[r][0] if r < len(fmt) and fmt[r] else ""
        td.dates.append(bt.parse_tab_date(a, year, month))
        row = raw[r] if r < len(raw) else []
        vals = [_num(row[j]) if j < len(row) else None for j in range(1, width + 1)]
        if all(v is None for v in vals):
            for name in bt.NATION_REGIONS:
                td.cols[name].append(None)
            continue
        mapped = None
        for lab, order in zip(labels, orders):
            if not order:
                continue
            mapped = _try_order(vals[:len(order)], order)
            if mapped is not None:
                stats[lab] += 1
                if lab != "제목순서":
                    td.changed = True
                break
        if mapped is None and block:
            mapped = _try_order(vals[:len(block)], block, allow_gap=True)
            if mapped is not None:
                stats["일부지역 미기록"] += 1
        if mapped is None:
            stats["판별불가"] += 1
            for name in bt.NATION_REGIONS:
                td.cols[name].append(None)
            td.dates[-1] = None  # 건드리지 않는 행
            continue
        for name in bt.NATION_REGIONS:
            td.cols[name].append(mapped.get(name, 0.0))
    if [_canon(h) for h in block] != bt.NATION_REGIONS or block != bt.NATION_REGIONS:
        td.changed = True
    td.notes.append("행 배열: " + ", ".join(f"{k} {v}" for k, v in stats.items() if v))
    if stats["일부지역 미기록"]:
        td.notes.append("강원·전남광주 일별 기록이 없는 행은 빈칸으로 둠")
    if stats["판별불가"]:
        td.notes.append(f"합계가 맞지 않아 손대지 않는 행 {stats['판별불가']}개")
    # 데이터 칸 오른쪽의 수식(정리하면 참조가 달라질 수 있음)
    try:
        formulas = retry(ws.get_values, value_render_option="FORMULA") or []
        hits = []
        for r, row in enumerate(formulas[:60], start=1):
            for j in range(len(block) + 1, len(row)):
                if isinstance(row[j], str) and row[j].startswith("="):
                    hits.append(f"{a1_col(j + 1)}{r} {row[j][:40]}")
        if hits:
            td.notes.append(f"오른쪽 칸 수식 {len(hits)}개(예: {hits[0]})")
    except Exception:
        pass
    return td


def write_nation_tab(td: TabData, retry: Callable) -> int:
    """정리된 전국 탭을 시트에 쓴다. 판별하지 못한 행은 그대로 둔다. 쓴 행 수를 돌려준다."""
    ws = td.ws
    n = len(bt.NATION_REGIONS)
    data = [{"range": f"'{ws.title}'!A1:{a1_col(n + 1)}1", "values": [["날짜"] + bt.NATION_REGIONS]}]
    extra = max(0, td.old_block_width - n)
    if extra:
        data.append({"range": f"'{ws.title}'!{a1_col(n + 2)}1:{a1_col(n + 1 + extra)}1", "values": [[""] * extra]})
    wrote = 0
    for i, d in enumerate(td.dates):
        if d is None or td.cols["전국"][i] is None:
            continue
        r = i + 2
        vals = ["" if td.cols[name][i] is None else int(round(td.cols[name][i])) for name in bt.NATION_REGIONS]
        vals += [""] * extra
        data.append({"range": f"'{ws.title}'!B{r}:{a1_col(n + 1 + extra)}{r}", "values": [vals]})
        wrote += 1
    for k in range(0, len(data), 200):
        retry(ws.spreadsheet.values_batch_update, body={"valueInputOption": "RAW", "data": data[k:k + 200]})
    return wrote


# ---------------------------------------------------------------- 서식 쓰기
def apply_format_requests(sh: gspread.Spreadsheet, requests: List[dict], retry: Callable) -> None:
    for k in range(0, len(requests), 100):
        retry(sh.batch_update, {"requests": requests[k:k + 100]})


# ---------------------------------------------------------------- 장부
def read_ledger(sh: gspread.Spreadsheet, retry: Callable) -> Dict[str, dict]:
    try:
        ws = sh.worksheet(bt.LEDGER_SHEET_NAME)
    except gspread.exceptions.WorksheetNotFound:
        return {}
    return bt.parse_ledger(retry(ws.get_all_values) or [])


def write_ledger(sh: gspread.Spreadsheet, groups: List[dict], retry: Callable) -> int:
    rows = [bt.LEDGER_HEADER] + bt.ledger_rows(groups)
    try:
        ws = sh.worksheet(bt.LEDGER_SHEET_NAME)
    except gspread.exceptions.WorksheetNotFound:
        ws = retry(sh.add_worksheet, title=bt.LEDGER_SHEET_NAME, rows=len(rows) + 200, cols=len(bt.LEDGER_HEADER) + 2)
    if ws.row_count < len(rows) + 50 or ws.col_count < len(bt.LEDGER_HEADER):
        retry(ws.resize, rows=max(ws.row_count, len(rows) + 200), cols=max(ws.col_count, len(bt.LEDGER_HEADER) + 2))
    retry(ws.batch_clear, [f"A1:{a1_col(ws.col_count)}{ws.row_count}"])
    retry(ws.update, rows, f"A1:{a1_col(len(bt.LEDGER_HEADER))}{len(rows)}", value_input_option="RAW")
    return len(rows) - 1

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
    header: List[str]                 # B열부터의 칸 이름(이 탭이 쓰는 배열)
    dates: List[Optional[date]]       # 2행부터
    cols: Dict[str, List[Optional[float]]] = field(default_factory=dict)
    notes: List[str] = field(default_factory=list)
    changed: bool = False             # 값·제목을 고쳐 써야 하는지
    raw_header: List[str] = field(default_factory=list)
    old_block_width: int = 0
    legacy: bool = False              # 예전 배열을 그대로 두는 탭
    new_header: Optional[List[str]] = None            # 제목 줄을 고쳐 쓸 때
    write_rows: Dict[int, List] = field(default_factory=dict)   # 행(0부터, 2행=0) -> 고쳐 쓸 값
    clear_rows: List[int] = field(default_factory=list)         # 다른 해 자료라 지울 행
    foreign_dates: List[date] = field(default_factory=list)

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
    td = TabData(ws=ws, level="서울", header=names, dates=[], raw_header=head, old_block_width=len(names))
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


def mark_foreign_rows(td: TabData, dates: List[date]) -> None:
    """다른 해 자료가 덮어쓴 날짜의 행을 지울 대상으로 표시한다(서울 탭용)."""
    want = set(dates)
    for i, d in enumerate(td.dates):
        if d is not None and d in want:
            td.clear_rows.append(i)
            td.dates[i] = None
            for name in td.cols:
                td.cols[name][i] = None
    if td.clear_rows:
        td.changed = True
        td.notes.append(f"다른 해 자료 {len(td.clear_rows)}행 삭제")


# 지역 명칭이 바뀐 뒤 예전 스크립트가 0으로 적어 온 칸(실제 건수는 기록되지 않았다)
_RENAMED = ("강원특별자치도", "광주광역시", "전라남도", "전남광주통합특별시")
_FINE_ALIASES = {"강원도": "강원특별자치도", "전라북도": "전북특별자치도", "총합계": "전국", "합계": "전국"}


def _fine(name: str) -> str:
    s = str(name or "").strip()
    return _FINE_ALIASES.get(s, s)


def _try_order(vals: List[Optional[float]], order: List[str], allow_gap: bool = False) -> Optional[Dict[str, Optional[float]]]:
    """한 행의 값이 이 열 순서로 적힌 것인지(전국 = 나머지 합) 확인하고 이름별 값을 돌려준다."""
    if len(vals) < len(order):
        vals = vals + [None] * (len(order) - len(vals))
    m: Dict[str, Optional[float]] = {}
    for name, v in zip(order, vals):
        c = _fine(name)
        m[c] = (m.get(c) or 0.0) + (v or 0.0)
    if "전국" not in m:
        return None
    parts = sum(v for k, v in m.items() if k != "전국")
    if abs(m["전국"] - parts) < 0.5:
        return m
    if allow_gap and m["전국"] > parts:
        zeros = [k for k in _RENAMED if k in m and not m[k]]
        if zeros:
            for k in zeros:
                m[k] = None  # 기록되지 않은 칸은 0이 아니라 빈칸으로 둔다
            return m
    return None


def _to_layout(m: Dict[str, Optional[float]], layout: List[str]) -> List[Optional[float]]:
    out: List[Optional[float]] = []
    for name in layout:
        f = _fine(name)
        if f in m:
            out.append(m[f])
        elif f == "전남광주통합특별시" and ("광주광역시" in m or "전라남도" in m):
            a, b = m.get("광주광역시"), m.get("전라남도")
            out.append(None if a is None or b is None else a + b)
        else:
            out.append(None)
    return out


def read_nation_tab(ws: gspread.Worksheet, year: int, month: int, retry: Callable) -> TabData:
    """전국 탭을 읽는다.

    - 오른쪽에 직접 넣은 수식이 있는 예전 탭: 열 배열을 그대로 둔다. 한 탭에 배열이 섞여 있으면
      다수 배열로 맞추고, 2023년 탭에 다른 해 자료가 덮어쓴 행은 지운다.
    - 수식이 없는 탭: 새 명칭·새 순서(bt.NATION_REGIONS)로 맞춘다.
    쓰기는 write_tab_changes 가 한다.
    """
    fmt, raw = _read_raw(ws, retry)
    head = [str(x).strip() for x in (fmt[0] if fmt else [])]
    block: List[str] = []
    for h in head[1:]:
        if h in _KNOWN_NATION:
            block.append(h)
        else:
            break
    # 데이터 칸 오른쪽의 수식
    hits: List[str] = []
    try:
        formulas = retry(ws.get_values, value_render_option="FORMULA") or []
        for r, row in enumerate(formulas, start=1):
            for j in range(len(block) + 1, len(row)):
                if isinstance(row[j], str) and row[j].startswith("="):
                    hits.append(f"{a1_col(j + 1)}{r} {row[j][:40]}")
    except Exception:
        pass
    orders = {"제목순서": block, "가나다순": ALPHA_ORDER, "예전명칭순": OLD_NAME_ORDER, "새순서": list(bt.NATION_REGIONS)}
    n_rows = max(len(fmt), len(raw))
    width = max(len(block), 18)
    parsed = []  # (날짜, 배열이름, 이름별 값, 원래 값)
    stats = {k: 0 for k in list(orders) + ["일부지역 미기록", "판별불가"]}
    for r in range(1, n_rows):
        a = fmt[r][0] if r < len(fmt) and fmt[r] else ""
        d = bt.parse_tab_date(a, year, month)
        row = raw[r] if r < len(raw) else []
        vals = [_num(row[j]) if j < len(row) else None for j in range(1, width + 1)]
        if all(v is None for v in vals):
            parsed.append((d, None, None, vals))
            continue
        lab = mapped = None
        for name, order in orders.items():
            if not order:
                continue
            mapped = _try_order(vals[:len(order)], order)
            if mapped is not None:
                lab = name
                break
        if mapped is None and block:
            mapped = _try_order(vals[:len(block)], block, allow_gap=True)
            if mapped is not None:
                lab = "일부지역 미기록"
        if mapped is None:
            lab = "판별불가"
        stats[lab] += 1
        parsed.append((d, lab, mapped, vals))

    # 예전 탭: 직접 넣은 수식이 있거나, 명칭 변경으로 빠진 칸(0으로만 적힌 행)이 없는 탭.
    # 명칭 변경 뒤 워크플로우가 적어 온 탭(수식 없음 + 빠진 칸 있음)만 새 명칭·새 순서로 정리한다.
    legacy = bool(hits) or stats["일부지역 미기록"] == 0
    if legacy:
        strict = {k: stats[k] for k in orders if orders[k]}
        best = max(strict, key=lambda k: (strict[k], k == "제목순서"))
        layout = list(orders[best]) if strict[best] > 0 else list(block)
        layout_label = best
    else:
        layout, layout_label = list(bt.NATION_REGIONS), "새순서"
    layout_fine = [_fine(x) for x in layout]

    td = TabData(ws=ws, level="전국", header=layout_fine, dates=[], raw_header=head,
                 old_block_width=len(block), legacy=legacy)
    for name in layout_fine:
        td.cols[name] = []
    foreign_ok = legacy and year == 2023  # 연도 없는 탭에 다른 해 자료가 덮어쓴 경우
    for i, (d, lab, mapped, vals) in enumerate(parsed):
        if lab is None or lab == "판별불가":
            td.dates.append(d if lab is None else None)
            for name in layout_fine:
                td.cols[name].append(None)
            continue
        same = (lab == layout_label) or (lab == "제목순서" and [_fine(x) for x in block] == layout_fine)
        if not same and foreign_ok:
            td.clear_rows.append(i)
            if d is not None:
                td.foreign_dates.append(d)
            td.dates.append(None)
            for name in layout_fine:
                td.cols[name].append(None)
            continue
        out = _to_layout(mapped, layout)
        if not same:
            td.write_rows[i] = out
        td.dates.append(d)
        for name, v in zip(layout_fine, out):
            td.cols[name].append(v)

    if [_fine(x) for x in block] != layout_fine or (not legacy and block != layout):
        # 예전 탭은 제목이 다른 배열로 덮어써진 경우에만 되돌린다
        if not legacy or (td.write_rows or td.clear_rows) or block in (OLD_NAME_ORDER, list(bt.NATION_REGIONS)):
            td.new_header = layout
    td.changed = bool(td.new_header or td.write_rows or td.clear_rows)
    td.notes.append(("예전 배열 유지, " if legacy else "새 명칭으로 정리, ") +
                    "행 배열: " + ", ".join(f"{k} {v}" for k, v in stats.items() if v))
    if td.clear_rows:
        td.notes.append(f"다른 해 자료 {len(td.clear_rows)}행 삭제")
    if td.write_rows:
        td.notes.append(f"배열을 맞춰 고쳐 쓰는 행 {len(td.write_rows)}개")
    if stats["일부지역 미기록"] and not (foreign_ok):
        td.notes.append("강원·광주·전남 일별 기록이 없는 행은 빈칸으로 둠")
    if stats["판별불가"]:
        td.notes.append(f"합계가 맞지 않아 손대지 않는 행 {stats['판별불가']}개")
    if hits:
        td.notes.append(f"오른쪽 칸 수식 {len(hits)}개(예: {hits[0]})")
    return td


def _cellv(v):
    return "" if v is None else int(round(v))


def write_tab_changes(td: TabData, retry: Callable) -> int:
    """read_*_tab 이 정한 변경(제목, 고쳐 쓸 행, 지울 행)을 시트에 쓴다. 바꾼 행 수를 돌려준다."""
    ws = td.ws
    n = len(td.header)
    data = []
    extra = 0
    if td.level == "전국" and not td.legacy:
        # 새 배열: 모든 행을 다시 쓴다(열 수가 줄면 남는 칸은 비운다)
        extra = max(0, td.old_block_width - n)
        for i, d in enumerate(td.dates):
            if d is None or td.cols[td.header[0]][i] is None:
                continue
            vals = [_cellv(td.cols[name][i]) for name in td.header] + [""] * extra
            data.append({"range": f"'{ws.title}'!B{i + 2}:{a1_col(n + 1 + extra)}{i + 2}", "values": [vals]})
    else:
        for i, out in td.write_rows.items():
            data.append({"range": f"'{ws.title}'!B{i + 2}:{a1_col(n + 1)}{i + 2}", "values": [[_cellv(v) for v in out]]})
    for i in td.clear_rows:
        w = max(n, td.old_block_width)
        data.append({"range": f"'{ws.title}'!A{i + 2}:{a1_col(w + 1)}{i + 2}", "values": [[""] * (w + 1)]})
    wrote = len(data)
    if td.new_header:
        data.append({"range": f"'{ws.title}'!A1:{a1_col(len(td.new_header) + 1 + extra)}1",
                     "values": [["날짜"] + list(td.new_header) + [""] * extra]})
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

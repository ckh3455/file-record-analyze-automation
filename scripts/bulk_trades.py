# -*- coding: utf-8 -*-
"""일괄 직거래(같은 단지·같은 계약일·직거래 N건 이상) 분리 기록용 공통 로직.

시트 접근 없이 계산만 하는 함수들을 모아 둔다.
- 지역 명칭 통일(새 명칭 기준)
- 원본 거래 파일에서 일괄 묶음 찾기
- 일별 누적 수열에서 '신고 반영일' 추정
- "전체 / 일괄 제외" 표시용 숫자 서식 만들기
"""
from __future__ import annotations

import re
from datetime import date
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd

BULK_MIN_COUNT = 10
LEDGER_SHEET_NAME = "일괄거래"
LEDGER_HEADER = [
    "계약월", "구분", "광역", "구", "법정동", "번지", "단지", "계약일",
    "건수", "매수자←매도자", "신고 반영일", "키",
]
# '구분' 값: 확정(동향에서 제외) / 포함(직접 고쳐 적으면 제외하지 않음)
STATUS_EXCLUDE = "확정"
STATUS_KEEP = "포함"
REFLECT_UNKNOWN = "미상"

# ---------------------------------------------------------------- 지역 명칭
PROVINCE_ALIASES = {
    "강원도": "강원특별자치도",
    "전라북도": "전북특별자치도",
    "광주광역시": "전남광주통합특별시",
    "전라남도": "전남광주통합특별시",
}

NATION_REGIONS = [
    "전국", "서울특별시", "부산광역시", "대구광역시", "인천광역시",
    "대전광역시", "울산광역시", "세종특별자치시", "경기도", "강원특별자치도",
    "충청북도", "충청남도", "전북특별자치도", "전남광주통합특별시",
    "경상북도", "경상남도", "제주특별자치도",
]

SEOUL_REGIONS = [
    "강남구", "강동구", "강북구", "강서구", "관악구", "광진구", "구로구", "금천구", "노원구", "도봉구",
    "동대문구", "동작구", "마포구", "서대문구", "서초구", "성동구", "성북구", "송파구", "양천구", "영등포구",
    "용산구", "은평구", "종로구", "중구", "중랑구", "총합계",
]

NATION_TOTAL_NAMES = ("전국", "총합계", "합계")


def normalize_province(name) -> str:
    s = str(name or "").replace("　", " ").strip()
    return PROVINCE_ALIASES.get(s, s)


def normalize_header_name(name) -> str:
    """월별 탭 제목 칸을 새 명칭으로 바꾼다(전국 탭의 '총합계'는 '전국')."""
    return normalize_province(name)


# ---------------------------------------------------------------- 일괄 묶음 찾기
_GROUP_KEYS = ["광역", "구", "법정동", "번지", "단지명", "계약일"]


def _mode_text(s: pd.Series) -> str:
    s = s.astype(str).str.strip()
    s = s[s != ""]
    if s.empty:
        return "-"
    return str(s.value_counts().index[0])


def detect_bulk_groups(df: pd.DataFrame, ym: str, min_count: int = BULK_MIN_COUNT) -> List[dict]:
    """같은 주소(광역·구·법정동·번지)·같은 단지·같은 계약일의 직거래가 min_count건 이상인 묶음."""
    need = set(_GROUP_KEYS) | {"거래유형"}
    if df is None or df.empty or not need.issubset(df.columns):
        return []
    d = df.copy()
    for c in _GROUP_KEYS + ["거래유형"]:
        d[c] = d[c].fillna("").astype(str).str.replace("　", " ").str.strip()
    d["광역"] = d["광역"].map(normalize_province)
    d["계약일"] = d["계약일"].str.replace(r"\.0$", "", regex=True)
    d = d[d["거래유형"] == "직거래"]
    if d.empty:
        return []
    out: List[dict] = []
    for key, sub in d.groupby(_GROUP_KEYS, sort=False):
        if len(sub) < min_count:
            continue
        prov, gu, dong, bunji, apt, day = key
        buyer = _mode_text(sub["매수자"]) if "매수자" in sub.columns else "-"
        seller = _mode_text(sub["매도자"]) if "매도자" in sub.columns else "-"
        try:
            day_i = int(float(day))
        except Exception:
            day_i = 0
        out.append({
            "ym": ym, "광역": prov, "구": gu, "법정동": dong, "번지": bunji,
            "단지": apt, "계약일": day_i, "건수": int(len(sub)),
            "매수자←매도자": f"{buyer}←{seller}",
            "키": "|".join([ym, prov, gu, dong, bunji, apt, str(day_i)]),
        })
    out.sort(key=lambda g: -g["건수"])
    return out


def bulk_totals_by_column(groups: Iterable[dict], level: str) -> Dict[str, int]:
    """level='전국' -> {전국, 광역명}, level='서울' -> {총합계, 구명}"""
    tot: Dict[str, int] = {}
    for g in groups:
        n = int(g["건수"])
        if level == "전국":
            tot["전국"] = tot.get("전국", 0) + n
            tot[g["광역"]] = tot.get(g["광역"], 0) + n
        elif g["광역"] == "서울특별시":
            tot["총합계"] = tot.get("총합계", 0) + n
            tot[g["구"]] = tot.get(g["구"], 0) + n
    return tot


GWANGJU_GU = {"동구", "서구", "남구", "북구", "광산구"}


def column_for_group(g: dict, level: str, available: Optional[Iterable[str]] = None) -> Optional[str]:
    """묶음이 들어가는 칸 이름. 예전 배열 탭(광주·전남이 따로 있는 탭)은 available 로 알려 주면 그 칸을 고른다."""
    if level != "전국":
        return g["구"] if g["광역"] == "서울특별시" else None
    col = g["광역"]
    if available is not None and col not in set(available) and col == "전남광주통합특별시":
        return "광주광역시" if g["구"] in GWANGJU_GU else "전라남도"
    return col


# ---------------------------------------------------------------- 날짜
def parse_tab_date(text, tab_year: int, tab_month: int) -> Optional[date]:
    """월별 탭 A열 날짜. 연도 없는 'M월 D일'은 탭의 계약월 기준으로 연도를 정한다."""
    s = str(text or "").strip()
    if not s:
        return None
    for pat in (r"(\d{4})-(\d{1,2})-(\d{1,2})", r"(\d{4})\.\s*(\d{1,2})\.\s*(\d{1,2})",
                r"(\d{4})/(\d{1,2})/(\d{1,2})", r"(\d{4})년\s*(\d{1,2})월\s*(\d{1,2})일"):
        m = re.search(pat, s)
        if m:
            try:
                return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError:
                return None
    m = re.search(r"(\d{1,2})월\s*(\d{1,2})일", s)
    if m:
        mm, dd = int(m.group(1)), int(m.group(2))
        yy = tab_year if mm >= tab_month else tab_year + 1
        try:
            return date(yy, mm, dd)
        except ValueError:
            return None
    return None


# ---------------------------------------------------------------- 신고 반영일 추정
def infer_reflect_date(
    dates: Sequence[Optional[date]],
    series: Sequence[Optional[float]],
    bulk_n: int,
    contract_date: Optional[date],
) -> Optional[date]:
    """일별 누적 수열에서 일괄 건이 한꺼번에 올라온 날을 찾는다.

    그 지역의 평소 하루 증가분보다 충분히 큰 묶음만 찾는다(작은 묶음은 None = 미상).
    """
    pts = [(d, float(v)) for d, v in zip(dates, series) if d is not None and v is not None]
    if len(pts) < 2:
        return None
    diffs = [(pts[i][0], pts[i][1] - pts[i - 1][1]) for i in range(1, len(pts))]
    pos = sorted(x for _, x in diffs if x > 0)
    typical = pos[len(pos) // 2] if pos else 0.0
    if bulk_n < max(BULK_MIN_COUNT, 2.0 * typical):
        return None
    best = None
    for d, inc in diffs:
        if contract_date and d < contract_date:
            continue
        if inc - typical >= 0.8 * bulk_n or inc >= bulk_n:
            best = d
            break
    return best


def excluded_series(
    dates: Sequence[Optional[date]],
    totals: Sequence[Optional[float]],
    bulks: Sequence[Tuple[int, Optional[date]]],
) -> List[Optional[int]]:
    """행마다 '일괄 제외' 값을 돌려준다. 표기할 것이 없으면 None.

    bulks: (건수, 신고 반영일). 반영일을 모르는 묶음은 마지막 행에만 반영한다.
    """
    last_idx = max((i for i, (d, v) in enumerate(zip(dates, totals)) if d is not None and v is not None), default=-1)
    out: List[Optional[int]] = []
    for i, (d, v) in enumerate(zip(dates, totals)):
        if d is None or v is None:
            out.append(None)
            continue
        b = 0
        for n, rd in bulks:
            if rd is None:
                if i == last_idx:
                    b += n
            elif d >= rd:
                b += n
        if b <= 0 or v < b:
            out.append(None)
        else:
            out.append(int(round(v - b)))
    return out


# ---------------------------------------------------------------- 서식
def slash_pattern(excluded: int) -> str:
    return f'0" / {int(excluded)}"'


def number_format_cell(excluded: Optional[int]) -> dict:
    """updateCells 용 CellData. excluded 가 None 이면 서식을 기본값으로 되돌린다."""
    if excluded is None:
        return {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "0"}}}
    return {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": slash_pattern(excluded)}}}


def column_format_request(sheet_id: int, col_idx0: int, start_row0: int, excluded_rows: Sequence[Optional[int]]) -> dict:
    return {
        "updateCells": {
            "start": {"sheetId": sheet_id, "rowIndex": start_row0, "columnIndex": col_idx0},
            "rows": [{"values": [number_format_cell(x)]} for x in excluded_rows],
            "fields": "userEnteredFormat.numberFormat",
        }
    }


# ---------------------------------------------------------------- 장부(일괄거래 탭)
def ledger_rows(groups: Iterable[dict]) -> List[List]:
    rows = []
    for g in sorted(groups, key=lambda x: (x["ym"], x["건수"]), reverse=True):
        rd = g.get("신고 반영일")
        rows.append([
            f"{g['ym'][:4]}-{g['ym'][4:]}", g.get("구분", STATUS_EXCLUDE), g["광역"], g["구"], g["법정동"],
            g["번지"], g["단지"], f"{int(g['ym'][4:])}/{g['계약일']}", int(g["건수"]),
            g["매수자←매도자"], rd.isoformat() if isinstance(rd, date) else (rd or REFLECT_UNKNOWN), g["키"],
        ])
    return rows


def parse_ledger(values: List[List[str]]) -> Dict[str, dict]:
    """기존 장부를 키 기준으로 읽는다(구분·신고 반영일을 보존하기 위함)."""
    out: Dict[str, dict] = {}
    if not values:
        return out
    header = [str(h).strip() for h in values[0]]
    if "키" not in header:
        return out
    idx = {h: i for i, h in enumerate(header)}

    def cell(row, name):
        i = idx.get(name)
        return str(row[i]).strip() if i is not None and i < len(row) else ""

    for row in values[1:]:
        k = cell(row, "키")
        if not k:
            continue
        rd_txt = cell(row, "신고 반영일")
        rd: Optional[date] = None
        m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})$", rd_txt)
        if m:
            try:
                rd = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError:
                rd = None
        out[k] = {"구분": cell(row, "구분") or STATUS_EXCLUDE, "신고 반영일": rd, "행": row}
    return out


def merge_ledger(existing: Dict[str, dict], groups: List[dict], yms_scanned: Iterable[str], today: date) -> List[dict]:
    """이번에 훑은 달의 묶음은 새로 계산한 값으로 바꾸고, 훑지 않은 달의 기록은 그대로 둔다."""
    scanned = set(yms_scanned)
    merged: Dict[str, dict] = {}
    for k, e in existing.items():
        ym = k.split("|", 1)[0]
        if ym in scanned:
            continue
        row = e["행"]
        parts = k.split("|")
        if len(parts) != 7:
            continue
        try:
            n = int(float(str(row[8]).replace(",", "")))
        except Exception:
            n = 0
        merged[k] = {
            "ym": parts[0], "광역": parts[1], "구": parts[2], "법정동": parts[3], "번지": parts[4],
            "단지": parts[5], "계약일": int(parts[6] or 0), "건수": n,
            "매수자←매도자": str(row[9]) if len(row) > 9 else "-",
            "구분": e["구분"], "신고 반영일": e["신고 반영일"], "키": k,
        }
    for g in groups:
        g = dict(g)
        old = existing.get(g["키"])
        g["구분"] = old["구분"] if old else STATUS_EXCLUDE
        if "신고 반영일" not in g:
            # 매일 실행: 처음 잡힌 묶음만 오늘 날짜, 이미 있던 묶음은 기록된 값을 그대로 둔다.
            g["신고 반영일"] = (old["신고 반영일"] or REFLECT_UNKNOWN) if old else today
        merged[g["키"]] = g
    return list(merged.values())


def active_groups(groups: Iterable[dict]) -> List[dict]:
    return [g for g in groups if g.get("구분", STATUS_EXCLUDE) != STATUS_KEEP]

# -*- coding: utf-8 -*-
"""과거 월별 탭을 '전체 / 일괄 제외' 형식으로 소급 정리한다.

- 원본 '아파트 YYYYMM.xlsx'에서 일괄 직거래 묶음을 찾는다.
- 전국 탭은 새 지역 명칭·새 열 순서로 맞춘다(광주+전남 -> 전남광주통합특별시).
- 일별 누적에서 묶음이 올라온 날(신고 반영일)을 찾아 그날부터 칸 표시를 '전체 / 제외'로 바꾼다.
  칸의 값은 전체 건수 숫자 그대로이고 표시 형식만 바뀐다.
- '일괄거래' 탭을 다시 쓴다.

DRY_RUN=1(기본)이면 시트는 읽기만 하고 analyze_report/bulk_backfill_report.md 만 만든다.
"""
from __future__ import annotations

import json
import os
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

import gspread

import analyze_and_update as au
import bulk_trades as bt
import month_tabs as mt

REPORT_DIR = Path("analyze_report")
DRY_RUN = au._bool_env("DRY_RUN", True)
MONTHS = os.environ.get("BACKFILL_MONTHS", "").strip() or "202305-"
SKIP_BACKUP = au._bool_env("SKIP_BACKUP", False)


def wanted_months(spec: str, today: date) -> List[str]:
    out: List[str] = []
    for part in spec.replace(" ", "").split(","):
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            b = b or f"{today.year}{today.month:02d}"
            y, m = int(a[:4]), int(a[4:])
            while (y, m) <= (int(b[:4]), int(b[4:])):
                out.append(f"{y}{m:02d}")
                y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        else:
            out.append(part)
    return sorted(set(out))


def list_source_files(drive, folder_id: str, supports_all: bool) -> Dict[str, dict]:
    meta = au.get_folder_meta(drive, folder_id, supports_all)
    drive_id = meta.get("driveId")
    corpora = "drive" if (supports_all and drive_id) else "allDrives"
    q = (f"'{folder_id}' in parents and trashed=false "
         f"and mimeType='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'")
    items = au.drive_list_files(drive, q, supports_all, corpora=corpora, drive_id=drive_id)
    best: Dict[str, dict] = {}
    for it in items:
        m = au.APT_FILE_RE.match(it.get("name", ""))
        if not m:
            continue
        ym = m.group(1)
        if ym not in best or (it.get("modifiedTime", "") > best[ym].get("modifiedTime", "")):
            best[ym] = it
    return best


def backup_spreadsheet(drive, sheet_id: str, folder_id: str, supports_all: bool, stamp: str) -> str:
    body = {"name": f"백업_월별거래건수_{stamp}", "parents": [folder_id]}
    resp = drive.files().copy(fileId=sheet_id, body=body, supportsAllDrives=supports_all, fields="id,name").execute()
    return resp.get("id", "")


def process_level(td: mt.TabData, groups: List[dict], level: str, known_dates: Dict[str, Optional[date]],
                  year: int, month: int) -> List[dict]:
    """탭 하나의 서식 요청을 만든다. known_dates 에 묶음별 신고 반영일을 채운다."""
    by_col: Dict[str, List[dict]] = {}
    for g in groups:
        col = bt.column_for_group(g, level, td.cols.keys())
        if col:
            by_col.setdefault(col, []).append(g)
    total_name = "전국" if level == "전국" else "총합계"
    # 1) 반영일 추정(이미 아는 날짜가 있으면 그대로)
    for col, gs in by_col.items():
        series = td.cols.get(col)
        if series is None:
            continue
        for g in gs:
            if known_dates.get(g["키"]) is not None:
                continue
            try:
                cdate = date(year, month, int(g["계약일"]))
            except ValueError:
                cdate = None
            known_dates[g["키"]] = bt.infer_reflect_date(td.dates, series, g["건수"], cdate)
    # 2) 열별 제외 수열
    requests: List[dict] = []
    all_bulks = []
    for col, gs in by_col.items():
        bulks = [(g["건수"], known_dates.get(g["키"])) for g in gs]
        all_bulks.extend(bulks)
        if col not in td.cols or td.col_index0(col) is None:
            td.notes.append(f"'{col}' 칸이 없어 표기 생략")
            continue
        ex = bt.excluded_series(td.dates, td.cols[col], bulks)
        requests.append(bt.column_format_request(td.ws.id, td.col_index0(col), 1, ex))
    if all_bulks and total_name in td.cols and td.col_index0(total_name) is not None:
        ex = bt.excluded_series(td.dates, td.cols[total_name], all_bulks)
        requests.append(bt.column_format_request(td.ws.id, td.col_index0(total_name), 1, ex))
    return requests


def count_slash_cells(requests: List[dict]) -> int:
    n = 0
    for rq in requests:
        for row in rq["updateCells"]["rows"]:
            if " / " in row["values"][0]["userEnteredFormat"]["numberFormat"]["pattern"]:
                n += 1
    return n


def main() -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    today = datetime.now(ZoneInfo("Asia/Seoul")).date()
    stamp = datetime.now(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d_%H%M")
    au.log(f"[backfill] start dry_run={DRY_RUN} months={MONTHS}")

    sheet_id = os.environ.get("SHEET_ID", "").strip()
    folder_id = au._extract_id(os.environ.get("DRIVE_FOLDER_ID", "").strip())
    supports_all = au._bool_env("DRIVE_SUPPORTS_ALL_DRIVES", True)
    if not sheet_id or not folder_id:
        raise RuntimeError("SHEET_ID, DRIVE_FOLDER_ID 환경변수가 필요합니다.")

    creds = au.load_creds()
    drive = au.build_drive(creds)
    gc = gspread.authorize(creds)
    sh = au._retry(gc.open_by_key, sheet_id)

    report: Dict = {"dry_run": DRY_RUN, "months": [], "backup": ""}
    if not DRY_RUN and not SKIP_BACKUP:
        report["backup"] = backup_spreadsheet(drive, sheet_id, folder_id, supports_all, stamp)
        au.log(f"[backfill] backup copy id={report['backup']}")

    sources = list_source_files(drive, folder_id, supports_all)
    ledger_old = mt.read_ledger(sh, au._retry)
    yms = [ym for ym in wanted_months(MONTHS, today) if ym in sources]
    all_groups: List[dict] = []

    for ym in yms:
        year, month = int(ym[:4]), int(ym[4:])
        it = sources[ym]
        path = au.download_file_from_drive(drive, it["id"], au.DOWNLOAD_DIR / it["name"], supports_all)
        df = au.read_month_df(path)
        groups = bt.detect_bulk_groups(df, ym)
        for g in groups:
            old = ledger_old.get(g["키"])
            g["구분"] = old["구분"] if old else bt.STATUS_EXCLUDE
        active = bt.active_groups(groups)
        known: Dict[str, Optional[date]] = {
            g["키"]: (ledger_old[g["키"]]["신고 반영일"] if g["키"] in ledger_old else None) for g in groups
        }
        entry = {"ym": ym, "rows": int(len(df)), "bulk_groups": len(groups),
                 "bulk_count": int(sum(g["건수"] for g in groups)), "tabs": []}

        tabs: Dict[str, mt.TabData] = {}
        for level in ("서울", "전국"):
            ws = mt.find_month_tab(sh, level, year, month)
            if ws is None:
                entry["tabs"].append({"level": level, "tab": None, "note": "탭 없음"})
                continue
            tabs[level] = (mt.read_seoul_tab if level == "서울" else mt.read_nation_tab)(ws, year, month, au._retry)
        # 전국 탭에서 다른 해 자료가 덮어쓴 날짜를 찾았으면 서울 탭의 같은 날짜 행도 지운다
        if "전국" in tabs and "서울" in tabs and tabs["전국"].foreign_dates:
            mt.mark_foreign_rows(tabs["서울"], tabs["전국"].foreign_dates)
        # 서울 먼저(구 단위가 반영일을 더 정확히 잡는다)
        for level in ("서울", "전국"):
            if level not in tabs:
                continue
            td = tabs[level]
            ws = td.ws
            requests = process_level(td, active, level, known, year, month)
            info = {"level": level, "tab": ws.title, "data_rows": sum(1 for d in td.dates if d is not None),
                    "slash_cells": count_slash_cells(requests), "migrate": bool(td.changed), "notes": td.notes}
            if not DRY_RUN:
                if td.changed:
                    info["rows_rewritten"] = mt.write_tab_changes(td, au._retry)
                if requests:
                    mt.apply_format_requests(sh, requests, au._retry)
            entry["tabs"].append(info)
            au.log(f"[backfill] {ym} {level} tab={ws.title} slash={info['slash_cells']} migrate={info['migrate']}")

        for g in groups:
            g["신고 반영일"] = known.get(g["키"]) or bt.REFLECT_UNKNOWN
        entry["dated"] = sum(1 for g in groups if isinstance(g["신고 반영일"], date))
        entry["groups"] = [
            {"지역": f"{g['광역']} {g['구']} {g['법정동']}", "단지": g["단지"], "계약일": g["계약일"], "건수": g["건수"],
             "유형": g["매수자←매도자"],
             "신고 반영일": g["신고 반영일"].isoformat() if isinstance(g["신고 반영일"], date) else g["신고 반영일"]}
            for g in groups
        ]
        report["months"].append(entry)
        all_groups.extend(groups)

    merged = bt.merge_ledger(ledger_old, all_groups, yms, today)
    report["ledger_rows"] = len(merged)
    if not DRY_RUN:
        mt.write_ledger(sh, merged, au._retry)

    (REPORT_DIR / "bulk_backfill_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    lines = [f"# 일괄거래 소급 정리 보고 ({'미리보기' if DRY_RUN else '실제 반영'}, {stamp})", "",
             "| 계약월 | 묶음 | 건수 | 반영일 확인 | 서울 탭(표기 칸) | 전국 탭(표기 칸) | 전국 탭 정리 | 비고 |",
             "|---|---|---|---|---|---|---|---|"]
    for e in report["months"]:
        tabs = {t["level"]: t for t in e["tabs"]}
        s, n = tabs.get("서울", {}), tabs.get("전국", {})
        notes = "; ".join((s.get("notes") or []) + (n.get("notes") or []) +
                          [t.get("note", "") for t in e["tabs"] if t.get("note")])
        lines.append(
            f"| {e['ym']} | {e['bulk_groups']} | {e['bulk_count']} | {e['dated']} | "
            f"{s.get('tab') or '-'} ({s.get('slash_cells', 0)}) | {n.get('tab') or '-'} ({n.get('slash_cells', 0)}) | "
            f"{'예' if n.get('migrate') else '-'} | {notes} |")
    (REPORT_DIR / "bulk_backfill_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    au.log(f"[backfill] done months={len(yms)} ledger_rows={len(merged)}")


if __name__ == "__main__":
    main()

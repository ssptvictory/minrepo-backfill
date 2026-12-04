"""AT機の初当りの検証のためのスランプグラフ取得の実験(2026-12-04〜、期限60日)。

- 対象の店・機種・期間・1日の上限は data/slump_experiment.json に固定してある(実験の間は変えない)。
  店: data/priority_halls.json の50店のうち、全台一覧の差枚が符号だけの11店を除いた39店
  (差枚が符号だけの日は取らない。特定の日だけ記事が出る店は、その日だけ)。
  機種: 初当りで設定差が出る機種のうち、対象の店で台数が多い20機種。
- 機種別ページ(記事URL?kishu=機種名 の「グラフ一覧」)は、その日のその機種の全台の
  台番号・差枚・G数・合成・スランプ(約100Gごとの差枚推移)を1ページで返す。1店×1機種×1日で1回。
  その日の全台一覧で2台以上ある機種だけ取る(1台だけの機種は台ごとのページを取ることになり回数が増えるため)。
- 取る日: 毎日の収集(backfill_minrepo_full.py)が記録した各店の最新記事の日だけ。記事一覧は取り直さない。
  取りこぼした日は取りに戻らない(過去分を遡らない)。
- 回数の上限: このスクリプトだけで1日 daily_cap 回(600、日本時間)。実際のアクセス数(取り直しを含む)で数える。
  上限に近づいたら、台数の少ない機種から落とす(機種は台数の多い順に取る)。
  全体の上限(1日6,000回・1時間400回)・休止・一定間隔は fetch() 側で共通に効く。
- 期間: start_jst から end_jst(60日)まで。期間の外では何もしない。自動では延長しない。
  さらに AREA_SLUMP_ENABLED=1 のときだけ動く(何もしなければ止まる側)。
  data/pacing_test_plan.json の窓(いつもの収集を止める時間帯)の中でも何もしない。
- 取り方: 記事ページ(ウォームアップ)の直後に機種ページを続けて取る。空ページが2回続いたらその店はやめる。
  店と店の間は15〜20秒空ける。

出力: data/area_slump_shards/slump_<run_id>.parquet
        列: hall_name, play_date, machine_name, unit_number, diff, games, combined_rate, slump_graph(JSON文字列)
      data/area_slump_progress.json  {"halls": {店: 取った最新の日}, "requests": {"date": 日本時間の日付, "n": 回数}}
"""
import json
import os
import random
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from backfill_minrepo_full import SiteUnavailable, fetch, jst_now, request_budget
from backfill_at_slump import parse_slump_list

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
SHARDS_DIR = DATA_DIR / "area_slump_shards"
PROGRESS_PATH = DATA_DIR / "area_slump_progress.json"
EXPERIMENT_PATH = DATA_DIR / "slump_experiment.json"
PACING_PLAN_PATH = DATA_DIR / "pacing_test_plan.json"
RUN_ID = os.environ.get("GITHUB_RUN_ID") or f"local{int(time.time())}"
ENABLED = os.environ.get("AREA_SLUMP_ENABLED", "0") == "1"
TIME_BUDGET = int(os.environ.get("AREA_SLUMP_TIME_BUDGET", "240"))
PHASE_DEADLINE = float(os.environ.get("COLLECT_PHASE_DEADLINE") or 0)  # BB/RB とスランプで分け合う時間の締め切り(UNIX秒)
PAGE_DELAY = 0.5
HALL_PAUSE = 15.0
MAX_EMPTY = 2
_start = time.time()


def time_left():
    left = TIME_BUDGET - (time.time() - _start)
    if PHASE_DEADLINE:
        left = min(left, PHASE_DEADLINE - time.time())
    return left


def jst_naive():
    return jst_now().replace(tzinfo=None)


def load_experiment():
    try:
        return json.load(open(EXPERIMENT_PATH, encoding="utf-8"))
    except (OSError, ValueError):
        return None


def experiment_active(exp, now=None):
    """(動くか, 理由)。期間の外・設定が無いときは動かない。"""
    if not exp:
        return False, "data/slump_experiment.json が無いので何もしません"
    now = now or jst_naive()
    start, end = datetime.fromisoformat(exp["start_jst"]), datetime.fromisoformat(exp["end_jst"])
    if now < start:
        return False, f"実験の開始前です(開始 {start:%Y-%m-%d %H:%M} 日本時間)"
    if now >= end:
        return False, f"実験の期限({end:%Y-%m-%d %H:%M} 日本時間)を過ぎたので何もしません。延長は設定の変更が必要です"
    return True, ""


def in_pacing_test_window(now=None):
    try:
        plan = json.load(open(PACING_PLAN_PATH, encoding="utf-8"))
        w0, w1 = (datetime.fromisoformat(x) for x in plan["window"])
    except (OSError, ValueError, KeyError, TypeError):
        return False
    now = now or jst_naive()
    return w0 <= now <= w1


def latest_articles():
    try:
        bp = json.load(open(DATA_DIR / "backfill_progress.json", encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    out = {}
    for hall, s in bp.items():
        a = s.get("latest_article") if isinstance(s, dict) else None
        if a and a.get("url") and a.get("date"):
            out[hall] = (date.fromisoformat(a["date"]), a["url"])
    return out


SIGN_ONLY_SHARE = 0.9  # その日の台の9割以上で差枚が±1以内なら、枚数が載っていない日(符号だけ)とみなして取らない


def machines_for(hall, day, machine_order):
    """固定した機種のうち、その日の全台一覧で2台以上ある機種(台数の多い順)。
    全台一覧がまだ無い日は None(あとで取る)、差枚が符号だけの日は空(この日は取らない)。"""
    f = DATA_DIR / "daily_unit_data" / f"{day:%Y-%m}.parquet"
    if not f.exists():
        return None
    d = pd.read_parquet(f, columns=["hall_name", "play_date", "machine_name", "unit_number", "diff"],
                        filters=[("hall_name", "==", hall)])
    d = d[pd.to_datetime(d.play_date).dt.date == day]
    if d.empty:
        return None
    if (d["diff"].abs() <= 1).mean() >= SIGN_ONLY_SHARE:
        return []
    n = d.groupby("machine_name").unit_number.nunique()
    have = set(n[n >= 2].index)
    return [m for m in machine_order if m in have]


def remaining_requests_today():
    """スランプがこのあと今日使う見込みの回数(実験の期間外・未設定なら0)。
    地域外の店のBB/RBが1日の上限を使い切ってスランプが取れなくならないよう、この分を残してもらう。
    見込み = まだスランプを取っていない最新記事がある店ごとに(記事1回+全機種)、ただし今日の残り回数まで。"""
    exp = load_experiment()
    if not ENABLED or not experiment_active(exp)[0] or in_pacing_test_window():
        return 0
    try:
        prog = json.load(open(PROGRESS_PATH, encoding="utf-8"))
    except (OSError, ValueError):
        prog = {}
    done = prog.get("halls") or {}
    arts = latest_articles()
    pending = [h for h in exp["halls"] if h in arts and arts[h][0].isoformat() > done.get(h, "")]
    req = prog.get("requests") or {}
    used = req.get("n", 0) if req.get("date") == jst_naive().date().isoformat() else 0
    return max(0, min(int(exp["daily_cap"]) - used, len(pending) * (1 + len(exp["machines"]))))


def run():
    if not ENABLED:
        print("AREA_SLUMP_ENABLED が 1 ではないので何もしません")
        return
    exp = load_experiment()
    ok, why = experiment_active(exp)
    if not ok:
        print(why)
        return
    if in_pacing_test_window():
        print("間隔の短時間テストの時間帯(data/pacing_test_plan.json)なので何もしません")
        return
    daily_cap = int(exp["daily_cap"])
    if os.environ.get("AREA_SLUMP_DAILY_CAP"):  # 下げる方向だけ受け付ける
        daily_cap = min(daily_cap, int(os.environ["AREA_SLUMP_DAILY_CAP"]))
    halls = list(exp["halls"])
    machine_order = list(exp["machines"])  # 台数の多い順に並べてある

    prog = json.load(open(PROGRESS_PATH, encoding="utf-8")) if PROGRESS_PATH.exists() else {}
    done = prog.setdefault("halls", {})
    partial = prog.setdefault("partial", {})  # 時間切れ・上限で途中までになった店 {店: {"day", "got": [取れた機種]}}。次の実行で続きから
    today_jst = jst_naive().date().isoformat()
    req = prog.get("requests") or {}
    if req.get("date") != today_jst:
        req = {"date": today_jst, "n": 0}
    prog["requests"] = req
    arts = latest_articles()

    def counted_fetch(*a, **k):
        """fetch() して、実際に送ったアクセス数(取り直し・確認ページを含む)を今日の回数に足す。"""
        before = request_budget()
        try:
            return fetch(*a, **k)
        finally:
            after = request_budget()
            sent = after["total"] - before["total"] if after["date"] == before["date"] else after["total"]
            req["n"] += max(0, sent)

    # まだ取っていない新しい日がある店を、取った日が古い順に
    todo = [(done.get(h, ""), random.random(), h) for h in halls
            if h in arts and arts[h][0].isoformat() > done.get(h, "")]
    todo.sort()
    print(f"実験 {exp['start_jst']}〜{exp['end_jst']} / 対象 {len(halls)}店・{len(machine_order)}機種のうち、"
          f"新しい日がある店 {len(todo)} / 今日すでに {req['n']}回(上限 {daily_cap})")
    SHARDS_DIR.mkdir(parents=True, exist_ok=True)
    rows, skipped_gap, trimmed = [], 0, 0
    try:
        for _, _, hall in todo:
            if time_left() <= 0 or req["n"] >= daily_cap:
                break
            day, url = arts[hall]
            if done.get(hall) and (day - date.fromisoformat(done[hall])).days > 1:
                skipped_gap += 1
            machines = machines_for(hall, day, machine_order)
            if machines is None:
                continue  # 全台一覧がまだ無い(毎日の収集がこの日を取り終えていない)。次の実行で
            if not machines:  # 差枚が符号だけの日か、対象の機種が2台以上ない。この日は取らずに済ませる
                done[hall] = day.isoformat()
                partial.pop(hall, None)
                continue
            part = partial.get(hall) if (partial.get(hall) or {}).get("day") == day.isoformat() else None
            already = set(part["got"]) if part else set()
            machines = [m for m in machines if m not in already]
            if not machines:  # 前回までに全部取れていた
                done[hall] = day.isoformat()
                partial.pop(hall, None)
                continue
            room = daily_cap - req["n"] - 1  # 記事ページの1回を引いた残り
            if room < 1:
                break
            if len(machines) > room:  # 上限に近いので、台数の少ない機種から落とす
                trimmed += len(machines) - room
                machines = machines[:room]
            time.sleep(HALL_PAUSE + random.random() * 5)
            warm = counted_fetch(url)
            if len(warm.text) < 2000:  # 記事ページが空なら機種ページも空になるので取らない
                print(f"  [{hall}] 記事ページが空なので、この店は次回に回す")
                continue
            base = url.split("?")[0]
            empty = got = 0
            stopped = None
            for m in machines:
                if time_left() <= 0 or req["n"] >= daily_cap:
                    stopped = "time_or_cap"
                    break
                if empty >= MAX_EMPTY:
                    stopped = "empty"
                    break
                time.sleep(PAGE_DELAY)
                resp = counted_fetch(f"{base}?kishu={quote_plus(m)}", referer=url, retries=1)
                items = parse_slump_list(resp.text) if len(resp.text) >= 2000 else []
                empty = 0 if items else empty + 1
                for it in items:
                    rows.append({"hall_name": hall, "play_date": day.isoformat(), "machine_name": m, **it})
                if items:
                    got += 1
                    already.add(m)
                    partial[hall] = {"day": day.isoformat(), "got": sorted(already)}
            print(f"  [{hall}] {day}: {got}/{len(machines)}機種" + (f"(前回までに{len(already) - got}機種)" if part else "")
                  + ("、時間切れか上限のため次回に続きから" if stopped == "time_or_cap" else ""))
            if stopped == "time_or_cap":
                continue  # done にしない(取れた機種は partial に残っているので、次の実行で残りだけ取る)
            if got or (stopped is None and already):
                done[hall] = day.isoformat()
                partial.pop(hall, None)
    except SiteUnavailable as e:
        print(f"! {e}")
    finally:
        if rows:
            pq.write_table(pa.Table.from_pandas(pd.DataFrame(rows), preserve_index=False),
                           SHARDS_DIR / f"slump_{RUN_ID}.parquet", compression="zstd", compression_level=15)
        json.dump(prog, open(PROGRESS_PATH, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"今回: {len(rows)}台日 / 今日の回数 {req['n']} / 上限で落とした機種 {trimmed} / 間の日を取りこぼした店 {skipped_gap}")


if __name__ == "__main__":
    run()

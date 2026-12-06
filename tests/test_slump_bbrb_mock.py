"""スランプグラフの実験(scrape_area_slump.py)と台ごとのBB/RB(scrape_unit_bonus_history.py)を、
みんレポにアクセスせずに試す(2026-12-04)。

- 一時フォルダにスクリプトを写し、作り物のデータ(店・機種・全台一覧・進み具合)を置いて動かす。
- requests.Session.get/post を作り物に差し替え、socket の接続も禁止する(外へは一切出ない)。
- time.time / time.sleep を仮の時計にし、一定間隔(10秒)の待ちは仮の時計を進めるだけにする。
- 確かめること: 1日の回数・上限での打ち切り(台数の少ない機種から落ちる)・期限切れ/開始前/スイッチ0/
  間隔テストの窓で何もしないこと・符号だけの日は取らないこと・BB/RBの範囲(優先地域/地域外/外す店)・
  地域外の店が古い順に回ること・スランプの残り回数を残すこと・ワークフローの順番。

使い方: python3 tests/test_slump_bbrb_mock.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parent.parent
FIXTURE = REPO / "tests" / "fixtures" / "kishu_slump_list.html"
SCRIPTS = sorted(p.name for p in REPO.glob("*.py"))

PRIORITY = ["P1", "P2", "P3", "P4"]          # P3: 差枚が符号だけの日 / P4: 全台一覧がまだ無い
OUTSIDE = [f"O{i}" for i in range(1, 9)]
EXCLUDED = ["X1"]
AT = ["AT_big", "AT_mid", "AT_small", "AT_one"]  # AT_one は各店1台だけ
ART_DATE = "2026-12-03"

HARNESS = r'''
import json, os, runpy, socket, sys, time
from datetime import datetime, timedelta, timezone

def _blocked(*a, **k):
    raise RuntimeError("network access is not allowed in this test")
socket.socket.connect = _blocked
socket.create_connection = _blocked

try:
    _clock = [float(open("clock.txt").read())]   # 実行をまたいで仮の時計を続ける
except OSError:
    _clock = [1_800_000_000.0]
time.time = lambda: _clock[0]
def _sleep(x):
    _clock[0] += max(0.0, float(x))
time.sleep = _sleep

import requests
FIX = open(os.environ["T_FIXTURE"], encoding="utf-8").read()
PAD = "<!--" + "x" * 2500 + "-->"
EMPTY_KISHU = set(filter(None, os.environ.get("T_EMPTY_KISHU", "").split(",")))
calls = []

class R:
    def __init__(self, url, text):
        self.url, self.text, self.status_code = url, text, 200
        self.content = text.encode("utf-8")
        self.headers = {}
        self.encoding = "utf-8"
    def raise_for_status(self):
        pass

def fake_get(self, url, headers=None, timeout=None):
    calls.append(url)
    if "kishu=" in url:
        name = requests.utils.unquote(url.split("kishu=")[1]).replace("+", " ")
        return R(url, "" if name in EMPTY_KISHU else FIX + PAD)
    if "?num=" in url:
        return R(url, "<html><head><title>12/03(木) t | x</title></head><body><table class=\"kishu\"><tr><td>M</td>"
                      "<td>100</td><td>3000</td><td>101%</td></tr></table><table><tr><th>BB</th><th>RB</th></tr>"
                      "<tr><td>5</td><td>6</td></tr></table></body></html>" + PAD)
    return R(url, "<html>article</html>" + PAD)

requests.Session.get = fake_get
requests.Session.post = _blocked

import backfill_minrepo_full as b
NOW = datetime.fromisoformat(os.environ["T_NOW_JST"])
b.jst_now = lambda: NOW.replace(tzinfo=timezone.utc)
script = sys.argv[1]
sys.argv = [script]
try:
    runpy.run_path(script, run_name="__main__")
finally:
    json.dump(calls, open(os.environ["T_CALLS"], "w"))
    open("clock.txt", "w").write(repr(_clock[0] + 60))
'''


def make_sandbox(tmp: Path, exp_overrides=None, budget_total=0, pacing_window=None, slump_progress=None,
                 ub_progress=None):
    for s in SCRIPTS:
        shutil.copy(REPO / s, tmp / s)
    d = tmp / "data"
    (d / "daily_unit_data").mkdir(parents=True)
    rows = []
    for h in PRIORITY[:3] + OUTSIDE + EXCLUDED:
        n = 1
        sign = h == "P3"
        for m, k in [("AT_big", 5), ("AT_mid", 3), ("AT_small", 2), ("AT_one", 1), ("NOT_IN_LIST", 4), ("BONUS_A", 6)]:
            for _ in range(k):
                rows.append({"hall_name": h, "play_date": ART_DATE, "machine_name": m, "unit_number": n,
                             "diff": (1.0 if n % 2 else -1.0) if sign else float(n * 100 - 700), "games": 3000,
                             "site_out_rate": None})
                n += 1
    pd.DataFrame(rows).to_parquet(d / "daily_unit_data" / "2026-12.parquet")
    pd.DataFrame({"machine_name": ["AT_big", "AT_mid", "AT_small", "AT_one", "NOT_IN_LIST", "BONUS_A"],
                  "category": ["at", "at", "at", "at", "at", "bonus"]}).to_parquet(d / "machine_type_lookup.parquet")
    json.dump({"halls": PRIORITY}, open(d / "priority_halls.json", "w"))
    json.dump({"halls": EXCLUDED}, open(d / "excluded_bonus_halls.json", "w"))
    exp = {"start_jst": "2026-12-04T06:00", "end_jst": "2027-02-02T06:00", "daily_cap": 600,
           "halls": PRIORITY, "machines": ["AT_big", "AT_mid", "AT_small", "AT_one"]}
    exp.update(exp_overrides or {})
    json.dump(exp, open(d / "slump_experiment.json", "w"))
    bp = {}
    for i, h in enumerate(PRIORITY + OUTSIDE + EXCLUDED):
        bp[h] = {"latest_article": {"date": ART_DATE, "url": f"https://min-repo.com/{1000 + i}/"}}
    json.dump(bp, open(d / "backfill_progress.json", "w"))
    json.dump({"window": pacing_window or ["2026-12-04T03:20", "2026-12-04T05:50"], "slots": []},
              open(d / "pacing_test_plan.json", "w"))
    if budget_total:
        json.dump({"date": "2026-12-04", "total": budget_total, "hours": {}}, open(d / "minrepo_request_budget.json", "w"))
    if slump_progress:
        json.dump(slump_progress, open(d / "area_slump_progress.json", "w"))
    json.dump(ub_progress or {"hall_article_url": {}, "unit_last_fetched": {}, "values_are_article_dates": True},
              open(d / "unit_bonus_progress.json", "w"))
    (tmp / "harness.py").write_text(HARNESS)


def run(tmp: Path, script: str, now="2026-12-04T09:00", **env):
    calls = tmp / "calls.json"
    e = dict(os.environ, T_FIXTURE=str(FIXTURE), T_NOW_JST=now, T_CALLS=str(calls), PYTHONDONTWRITEBYTECODE="1")
    e.pop("COLLECT_PHASE_DEADLINE", None)
    e.update({k: str(v) for k, v in env.items()})
    p = subprocess.run([sys.executable, "harness.py", script], cwd=tmp, env=e, capture_output=True, text=True)
    if p.returncode != 0:
        raise AssertionError(f"{script} failed:\n{p.stdout}\n{p.stderr}")
    return json.load(open(calls)), p.stdout


def budget(tmp):
    try:
        return json.load(open(tmp / "data" / "minrepo_request_budget.json"))["total"]
    except OSError:
        return 0


def kishu_of(url):
    from urllib.parse import unquote_plus
    return unquote_plus(url.split("kishu=")[1]) if "kishu=" in url else None


def hall_of(url, tmp):
    bp = json.load(open(tmp / "data" / "backfill_progress.json"))
    base = url.split("?")[0]
    for h, s in bp.items():
        if s["latest_article"]["url"] == base:
            return h


CASES = []


def case(f):
    CASES.append(f)
    return f


@case
def slump_normal_day(tmp):
    make_sandbox(tmp)
    calls, out = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    # P1, P2: 記事1回 + 2台以上ある固定機種3つ(AT_one は1台、NOT_IN_LIST は固定外)。P3は符号だけの日、P4は全台一覧が無い
    assert len(calls) == 8, calls
    halls = {hall_of(u, tmp) for u in calls}
    assert halls == {"P1", "P2"}, halls
    for h in ("P1", "P2"):
        ks = [kishu_of(u) for u in calls if hall_of(u, tmp) == h and "kishu=" in u]
        assert ks == ["AT_big", "AT_mid", "AT_small"], ks
    prog = json.load(open(tmp / "data" / "area_slump_progress.json"))
    assert prog["requests"]["n"] == 8 and budget(tmp) == 8, (prog, budget(tmp))
    assert prog["halls"].get("P3") == ART_DATE and "P4" not in prog["halls"], prog
    assert list((tmp / "data" / "area_slump_shards").glob("*.parquet")), "no shard"
    # 同じ日にもう一度動かしても取り直さない
    calls2, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    assert calls2 == [], calls2
    return f"通常の日: {len(calls)}回(P1・P2 各 記事1+機種3、符号だけのP3と全台一覧の無いP4は0)"


@case
def slump_cap_drops_small_machines(tmp):
    make_sandbox(tmp, exp_overrides={"daily_cap": 6})
    calls, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    assert len(calls) == 6, calls
    by_hall = {}
    for u in calls:
        by_hall.setdefault(hall_of(u, tmp), []).append(kishu_of(u))
    lens = sorted(len(v) for v in by_hall.values())
    assert lens == [2, 4], by_hall   # 1店目: 記事+3機種、2店目: 記事+AT_big だけ
    second = [v for v in by_hall.values() if len(v) == 2][0]
    assert second == [None, "AT_big"], second
    calls2, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    assert calls2 == [], calls2      # 同じ日のうちは上限を超えない
    calls3, _ = run(tmp, "scrape_area_slump.py", now="2026-12-05T09:00", AREA_SLUMP_ENABLED=1)
    assert calls3 == [], "記事が新しくなっていない店は取り直さない"
    return "上限6回: 6回で止まり、2店目は台数の多い AT_big だけ(台数の少ない機種から落ちた)。同じ日の2回目は0回"


@case
def slump_counts_real_requests(tmp):
    make_sandbox(tmp, exp_overrides={"daily_cap": 600}, slump_progress={"halls": {}, "requests": {"date": "2026-12-04", "n": 598}})
    calls, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    assert len(calls) == 2, calls
    calls2, _ = run(tmp, "scrape_area_slump.py", now="2026-12-05T00:10", AREA_SLUMP_ENABLED=1)
    assert len(calls2) >= 1, "日付が変わると回数は0から数え直す"
    return "前の実行の回数(598)を引き継いで、残り2回で止まる。日付が変わると数え直す"


@case
def slump_resumes_after_timeout(tmp):
    make_sandbox(tmp)
    allc = []
    for _ in range(12):
        calls, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1, AREA_SLUMP_TIME_BUDGET=35)
        allc += calls
        prog = json.load(open(tmp / "data" / "area_slump_progress.json"))
        if prog["halls"].get("P1") and prog["halls"].get("P2"):
            break
    for h in ("P1", "P2"):
        ks = [kishu_of(u) for u in allc if hall_of(u, tmp) == h and "kishu=" in u]
        assert sorted(ks) == ["AT_big", "AT_mid", "AT_small"], (h, ks)   # 同じ機種を2回取らない
    warms = sum("kishu=" not in u for u in allc)
    assert warms > 2, allc
    assert not prog.get("partial"), prog
    return f"時間切れで途中までの店は次の実行で残りの機種だけ取る(機種ページは各店3回ずつ、記事ページ{warms}回)"


@case
def slump_off_cases(tmp):
    res = []
    for label, env, now, kw in [
        ("スイッチ0", {"AREA_SLUMP_ENABLED": 0}, "2026-12-04T09:00", {}),
        ("スイッチ未設定", {}, "2026-12-04T09:00", {}),
        ("開始前", {"AREA_SLUMP_ENABLED": 1}, "2026-12-04T05:59", {"pacing_window": ["2026-12-01T00:00", "2026-12-01T01:00"]}),
        ("間隔テストの窓", {"AREA_SLUMP_ENABLED": 1}, "2026-12-10T04:00", {"pacing_window": ["2026-12-10T03:20", "2026-12-10T05:50"]}),
        ("期限の直前", {"AREA_SLUMP_ENABLED": 1}, "2027-02-02T05:59", {}),
        ("期限ちょうど", {"AREA_SLUMP_ENABLED": 1}, "2027-02-02T06:00", {}),
        ("期限後", {"AREA_SLUMP_ENABLED": 1}, "2027-03-01T09:00", {}),
    ]:
        t = tmp / label
        t.mkdir()
        make_sandbox(t, **kw)
        env2 = dict(env)
        if "AREA_SLUMP_ENABLED" not in env2:
            os.environ.pop("AREA_SLUMP_ENABLED", None)
        calls, out = run(t, "scrape_area_slump.py", now=now, **env2)
        expect_run = label == "期限の直前"
        assert (len(calls) > 0) == expect_run, (label, calls, out)
        res.append(f"{label}={len(calls)}回")
    return "止まる側: " + " / ".join(res)


@case
def bbrb_scopes_and_exclusion(tmp):
    make_sandbox(tmp)
    calls_p, _ = run(tmp, "scrape_unit_bonus_history.py", UNIT_BONUS_SCOPE="priority", UNIT_BONUS_TIME_BUDGET=10000)
    hp = {hall_of(u, tmp) for u in calls_p}
    assert hp == {"P1", "P2", "P3"}, hp     # P4 は全台一覧に無い(対象の台が無い)
    calls_o, _ = run(tmp, "scrape_unit_bonus_history.py", UNIT_BONUS_SCOPE="outside", UNIT_BONUS_TIME_BUDGET=100000)
    ho = {hall_of(u, tmp) for u in calls_o}
    assert ho == set(OUTSIDE), ho
    assert not any(hall_of(u, tmp) == "X1" for u in calls_p + calls_o), "外した店を取った"
    # BB/RB の対象は bonus/art の機種だけ(BONUS_A 6台)
    n_units = sum("?num=" in u for u in calls_o)
    assert n_units == 6 * len(OUTSIDE), n_units
    return (f"優先地域だけ {len(calls_p)}回(3店) / 地域外だけ {len(calls_o)}回(8店×(記事1+6台))。"
            "外す店 X1 は0回")


@case
def bbrb_outside_rotates_oldest_first(tmp):
    # 地域外8店。前回取れた日をばらばらにしておき、時間切れで2〜3店ずつしか回れないときの順番を見る
    last = {"O1": "2026-11-20", "O2": "2026-11-10", "O3": "2026-11-15", "O4": None, "O5": "2026-11-12",
            "O6": "2026-11-18", "O7": "2026-11-11", "O8": "2026-11-22"}
    ulf = {}
    for h, v in last.items():
        if v:
            for n in range(1, 30):
                ulf[f"{h}|{n}"] = v
    make_sandbox(tmp, ub_progress={"hall_article_url": {}, "unit_last_fetched": ulf, "values_are_article_dates": True})
    order = []
    for _ in range(6):
        # 1店あたり 店の間15〜20秒 + 7回×10秒 ≒ 90秒。200秒なら2〜3店で時間切れ
        calls, _ = run(tmp, "scrape_unit_bonus_history.py", UNIT_BONUS_SCOPE="outside", UNIT_BONUS_TIME_BUDGET=200)
        seq = []
        for u in calls:
            h = hall_of(u, tmp)
            if not seq or seq[-1] != h:
                seq.append(h)
        order.append(seq)
    flat = [h for s in order for h in s]
    first_seen = list(dict.fromkeys(flat))
    expect = ["O4", "O2", "O7", "O5", "O3", "O6", "O1", "O8"]
    assert first_seen == expect, order
    # 2回以上出てくるのは、時間切れで途中までになった店の続きだけ(続けて出る)
    for h in set(flat):
        idx = [i for i, x in enumerate(flat) if x == h]
        assert idx == list(range(idx[0], idx[0] + len(idx))), order
    assert order[-1] == [], "全部取り終えたら取らない"
    return ("地域外は古い順: " + " | ".join("→".join(s) or "(なし)" for s in order)
            + "(取ったことのない O4 が先。途中で時間切れの店は次の回に続きから。全部済んだら0回)")


@case
def bbrb_outside_leaves_slump_reserve(tmp):
    make_sandbox(tmp, budget_total=6000 - 8 - 3)
    calls, out = run(tmp, "scrape_unit_bonus_history.py", UNIT_BONUS_SCOPE="outside", UNIT_BONUS_TIME_BUDGET=100000,
                     AREA_SLUMP_ENABLED=1)
    # スランプの見込み = 未処理の店4つ×(1+4機種)=20 → 上限まで残り11 < 20 なので地域外は取らない
    assert calls == [], (calls, out)
    calls2, _ = run(tmp, "scrape_area_slump.py", AREA_SLUMP_ENABLED=1)
    assert len(calls2) == 8, calls2
    return "1日の上限の残りがスランプの見込みより少ないとき、地域外のBB/RBは0回で止まり、スランプは取れた"


@case
def workflow_order(tmp):
    import yaml  # noqa: F401  (pyyaml がなければこの確認は飛ばす)
    y = yaml.safe_load(open(REPO / ".github" / "workflows" / "backfill.yml"))
    steps = y["jobs"]["backfill"]["steps"]
    names = [s.get("run", "") + " " + json.dumps(s.get("env", {})) for s in steps]
    idx = lambda k: next(i for i, n in enumerate(names) if k in n)
    a = idx("backfill_minrepo_full.py")
    p = idx('"UNIT_BONUS_SCOPE": "priority"')
    s = idx("scrape_area_slump.py")
    o = idx('"UNIT_BONUS_SCOPE": "outside"')
    assert a < p < s < o, (a, p, s, o)
    for i in (a, p, s, o):
        assert steps[i].get("if") == "steps.slot.outputs.skip != 'true'", steps[i]
    assert y["jobs"]["backfill"]["env"]["AREA_SLUMP_ENABLED"] == "1"
    return "ワークフロー: 全台データ → 優先地域BB/RB → スランプ → 地域外BB/RB。どれも間隔テストの窓では止まる"


def main():
    base = Path(tempfile.mkdtemp(prefix="mocktest_"))
    ok = True
    try:
        for f in CASES:
            t = base / f.__name__
            t.mkdir()
            try:
                print(f"OK   {f.__name__}: {f(t)}")
            except ModuleNotFoundError as e:
                print(f"SKIP {f.__name__}: {e}")
            except Exception as e:  # noqa: BLE001
                ok = False
                print(f"FAIL {f.__name__}: {textwrap.shorten(str(e), 1500)}")
    finally:
        shutil.rmtree(base, ignore_errors=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

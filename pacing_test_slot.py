"""決めた時刻に間隔の短時間テスト(pacing_quick_test.py)を走らせる(2026-12-03)。

backfill.yml の最初に動く。data/pacing_test_plan.json の「窓」の時間内なら:
- 時刻を過ぎていて、まだ済んでいないテストがあれば1つ走らせて「済」にする(休止中なら走らせず、次の実行で試す)
- 窓の中ではいつもの収集を止める(GITHUB_OUTPUT に skip=true)。テストに他のアクセスが混ざらないようにするため
窓の外なら何もしない(skip=false)。
理由: 2026-12-03夜(22〜23時台)のテストは、1秒でも3秒でも最初の1回から断られた(混む時間帯は相手が自動のアクセスを通さない)。
断られずに取り続けられる間隔は、相手が落ち着いている明け方に測る。
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import backfill_minrepo_full as b

PLAN = b.DATA_DIR / "pacing_test_plan.json"
JST = timezone(timedelta(hours=9))


def out(skip: bool):
    p = os.environ.get("GITHUB_OUTPUT")
    if p:
        with open(p, "a") as f:
            f.write(f"skip={'true' if skip else 'false'}\n")
    print("いつもの収集:", "止める(テストの時間帯)" if skip else "動かす")


def main():
    try:
        plan = json.loads(PLAN.read_text())
    except Exception:
        return out(False)
    now = datetime.now(JST)
    w0, w1 = (datetime.fromisoformat(x).replace(tzinfo=JST) for x in plan["window"])
    if not (w0 <= now <= w1):
        return out(False)
    for s in plan["slots"]:
        if s.get("done"):
            continue
        if datetime.fromisoformat(s["jst"]).replace(tzinfo=JST) > now:
            break
        if b.site_cooldown_until():
            print("休止中なので、このテストは次の実行で試す:", s)
            break
        print("テストを走らせる:", s)
        env = dict(os.environ, TEST_INTERVAL=str(s["interval"]), TEST_MAX_REQUESTS=str(s["max"]))
        subprocess.run([sys.executable, "-u", "pacing_quick_test.py"], env=env, check=False)
        s["done"] = now.isoformat(timespec="minutes")
        PLAN.write_text(json.dumps(plan, ensure_ascii=False, indent=1))
        break
    out(True)


if __name__ == "__main__":
    main()

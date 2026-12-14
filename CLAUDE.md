# minrepo-backfill: 公開データの収集

GitHub Actions(`.github/workflows/`)で定期的に動く収集スクリプト群。

## 必ず守ること
- **相手サイトの負担を最小限にするのが最優先。** みんレポ(min-repo.com)へのアクセスの決まりは `ACCESS_POLICY.md`(上限・間隔・休止・一定間隔の試験)。
  取得を増やす変更は、上限の中での割り振りを先に決めてから行う。
- robots.txt と利用規約を守る。ブロックされた後の IP変更・プロキシ・並列での回り込みはしない。
- みんレポへのアクセスは必ず `backfill_minrepo_full.fetch()` / `_get()` を通す(上限・休止・一定間隔・記録が共通で効く)。
- ここは公開リポジトリ。個人情報や、収集以外の事情は書かない。

## 変更のしかた
- 外部サイトに関わる変更は、先にアクセスせずに試す(`_get` やセッションを差し替えたモックで動きを確認)。出した後は
  `data/minrepo_fetch_log/`(アクセスごとの記録)・`data/minrepo_cooldown_history.jsonl`(休止の経過)・`data/minrepo_pacing.json`(間隔の試験)で確かめる。
- リモートは「自動履歴圧縮」で履歴が作り直される。作業は `git fetch` → `origin/main` から作ったブランチで行い、
  `git pull --rebase origin main` → `git push origin HEAD:main`。`git reset --hard` は使わない。
- コミットは `-c user.name=ssptvictory -c user.email=ssptvictory@users.noreply.github.com`。

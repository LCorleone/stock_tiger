#!/bin/bash
# 代码走 git，数据库(gzip后约35MB)走 GitHub Releases（git单文件限100MB，db原始150MB+）
# 用法: ./sync.sh push   —— 抓完数据后推送代码+快照+数据库（本机）
#       ./sync.sh pull   —— 新机器/其他机器同步全部数据
#       FORCE=1 ./sync.sh push  —— 本地数据旧于远端时仍强制覆盖（确认要回退才用）
set -e
cd "$(dirname "$0")"

case "$1" in
push)
  # 推送前校验本地库：存在且有数据，防止把空库/被误删的库推上去覆盖远端
  if [ ! -s lhb.db ]; then
    echo "错误: lhb.db 不存在或为空，拒绝推送" >&2
    exit 1
  fi
  N=$(sqlite3 lhb.db "SELECT COUNT(*) FROM stocks" 2>/dev/null || echo 0)
  if [ "$N" -eq 0 ]; then
    echo "错误: lhb.db 内无 stocks 数据（空库或损坏），拒绝推送" >&2
    exit 1
  fi

  TAG="data-$(date +%Y%m%d)"
  git add -A && git commit -m "sync $(date +%F)" || true   # 无变化自动跳过
  git push

  # 防倒退：本地最新交易日不得早于远端最新快照 tag，避免旧数据机器覆盖新机器
  LOCAL_MAX=$(sqlite3 lhb.db "SELECT MAX(trade_date) FROM stocks" | tr -d '-')
  REMOTE_TAG=$(gh release list --json tagName --jq 'sort_by(.tagName) | last | .tagName // empty')
  if [ -n "$REMOTE_TAG" ] && [ "$FORCE" != "1" ] && [[ "data-$LOCAL_MAX" < "$REMOTE_TAG" ]]; then
    echo "错误: 本地最新交易日 $LOCAL_MAX 旧于远端最新快照 $REMOTE_TAG，拒绝覆盖" >&2
    echo "      确认要回退覆盖请用: FORCE=1 ./sync.sh push" >&2
    exit 1
  fi

  TMP=$(mktemp -d)
  trap 'rm -rf "$TMP"' EXIT
  sqlite3 lhb.db "VACUUM;" 2>/dev/null || true
  # 先取一致性快照再压缩：避免并发写库时 gzip 到正在写入的活文件产出撕裂快照；
  # gzip -c 保留源库（-f 会删掉 lhb.db）
  sqlite3 lhb.db ".backup '$TMP/lhb.bak'"
  gzip -9 -c "$TMP/lhb.bak" > lhb.db.gz

  # tag 已存在则覆盖上传资产，否则新建 release：显式判断，不用静默兜底
  # （避免 create 因网络等原因失败被误当"tag 已存在"而吞掉）
  if gh release view "$TAG" >/dev/null 2>&1; then
    gh release upload "$TAG" lhb.db.gz --clobber
  else
    gh release create "$TAG" lhb.db.gz --title "数据库快照 $TAG" --notes "自动同步"
  fi
  echo "推送完成: 代码(git) + 数据库($TAG)"
  ;;
pull)
  git pull --ff-only
  # 取 tag 最大的快照（data-YYYYMMDD 字典序=时间序），而非最近创建的
  LATEST=$(gh release list --json tagName --jq 'sort_by(.tagName) | last | .tagName // empty')
  if [ -z "$LATEST" ]; then
    echo "错误: 远端无 release 数据库快照" >&2
    exit 1
  fi
  gh release download "$LATEST" -p lhb.db.gz --clobber
  # 解压到临时文件，完整性校验通过后再原子替换，避免中断/半包留下截断库
  TMPDB=$(mktemp lhb.db.XXXXXX)
  if ! gunzip -c lhb.db.gz > "$TMPDB"; then
    echo "错误: lhb.db.gz 解压失败" >&2
    rm -f "$TMPDB"
    exit 1
  fi
  CHK=$(sqlite3 "$TMPDB" "PRAGMA integrity_check;" 2>&1)
  if [ "$CHK" != "ok" ]; then
    echo "错误: 下载数据库完整性校验失败: $CHK" >&2
    rm -f "$TMPDB"
    exit 1
  fi
  mv "$TMPDB" lhb.db
  echo "同步完成: 数据库 $LATEST（$(date -r lhb.db '+%F %T')）"
  ;;
*)
  echo "用法: ./sync.sh push|pull（push 防倒退强制覆盖: FORCE=1 ./sync.sh push）"; exit 1 ;;
esac

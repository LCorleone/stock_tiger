#!/bin/bash
# 代码走 git，数据库(gzip后约35MB)走 GitHub Releases（git单文件限100MB，db原始150MB+）
# 用法: ./sync.sh push   —— 抓完数据后推送代码+快照+数据库（本机）
#       ./sync.sh pull   —— 新机器/其他机器同步全部数据
set -e
cd "$(dirname "$0")"

case "$1" in
push)
  TAG="data-$(date +%Y%m%d)"
  git add -A && git commit -m "sync $(date +%F)" || true   # 无变化自动跳过
  git push
  sqlite3 lhb.db "VACUUM;" 2>/dev/null || true
  gzip -9 -f lhb.db
  gh release create "$TAG" lhb.db.gz --title "数据库快照 $TAG" --notes "自动同步" 2>/dev/null \
    || gh release upload "$TAG" lhb.db.gz --clobber
  echo "推送完成: 代码(git) + 数据库($TAG)"
  ;;
pull)
  git pull --ff-only
  LATEST=$(gh release list --json tagName --jq '.[0].tagName')
  gh release download "$LATEST" -p lhb.db.gz --clobber
  gunzip -f lhb.db.gz
  echo "同步完成: 数据库 $LATEST（$(date -r lhb.db '+%F %T')）"
  ;;
*)
  echo "用法: ./sync.sh push|pull"; exit 1 ;;
esac

#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# 牧笛一键安装 · 引导文件（对外分发地址 https://shepherd-flow.io/flute/install.sh）
#
# 这个文件**不含任何安装逻辑**，只做两件事：
#   1. 取「当前 main」的安装器（git clone --depth 1）
#   2. 把它原样执行，参数与退出码透传（含 --repo-url）
# ⇒ 单一真源始终是仓库里的 scripts/install.sh，本文件不会与实现漂移。
#
# 用法（一条命令）：
#   curl -fsSL https://shepherd-flow.io/flute/install.sh | bash
#   curl -fsSL https://shepherd-flow.io/flute/install.sh | bash -s -- --host 0.0.0.0
#
# 仓库来源：默认 git@github.com:shepherd-io/shepherd-flute.git
#   （私有仓，需目标机有读权限：只读 deploy key 或已授权密钥）
#   可用环境变量 FLUTE_REPO_URL 覆盖（内网地址 / 本地路径 / https 均可）——
#   这也是「先取不到、后用内网源重试」和本仓自测打桩的入口。
#
# 退出码：安装器的 0 / 1 / 2 原样透传；只有「取仓库失败」由本文件判为 1。
#   0 = 安装成功；1 = 取仓库失败或安装失败；2 = 安装器判定的用法 / 环境错误
# ─────────────────────────────────────────────────────────────────────────────
set -uo pipefail

#: 对外分发地址（只说「怎么重试」，不含任何安装逻辑）
FLUTE_INSTALL_URL_DEFAULT="https://shepherd-flow.io/flute/install.sh"
REPO="${FLUTE_REPO_URL:-git@github.com:shepherd-io/shepherd-flute.git}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/flute-bootstrap.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT

printf '🎵 牧笛引导 · 取仓库 %s 的当前 main 安装器…\n' "$REPO" >&2
if ! git clone --quiet --depth 1 --branch main --single-branch "$REPO" "$TMP/repo"; then
  printf '⛔ 取仓库失败：%s（网络不可达 / 地址错误 / 无读权限）\n' "$REPO" >&2
  printf '   可重试（同一条命令即可，引导文件本身可重复执行）:\n' >&2
  printf '     curl -fsSL "%s" | bash\n' "${FLUTE_INSTALL_URL_DEFAULT}" >&2
  printf '   内网 / 镜像来源:\n' >&2
  printf '     curl -fsSL "%s" | FLUTE_REPO_URL=<可达仓库地址> bash\n' "${FLUTE_INSTALL_URL_DEFAULT}" >&2
  exit 1
fi

rc=0
bash "$TMP/repo/scripts/install.sh" --repo-url "$REPO" "$@" || rc=$?
exit "$rc"

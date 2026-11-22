#!/usr/bin/env python3
"""由环境变量表生成 / 校验 `.env.example` · regenerate env example
=====================================================================

用法 / usage:
    python3 scripts/gen_env_example.py          # 生成（写入仓库根 .env.example）
    python3 scripts/gen_env_example.py --check  # 只校验是否漂移（CI 用，漂移则退出码 1）

真源是 `onboarding.py` 的 `ENV_VARS`（同一份表也随 `GET /api/v1/onboarding` 的
`env[]` 下发）。手改 `.env.example` 会被 `--check` 与
`tests/test_onboarding.py` 同时抓回来 —— 两处不一致时，错的一定是文档。
"""

import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

import onboarding  # noqa: E402

TARGET = os.path.join(REPO_ROOT, ".env.example")


def main(argv) -> int:
    check_only = "--check" in argv or "-c" in argv
    content = onboarding.render_env_example()

    old = None
    if os.path.exists(TARGET):
        with open(TARGET, encoding="utf-8") as f:
            old = f.read()

    if old == content:
        print("✅ .env.example 与环境变量表一致 / in sync")
        return 0

    if check_only:
        print("❌ .env.example 与环境变量表不一致（手改过，或表改了没重生成）")
        print("   修复：python3 scripts/gen_env_example.py")
        return 1

    with open(TARGET, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"✍️  已更新 .env.example（{len(onboarding.ENV_VARS)} 个变量）")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

#!/usr/bin/env python3
"""由协议真源生成 / 校验派生产物 · regenerate derived protocol artifacts
=========================================================================

用法 / usage:
    python3 scripts/gen_protocol_artifacts.py          # 生成（写入 spec/derived/）
    python3 scripts/gen_protocol_artifacts.py --check  # 只校验是否漂移（CI 用，漂移则退出码 1）

真源是 `spec/protocol.yaml`；本脚本把「一处改，四处同步」里的两处落盘：

    spec/derived/mcp_tool_schema.json    ← MCP 工具 schema
    spec/derived/conformance_cases.json  ← conformance 用例（可由测试回放）
    spec/derived/summary.json            ← 指纹 / 类型集 / CLI choices 速查

另外两处（服务端校验、CLI choices）在运行时直接 import protocol_spec，
不做落盘以免二次真源。
"""

import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from protocol_spec import DERIVED_DIR, get_spec  # noqa: E402


def main(argv) -> int:
    check_only = "--check" in argv or "-c" in argv
    spec = get_spec()
    artifacts = spec.derived_artifacts()
    os.makedirs(DERIVED_DIR, exist_ok=True)

    drift, written = [], []
    for name, content in sorted(artifacts.items()):
        path = os.path.join(DERIVED_DIR, name)
        old = None
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                old = f.read()
        if old == content:
            continue
        if check_only:
            drift.append(name)
            continue
        with open(path, "w", encoding="utf-8") as f:
            f.write(content)
        written.append(name)

    print(f"spec/protocol.yaml · protocol {spec.version} · fingerprint {spec.fingerprint}")
    if check_only:
        if drift:
            print("❌ 派生产物与真源不一致 / derived artifacts are stale:")
            for name in drift:
                print(f"   - spec/derived/{name}")
            print("   修复：python3 scripts/gen_protocol_artifacts.py")
            return 1
        print("✅ 派生产物与真源一致 / derived artifacts in sync")
        return 0
    if written:
        print("✍️  已更新 / updated: " + ", ".join(written))
    else:
        print("✅ 无变化 / nothing to do")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

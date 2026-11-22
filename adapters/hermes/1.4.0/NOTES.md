summary: 契约驱动自描述：类型/状态机/别名/feedback 上限由入站 hello 派生，出站类型不匹配绝不静默降级。

# 1.4.0 · 契约驱动自描述

- 入站首帧 `hello` → 回 `hello_ack` → 服务端回算差集（`protocol_status`）：消息类型集、
  状态机、别名与 feedback 上限全部从服务端契约派生，工具说明随之刷新
- 出站类型不匹配**绝不静默降级**：能报错的降级续跑（DEGRADED），不能报错的硬失败（MISMATCH）
- 服务端不可达时用内置兜底契约（4.5.0）自述，`/api/v1/diagnose` 仍可判读
- 工具进度上报（`agent_progress`）与投递归属声明（`flute_send action='declare'`）随本版提供

装法见 `install.sh` 与仓库 `docs/adapter-distribution.md`；装完重启网关生效。

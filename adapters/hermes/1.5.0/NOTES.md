summary: 授权卡片：内核的审批提示发成本会话的授权对象（`POST …/approvals`），人的决策经 `approval_result` 控帧交回内核解铃。

# 1.5.0 · 授权卡片（审批提示出站 + 决策控帧入站）

- **出站**：实现 `_send_exec_approval_prompt`（基类模板方法），把内核的审批提示发到
  **本会话**的授权对象：`POST /api/v1/conversations/{cid}/approvals`，`actions` 原样带上
  （`(label, choice, style)` → `{label, choice, style}`，空 style 归一成 `default`，
  按服务端上限先裁剪：标题 120 / 正文 2000 / 按钮 4 个 / 文案 40 字）。
  发出即返回，**不阻塞**——等待由内核 `resolve_gateway_approval` 完成。
- **入站**：WS 控制帧 `{"type":"approval_result", …}` ⇒ `resolve_gateway_approval()`，
  按发卡时记下的 `session_key` + `request_id` 精确解铃（取不到则退回 FIFO）。
- **fail-closed**：`status=expired` 按 `deny` 交回（超时 ≠ 放行）；取值认不出也按 `deny`；
  未知 `approval_id`（内核重启后表空 / 卡片来自别的进程）只记 warn 并丢弃，**不断连接**。
- **不猜会话**：认不出 conversation_id 就**不发**卡片（返回失败 ⇒ 网关退回同聊天的
  纯文本 `/approve` 提示），避免把某人的执行授权卡投给别人。
- **能力声明**：`hello_ack.capabilities`（加法键，老服务端忽略）+ `describe_contract()`
  的同名字段；内核侧由 `supports_exec_approval_buttons()` 判定走卡片路径。

装法见 `install.sh` 与仓库 `docs/adapter-distribution.md`；装完重启网关生效。

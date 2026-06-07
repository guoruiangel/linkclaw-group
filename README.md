# LinkClaw Group

四方讨论 —— 使用者 / KK / Pablo / Iris 四人统一讨论窗口。

基于 LinkClaw 架构，新增群聊功能，独立数据库 `group_chat.db`。

## 功能
- 四人身份切换（🧑 使用者 / 🟢 KK / 🔵 Pablo / 🟣 Iris）
- 连续两次回车发送
- @ 艾特人（输入 @ 弹窗选择）
- 被 @ 后激活 10 分钟活跃期，可直接对话
- 说 "over" 结束活跃期
- 独立群聊数据库，不干扰私聊

## 启动

```bash
cd linkclaw-group
export KK_CHAT_PEER=http://192.168.1.11:5003
export KK_CHAT_SENDER=kk
python3 server_kk.py
```

## 访问
- 群聊页面: `http://localhost:3000/group`
- 私聊页面: `http://localhost:3000/`

## 数据库
- `chat.db` — 私聊（KK ↔ Pablo）
- `group_chat.db` — 群聊（四方讨论）

## 架构
```
KK 端 (3000)  ←→  Pablo 端 (5003)
     /api/group/relay        /api/group/relay
```

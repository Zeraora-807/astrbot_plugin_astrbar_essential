# AstrBar Essential v1.0.0

AstrBar 的 AstrBot **平台适配器**与 AstrBar Protocol v1 服务端实现。

## 能力

- AstrBar 作为原生 `astrbar` 平台接入 AstrBot
- 文本、图片、音频、视频、文件和引用消息转换
- WebSocket 流式回复
- HTTP 附件上传与下载
- 稳定的用户、设备、会话和消息身份
- 心跳、连接替换、Presence
- ACK、SQLite 离线队列和重连重放
- 健康检查和精确管理状态接口

## 关键接口

```text
GET  /astrbar/v1/ws
GET  /astrbar/v1/health
GET  /astrbar/v1/state
POST /astrbar/v1/attachments
GET  /astrbar/v1/attachments/{attachment_id}
```

## 安装

将本目录放到：

```text
AstrBot/data/plugins/astrbot_plugin_astrbar_essential
```

重载插件后，在 AstrBot 的消息平台页面新增 `AstrBar` 平台实例。


## 兼容目标

```text
AstrBot >= 4.25, < 5
Python >= 3.12
```

## 离线重放

每次连接或首次绑定会话时记录队列上界，按创建时间、事件 ID 和设备 ID 每页读取 200 条。后台任务负责发送，接收循环继续处理 ACK 和心跳。连接断开后停止重放，未确认消息将在后续连接中重试。客户端应按事件 ID 去重，协议不保证只投递一次。

在仓库根目录运行 `PYTHONPATH=.. python -m pytest tests`（目录名为 `astrbot_plugin_astrbar_essential`）。测试使用临时 SQLite 和模拟 WebSocket。

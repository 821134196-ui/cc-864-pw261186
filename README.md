# 配置下发服务：分批确认、兼容性冻结与能力覆盖门禁

一个零第三方 Python 依赖的可运行示例。服务维护客户端声明、分批交付、带来源的 ACK、撤销名单、回滚目标和 SSE 实时仪表盘。

## 运行

```bash
cd /workspace
PORT=8000 python3 -m config_delivery
# 打开 http://127.0.0.1:8000
```

运行测试：

```bash
python3 -m unittest discover -s tests -v
```

仅使用 Python 标准库；前端是原生 HTML/CSS/JS + `EventSource`，不需要构建。

## 页面操作路径

1. **实时切换声明版本**：在“客户端声明与实时状态”表中修改任意实例的版本下拉框或能力勾选；变更立即 POST 到服务并通过 SSE 刷新所有面板。
2. **正常分批发布**：点击“开始第一批” → “模拟本批兼容实例全部 ACK”或逐实例“发送 ACK” → “确认并推进下一批”。所有批次确认后，安全门禁通过才能发布 v3。
3. **中途不兼容**：点击顶部“中途不兼容”。场景会在 control 批次已下发且 `control-1` 已 ACK 后，把 `control-2` 实时改报为 v1；服务立即：
   - 冻结当前/后续批次；
   - 撤销 v3；
   - 确定回滚目标 v2；
   - 拒绝 v3 的迟到 ACK。
4. **断线重连保护**：该场景预置 `reporting-1` 断线。点击该行的“重连并拉取”，服务返回 v2 和 `action: rollback`，并明确记录“拒发已撤销的 v3”。
5. **查看确认来源**：底部审计表展示每条 ACK 的客户端、分组、ACK 时版本/能力快照、IP、User-Agent、渠道和请求号。
6. **策略反例**：
   - “多数确认反例”：10/16 ACK，严格多数通过，但支付关键组和不兼容实例被总数掩盖。
   - “关键组全确认反例”：8 个关键组实例全部 ACK，但 8 个非关键长尾零确认，且 `routing-v2` 缺少 edge 来源组验证。

## 核心 API

```bash
# 全量状态（包含 gate 策略计算）
curl http://127.0.0.1:8000/api/state

# SSE 变更通知
curl -N http://127.0.0.1:8000/api/events

# 客户端改报自己能理解的 schema 版本和能力
curl -X POST http://127.0.0.1:8000/api/clients/control-2/declaration \
  -H 'Content-Type: application/json' \
  -d '{"schemaVersion":1,"capabilities":[]}'

# 真实 Agent 发送 ACK；服务端记录来源 IP / UA
curl -X POST http://127.0.0.1:8000/api/clients/canary-1/ack \
  -H 'Content-Type: application/json' \
  -d '{"channel":"ci-agent"}'

# 断线客户端重连并获取下一份配置
curl -X POST http://127.0.0.1:8000/api/clients/reporting-1/reconnect \
  -H 'Content-Type: application/json' -d '{}'
```

其他状态机接口：

- `POST /api/rollouts/start`
- `POST /api/rollouts/ack-batch`
- `POST /api/rollouts/advance`
- `POST /api/rollouts/publish`
- `POST /api/rollouts/rollback`
- `POST /api/scenarios/load`，body：`{"scenario":"happy|mid-incident|majority-trap|critical-trap"}`

## 关键领域规则

### 1. 客户端声明

每个客户端保存：

- `declaredSchemaVersion`：能理解的配置 schema；
- `declaredCapabilities`：能支持的依赖能力；
- `online`：连接状态；
- `installedConfigVersion`：当前已安装/确认的配置。

v3 的兼容性不是只看版本号：

```text
declaredSchemaVersion >= 3
并且 routing-v2、atomic-quota 均在 declaredCapabilities 中
```

### 2. 冻结与回滚目标

发布中一旦发现当前或后续范围内的实例不兼容：

1. rollout 进入 `frozen`；
2. 当前批次标记 `blocked`，后续未开始批次标记 `frozen`；
3. v3 进入配置撤销名单；
4. 回滚目标优先取发布前的 `activeSafeVersion`，并验证它不是目标版本、未被撤销；
5. 若首选缺失，则选择最高 schema 的 `knownGood/stable` 配置；
6. 冻结后 v3 ACK 会被拒绝。

### 3. 重连不能拿到撤销版本

`_next_config_locked()` 首先检查目标版本是否在 `revokedVersions` 中。命中时不允许继续下发目标版本，而是返回回滚目标：

```json
{
  "clientId": "reporting-1",
  "configVersion": "v2",
  "action": "rollback",
  "notServedVersion": "v3",
  "reason": "target_version_revoked"
}
```

该决策同时写入拉取时间线。生产实现中应把撤销名单和期望版本持久化，并让 Agent 使用单调游标/版本向量防止缓存旧指令重放。

### 4. 发布门禁

安全门禁是以下条件的合取：

- ACK 数超过严格多数底线；
- 每个关键分组的**全部成员**都已 ACK；
- 所有当前声明对 v3 兼容；
- 每个配置依赖能力达到要求的 ACK 覆盖率；
- 每个能力的 `ownerGroups` 都有 ACK 来源；
- rollout 未冻结且目标版本未撤销。

能力来源组示例：

| 能力 | 含义 | 必须出现 ACK 来源的组 |
|---|---|---|
| `routing-v2` | v2 路由表达式 | canary、control、edge |
| `atomic-quota` | 原子配额计数 | payment、data |

总 ACK 数高，只能说明很多实例确认了；如果这些 ACK 不来自能力持有/接入组，就不能证明对应依赖被验证。

## 两种聚合策略分别会误放行什么？

### 只比较多数确认

会被高分母淹没：

- 某个关键分组零确认或只有少量确认；
- 少数但关键的支付/数据实例版本过低或缺少能力；
- 未 ACK 的离线、断线、沉默实例；
- ACK 都来自不持有某项配置依赖的客户端，导致能力覆盖为零或不足。

示例：`majority-trap` 中 10/16 = 62.5%，严格多数通过；但 payment 组未全员确认，`payment-2` 已改报 v2 且缺少 v3 能力。多数规则会把 v3 误全量放行到这个不兼容关键实例。

### 只看“关键分组全部确认”

如果“全部确认”指关键组**全员 ACK**，它仍会漏掉：

- 非关键分组中的长尾、边缘节点、报表节点；
- 断线后尚未回归的客户端；
- 只由非关键分组持有或接入的能力依赖；
- 非关键分组上的容量、网络、插件或异构版本问题。

示例：`critical-trap` 中 8 个关键组成员全部 ACK，但 edge/reporting 的 8 个实例均未确认；`routing-v2` 缺少 edge 来源组验证。关键组全员规则会误放行整个非关键长尾。

如果系统把“关键分组全部确认”实现成“每个关键组至少有一个代表 ACK”，问题更大：它还会把同组内未升级、未 ACK、缺少能力或不兼容的其余实例一起代表掉。仪表盘把这种“代表制”单独列为一张策略卡。

因此正确门禁不是在“多数”和“关键组”之间二选一，而是：

```text
总确认底线
AND 关键失败域全员确认
AND 每个配置依赖能力的来源组/覆盖率满足要求
AND 无撤销、无当前不兼容声明
```

## 代码结构

```text
config_delivery/
  domain.py    # 兼容性、分组、能力覆盖、策略误放行计算
  service.py   # 线程安全状态、rollout 状态机、冻结/回滚/重连不变量
  server.py    # stdlib HTTP JSON API + SSE + 静态文件
  web/         # 原生实时仪表盘
tests/
  test_delivery.py
```

## 生产化时还需要补什么

当前状态保存在进程内，便于零依赖演示。真实环境建议增加：

- SQLite/PostgreSQL 持久化 rollout、ACK、撤销名单和 outbox；
- Agent 身份认证、mTLS/签名配置和防重放版本号；
- 配置 checksum/签名校验及 ACK 中的应用结果、健康指标；
- 跨实例 SSE 总线（Redis/NATS/Kafka）；
- 分批暂停、灰度指标、错误率/SLO 自动回滚；
- 不可变审计日志和确认来源签名验证。

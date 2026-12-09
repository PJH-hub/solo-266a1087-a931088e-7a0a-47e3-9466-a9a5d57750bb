# 录波派单与队列切流服务

变电站采集端持续上报故障录波单，解算端按租期领单并回填跳闸等级；运维可在
**不停写、不丢在途单** 的前提下把派单流量从旧消息队列切到新队列，切流完成
后旧队列容器可直接停掉，积压单与在途单仍能重派结单。

## 组成（5 个独立容器）

| 容器 | 镜像 | 角色 |
|---|---|---|
| `gsb-dispatch` | 自建 `dispatch/` | 派单 HTTP 服务（Flask + gunicorn，单进程 16 线程） |
| `gsb-db` | `postgres:16-alpine` | 订单状态的唯一事实源 |
| `gsb-mq-old` | `redis:7-alpine` | 旧消息队列（初始当前队列） |
| `gsb-mq-new` | `redis:7-alpine` | 新消息队列（切流目标） |
| `gsb-stress` | 自建 `stress/` | 并发压测端：上报/领单/回执/切流/停旧队列/对账 |

设计要点：**数据库是状态源，Redis 队列只是派单通道**。队列里只放派单号；
租期超时由派单服务内的 sweeper 线程（默认 100ms 一拍）把单子置回
`PENDING` 并重新推入**当时的当前队列**，所以旧队列停掉后在途单照样重派。
领单在队列之外还有一条 DB 兜底扫描（`FOR UPDATE SKIP LOCKED`），任何
"库里 PENDING 但队列消息缺失"的单子都不会卡死。

## API（派单服务，端口 8000）

- `POST /report` `{station_id, rec_seq, channel, peak_mv}`
  - 新单 → `200 {dispatch_no, duplicated:false}`，分配唯一派单号（`DSP%08d`，
    数据库序列保证不碰撞）并推入当前队列；
  - 同站同序号、参数原样 → `200 {dispatch_no, duplicated:true}` 返回原号；
  - 同站同序号、参数不同 → `409 conflict`。
- `POST /claim` `{lease_ms, wait_ms?}` → `200 {dispatch_no, ..., lease_token,
  lease_expires_at}`；租期内该单独占。无单可领 → `404`。
- `POST /ack` `{dispatch_no, lease_token, trip_level}`
  - 凭据有效且未过期 → 置 `DONE` 并记录跳闸等级，不再重派；
  - 旧凭据/过期凭据 → `409 stale_or_expired_token`，**不改任何状态**。
- `POST /cutover` `{target: "new"}`：先在锁内翻转当前队列指针（此后的上报、
  超时重派全部进新队列，**写入不中断**），再把旧队列残存消息逐条搬入新队列，
  搬空即完成。重复调用幂等；目标不可达 → `502` 且指针不变。
- `GET /status`：当前队列、切流进度/耗时、两队列深度（旧队列停掉后为
  `null`）、各状态单数。
- `GET /reconcile`：当前队列、切流耗时、每单的派单号/站号/序号/通道/峰值/
  状态/跳闸等级 —— 供对账。

## 运行

```bash
docker compose up --build
# 观察压测端：
docker logs -f gsb-stress
# 结束后清理（无命名卷，down 即重置全部状态）：
docker compose down
```

压测端流程：多线程持续上报（夹杂原样重发与冲突参数）→ 报告量到 40% 时
`POST /cutover` → 轮询 `/status` 确认切流完成 → 先领 2 单挂起（租期 3s，
保证**停旧之后才超时**）→ 通过挂载的 `/var/run/docker.sock` 执行
`docker stop gsb-mq-old` → 全部单结单后校验旧凭据一律被拒 → 调
`/reconcile` 与本地确认回执逐单比对。全部通过打印 `RESULT: PASS` 并以
退出码 0 结束，否则非 0。

可用环境变量（compose 里已给默认值）：`NUM_ORDERS`、`WORKERS`、
`CUTOVER_AT`（触发切流的上报比例）、`STOP_OLD_MQ`（置 0 跳过停旧队列）、
`SEED`。

## 本地无 Docker 验证

`tests/sim/` 用标准库假件（flask/redis/psycopg2 语义等价实现）把真实
`dispatch/app.py` 跑在真实 HTTP 上，并用真实 `stress/stress.py` 全流程
压测（切流完成后"停掉"假旧队列）：

```bash
python3 tests/sim/run_sim.py        # 退出码 0 = PASS
```

已用多种子（4 组）、300 单/16 线程、90% 才切流等场景验证通过。

# PostgreSQL 演练台

同一页面上的两个值班演练，所有数据都来自真实数据库会话：

1. **计划诊断**：同一条预备查询按服务名查部署记录时，通用计划与自定义计划在同一快照上的实际表现
   （大服务与小服务的数据量相差很大）；
2. **行锁演练**：`UPDATE` 被行锁挂住时，找出**真实**的持锁者，并只解除本演练造成的这一次阻塞。

---

## 计划诊断（预备查询 · 通用计划 / 自定义计划）

样例表 `deployment` 记录部署历史，包含数据量差异很大的服务
（`checkout-hub` 约 12 万条、`billing-api` 约 3000 条、`edge-auth` 约 24 条）。
预备语句固定为：

```sql
SELECT id, service_name, version, environment, status, deployed_at
FROM deployment WHERE service_name = $1 ORDER BY deployed_at DESC
```

一轮诊断的流程：

1. 在页面上选择服务，并分别设置**通用计划超时**与**自定义计划超时**（秒，上限 120）。
2. 开始时立即实跑**通用计划**：`plan_cache_mode=force_generic_plan`。
3. 通用计划结束后，页面可向所选服务**提交一条样例部署**；提交后当次显示该服务提交后的记录数。
   样例由独立会话真实提交，而本轮事务的快照早已固定，因此这条记录**不会**进入本轮任何一路测量，
   要到下一轮才会被读到。也可以直接点“继续”。
4. 由用户点“继续跑自定义计划”：`plan_cache_mode=force_custom_plan`，仍在同一会话、同一快照上执行。

每轮的保证：

- **同一会话、同一快照**：整轮只使用一个数据库连接，事务为
  `REPEATABLE READ READ ONLY`，快照由事务内第一条查询固定。每路测量后都会回读
  `pg_current_snapshot()` 并展示“快照不变”。两路返回行数都与快照内的记录数核对。
- **计划模式确实生效**：每路使用 `set_config('plan_cache_mode', …)` 强制模式，
  并读取 `pg_prepared_statements.generic_plans / custom_plans` 前后计数确认该路确实用了对应模式。
- **每路展示**：实际执行计划（`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` 渲染成树）、
  返回行数、共享缓冲区**命中块数**与**读取块数**、执行/规划耗时、节点类型。
- **超时**：每路在独立保存点内用 `statement_timeout` 执行；超时的一路标为“超时”，
  仅回滚到该路保存点，**另一条仍按原快照执行**，快照与事务不受影响。
- **会话释放**：完成、取消与重启（含服务关闭、超时清理）都会释放本轮数据库会话，
  页面展示释放时间、原因以及数据库侧“已释放”核对结果。
  已提交的样例部署是普通表数据，会保留。
- **页面令牌**：旧页面（已结束、已重启、已开始新一轮）的提交会被 403/410 拒绝。

## 行锁演练

- **真实数据库会话**：每轮演练在 PostgreSQL 中创建两个连接
  - 持锁会话：`BEGIN` 后执行 `SELECT ... FOR UPDATE` 锁住演练行（`idle in transaction`）；
  - 受阻更新：另一连接执行 `UPDATE lock_drill_row …`，被行锁挂住。
- **页面展示**：两端 PID、`backend_start`（会话启动时间）、事务开始时间、当前状态、
  `wait_event_type/wait_event`、`pg_blocking_pids()` 给出的**实际阻塞者**、
  双方持有的锁及阻塞关系明细表。
- **安全解除**
  - 只在「当前演练状态为 blocked，且数据库刚确认 `holder_pid ∈ pg_blocking_pids(waiter_pid)`」
    时开放按钮；
  - 提交时用**单条 SQL**（`_TERMINATE_IF_STILL_BLOCKING_SQL`）原子地复核
    「原会话仍存活（pid + backend_start + 记录中的 application_name）且仍阻塞原更新」，
    复核通过才 `pg_terminate_backend`，因此 pid 复用、会话改名、阻塞关系变化都不会误杀。
  - 页面令牌与轮次一一对应：旧页面（会话结束、服务重启、开始新一轮后）提交会被
    403/410 拒绝，绝不会关闭新会话。
- **以真实结果判定**：解锁后等待受阻连接真实执行 `COMMIT`；判定只看
  `UPDATE ... RETURNING` + `COMMIT` 的结果，并用独立连接复核行值。
  - 终止失败、命令返回成功但 `COMMIT` 未完成、或仍存在其他阻塞者时，判定为
    **未恢复**，并列出当前阻塞者。
  - 重复提交返回同一判定，不会再次终止任何会话。
- **清理**：`结束本轮演练`、开始新一轮、服务关闭都会按身份三元组终止本演练的两个会话；
  启动时清理上一进程遗留的 `lockdrill:drill:*` 会话。

---

## 运行（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`docker compose` 会启动 PostgreSQL 16 与 Web 应用。首次启动会建表并一次性写入样例部署数据
（约 12.3 万行，通常 1 秒左右）。Web 服务固定单 worker，因为轮次注册表与页面令牌保存在进程内
（会话本身在 PostgreSQL 中）。数据库数据存放在 `pgdata` 卷中，重启后已提交的样例部署仍在。

## 本地运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export DATABASE_URL=postgresql://drill:drill@localhost:5432/drill
uvicorn app.main:app --port 8000
```

## 配置

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://drill:drill@localhost:5432/drill` | 应用连接串 |
| `DRILL_SESSION_PREFIX` | `lockdrill` | 会话 `application_name` 前缀 |
| `BLOCK_CONFIRM_SECONDS` | `5` | 等待数据库确认阻塞关系的时间 |
| `RELEASE_WAIT_SECONDS` | `10` | 终止后等待受阻更新真实结束的时间 |
| `REFUSED_WAIT_SECONDS` | `2` | 未终止时等待其自行结束的时间 |
| `DRILL_TTL_SECONDS` | `1800` | 超时自动结束的演练时长 |
| `PLAN_DEFAULT_TIMEOUT_SECONDS` | `5` | 计划诊断页两路超时的默认值（秒） |
| `PLAN_TTL_SECONDS` | `1800` | 计划诊断轮次超时自动结束并释放会话的时长 |
| `DB_CONNECT_TIMEOUT` | `5` | 连接超时（秒） |

计划诊断轮次的会话 `application_name` 形如 `lockdrill:plans:round:<id>`，
启动时会清理上一进程遗留的 `lockdrill:*` 会话（不影响表数据）。

> 注意：生产库上使用 `pg_terminate_backend` 需要相应权限；演练请使用专用数据库/角色。

## 测试

测试需要真实 PostgreSQL（会创建 `lock_drill_test` / `plan_diag_test` 角色与数据库，
请指向一次性实例）：

```bash
TEST_DATABASE_URL=postgresql://postgres@localhost/postgres pytest -q
```

`tests/test_drill.py` 覆盖：真实阻塞关系、正常解锁恢复、服务重启后的旧页面、结束演练后的旧页面、
会话身份被篡改（拒绝终止且不释放锁）、终止成功但无提交结果（判未恢复）、
旧会话已消失但更新已提交（按真实结果判恢复）、重复解锁幂等。

`tests/test_plans.py` 覆盖：通用计划先跑、自定义计划等待用户继续；计划模式确实切换；
两路同一快照；样例部署当次可见于表计数但不可见于本轮快照、下一轮可见；
一路超时被标出而另一路仍按原快照执行；完成/取消/重启后会话释放且样例保留；
样例只能在两路之间且只能提交一次；超时参数校验；大/小服务的行数与缓冲区差异。

## 接口

页面：

- `GET /`、`POST /drill/start`、`GET /drill/{id}`
- `POST /drill/{id}/release`、`POST /drill/{id}/end`（表单，含 `token`）
- `POST /plans/start`（表单：`service`、`generic_timeout`、`custom_timeout`）
- `GET /plans/{id}`、`POST /plans/{id}/continue`、`POST /plans/{id}/sample`、
  `POST /plans/{id}/cancel`（表单，含 `token`）

JSON：

- `GET /api/state?drill_id=…&plan_id=…`
- `GET /api/drills/{id}`、`POST /api/drills/{id}/release|end`
- `GET /api/plans/{id}`、`POST /api/plans/{id}/continue`、`POST /api/plans/{id}/sample`、
  `POST /api/plans/{id}/cancel`
- `GET /healthz`

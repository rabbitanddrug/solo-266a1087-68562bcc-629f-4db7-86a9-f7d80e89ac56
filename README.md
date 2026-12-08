# 单线计件页 · Flask + 本地 WAL（崩溃安全、可撤销误换班）

产线不停，值班员误点「换班」后，班产量被拆到两张班单里。本项目提供一个 Flask
单线计件页面：**报件数、开首班/换班、按班号查产量、按误开的班号撤销那次换班**。

所有写操作先写本地 WAL 并 `fsync`，**整帧落盘 + 提交边界确认后才向调用方返回成功**；
并发报数与换班严格按 WAL 落盘顺序归班；撤销只合并误分界两侧的两张原班单，且幂等、
可在半写崩溃后重做。

## 1. 场景与语义（与需求逐条对应）

### 1.1 误换班撤销（故事 A）

```
S00 更早的正常班  产量 10
  └─(正常换班)→ S01 在产班  报 12+8 = 20
        └─(★误点换班，误分界 b1)→ S02 误开的班单  报 5
              └─(之后的正常换班 b2)→ S03 当前班  报 7
```

- 撤销时填写**误开的班号 `S02`**：系统找到创建 `S02` 的那条分界 `b1`
  （`S01 → S02`），只给 `S01`、`S02` 打合并标记，合并产量 `20+5=25`。
- `S00`（分界之前）与 `S03`（之后的正常换班）**产量原样不动**，当前班仍是 `S03`。
- 用两张原班单编号 `S01`、`S02` 分别查询，都能看到前班号与合并后产量、成员明细。
- 重复撤销 `S02`：返回 `idempotent=true`、`wal_bytes=0`，不再写 WAL、不再加数。

### 1.2 写到一半报错 / 存储恢复 / 强退（故事 C，本次修复的核心）

```
K00 报 10 → 换班 K01 → 报 9（确认）
  └─(★换班 K01→K02 写到一半就报错：帧只写 72/145 字节)
        ├─ 该笔未确认：不建 K02、active 仍 K01、seq 不推进、WAL 尾部回滚到提交边界
        ├─ 计件页/接口有拒写原因；开班/换班/报件/撤销全部 503 拒绝写入
        ├─ 已确认的 K00=10、K01=9 仍可查询，重启后也在
        ├─ 存储恢复（解除故障，不重启进程）：下一次写入自动校验、截断未确认尾部
        │    报 7 归 K01（K01=16）→ 换班 K01→K02 成功 → 报 6 → 并发 100 笔 → 报 4
        └─ SIGKILL 强退后挂原卷重启：108 条已确认帧逐笔回放，
             K00=10、K01=16、K02=110，当前班 K02，全部与强退前一致
```

关键保证：

- **写失败的换班在重启前后都不能开出新班**：失败帧从未成为已确认记录（不在提交边界内），
  内存中也从未应用；重启只回放提交边界以内的帧，因此 `K02` 在写失败时和重启后都不存在。
- **暂不能安全续写时拒绝写入**：任何写入失败（半写、fsync、提交边界更新失败）都会让
  存储进入“不可安全追加”，四种写操作统一返回 `503` + 中文原因；查询接口不受影响。
- **存储恢复后无需重启**：下一次写操作在 `heal()` 中校验已确认区域、截断未确认尾部，
  校验通过后在同一进程内继续追加（样例统计里可见 `repair_count` / `last_repair`）。
- **并发报件按落盘顺序归班**：每个请求在 `_write_lock` 临界区内“分配连续 seq →
  整帧追加 + fsync → 原子更新提交边界 → 应用”，返回的 `seq` 顺序即落盘顺序；
  每笔 `PIECE` 只带一个 `shift_no`，只计入一班。

### 1.3 半笔强退（故事 B，旧样例保留）

1. 对 `T02` 触发故障注入：一笔完整的 `MERGE` 帧只写前一半字节，不 fsync、不应用，
   进程立即被 `SIGKILL`（退出码 `-9`）。
2. 挂原数据卷重启：恢复扫描到提交边界为止，未确认的半帧尾部被 `ftruncate` 截掉，
   回放 9 条已确认记录。
3. 重启后仍见 `T01=24`、`T02=6` 两个原班（无合并），已确认计件合计 48 一笔不少；
   对 `T02` 重新撤销成功，合并 `T01+T02=30`。
4. 再次重启：回放 10 条帧（9 业务 + 1 MERGE），已确认的合并仍然有效。

页面顶部四张指标卡直接展示：本次启动恢复读到的字节数、最近一次确认写入的实际字节、
本进程累计写入字节、WAL 文件大小；`writable=false` 时页面顶部出现红色「写入已暂停」横幅，
写明原因，并可在下方继续查询已确认班产量。

## 2. 快速开始（Docker Compose，主路径）

要求：Docker Engine + Docker Compose v2。

```bash
# 一键：构建、启动、跑 A/B/C 三个复现故事（含写到一半报错、同进程续写、半写强退、多次重启）
./samples/docker_demo.sh

# 或只启动服务，手工打开页面
docker compose up -d --build
# 页面： http://127.0.0.1:8000/
# 健康： http://127.0.0.1:8000/api/health
# 看日志：docker compose logs -f piece-line
# 清理：  docker compose down -v
```

- 数据持久化在命名卷 `piece-line-wal-data`，容器内挂载到 `/data`。
  WAL 为 `/data/wal.log`，提交边界为 `/data/wal.log.commit`。
- Compose 已设置 `FAULT_INJECTION=1`，页面底部出现「④ 样例故障注入」卡片：
  可让下一笔写入只写半帧后报错（服务不退出）、解除故障（等价存储恢复）、
  以及原有的半笔 MERGE 后 SIGKILL。
- `restart: "no"` 是刻意的：强退现场要保留到样例脚本执行
  `docker compose restart piece-line` 挂原卷重启。

## 3. 无 Docker 的本机运行（等价样例）

```bash
# 脚本会按 PYTHON/.venv/uv/python3-venv/系统 Flask 依次找可用解释器，
# 然后真实启动 Flask 子进程、真实 HTTP、真实写 WAL/fsync、真实 SIGKILL 并以同一数据目录重启。
./samples/run_local.sh

# 或手动：
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python samples/reproduce.py local --workdir .sample-run
```

核心语义核对（不依赖 Flask/pytest，系统 Python 也能跑，94 项断言）：

```bash
python3 -I tests/check_core.py
# CORE CHECKS PASSED
```

`samples/reproduce.py` 的分步阶段：

```bash
python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000

# 故事 C（写到一半报错 / 同进程续写 / 强退）
python3 samples/reproduce.py scenario-c-seed   --base-url http://127.0.0.1:8000 --sample-dir /tmp/c-snap
docker compose restart piece-line
python3 samples/reproduce.py scenario-c-verify --base-url http://127.0.0.1:8000 --sample-dir /tmp/c-snap
```

## 4. HTTP API

所有写接口接受 `application/json`（也接受表单）；响应均为 JSON，中文键别名与英文键并存。

| 方法 | 路径 |  body  | 说明 |
|---|---|---|---|
| GET | `/` | — | 单页界面（写入暂停时顶部横幅说明原因） |
| GET | `/api/health` | — | 健康、PID、WAL 大小、恢复读字节、`writable`/`blocked_reason` |
| GET | `/api/stats` | — | 字节指标、恢复统计、`health`、最近写入流水 |
| GET | `/api/state` | — | 完整快照（班单/分界/合并/健康/统计） |
| GET | `/api/shifts` | — | 全部班单视图（含前/后班号、直接产量、合并产量） |
| GET | `/api/shifts/<班号>` | — | 单个班单详情；已合并原单号自动解析到合并结果 |
| GET | `/api/merges` | — | 全部撤销合并记录 |
| POST | `/api/open` | `{"shift_no":"S00","note":""}` | 开第一张班单 |
| POST | `/api/report` | `{"qty":12,"ref":"可选备注"}` | 向**当前 active 班**报件；归班在 WAL 临界区内确定 |
| POST | `/api/change`（别名 `/api/change-shift`） | `{"new_shift_no":"S02","note":""}` | 换班，新建唯一班号与分界 `from→to` |
| POST | `/api/undo` | `{"shift_no":"S02"}` | 按**误开的新班号**撤销创建它的分界，幂等 |
| POST | `/api/debug/fault` | `{"mode":"half_write","shift_no":"K02"}` | 仅 `FAULT_INJECTION=1`：让下一笔写入（可指定换班新班号）只写半帧后报错 |
| POST | `/api/debug/clear-fault` | `{}` | 仅 `FAULT_INJECTION=1`：解除故障，等价存储恢复（不重启） |
| POST | `/api/debug/crash` | `{}` | 仅 `FAULT_INJECTION=1`：立即 SIGKILL（用于强退持久性样例） |
| POST | `/api/debug/crash-half-undo` | `{"shift_no":"T02"}` | 仅 `FAULT_INJECTION=1`：半笔 MERGE 后 SIGKILL |

写响应公共字段：`ok`、`seq`（WAL 序号）、`wal_bytes`（本次实际写入字节；幂等重复撤销为 `0`）、
`fsync`。错误响应：`{"ok":false,"error":{"code":...,"status":...,"message":...}}`。

- 参数/业务冲突：`Conflict|NotFound|StoreError` → 400/404/409。
- **写入失败**：`WriteFailed` → 503（该笔未确认、未计入；错误信息写明“状态已回退”）。
- **不可安全追加**：`WriteUnavailable` → 503（附拒写原因；查询照常）。

## 5. 崩溃一致性设计（本次修复要点）

旧实现对半写帧的处理有一个致命缺陷：半帧留在 WAL 中间，后续写入仍继续追加并被确认；
重启时扫描到第一处坏帧就截断，于是**半帧之后已确认的报件/换班全部丢失**。
现在改为“提交边界”模型：

- **帧格式**（大端）：`magic "PWAL"(4) + body_len u32 + payload(JSON UTF-8) + crc32 u32`，
  `body_len = len(payload)+4`；CRC 覆盖 `magic+len+payload`。
- **提交边界** `/data/wal.log.commit`：`magic "PCMT"(4) + u64 committed_len + crc32`。
  一条记录只有在
  `整帧写全 → fsync(wal.log) → 临时文件写边界并 fsync → os.replace → 目录 fsync`
  全部完成后才更新边界并返回成功。边界更新是原子的（rename），要么是旧长度、要么是新长度。
- **失败即回滚 + 降级**：任何一步失败都把 `wal.log` 截断回本笔写入前的已确认长度；
  若回滚也失败则标记不健康。此后所有写操作返回 503，状态保持写入前。
- **恢复**：只按提交边界回放；边界内每条帧都必须完整且 CRC 正确，否则**拒绝启动**
  （绝不静默丢弃已确认数据）。边界之后的尾部（半帧/未确认整帧）一律截断并 `fsync`。
  因此“半帧后面又跟着已确认帧”的最坏现场也不会再丢数据。
- **同进程自愈**：`heal()` 再次校验已确认区域并截断未确认尾部；成功后立即可继续追加。
  未确认尾部不会推进 `active`/产量，重启前后写失败的换班都不会开出新班。
- **旧版兼容**：若只有 `wal.log` 没有 `.commit`，按“最后一条完整帧”补建提交边界；
  旧版日志中已确认区域里存在无法应用的帧（如目标班号已存在）时，只保留其前的记录并截断，
  其余情况保持拒写，避免静默丢弃。
- **记录类型**：`OPEN` / `CHANGE`（分界 `id/from/to`）/ `PIECE`（不可变事件）/
  `MERGE`（幂等合并标记，不搬运件数）。产量 = 该班 PIECE 事件之和；重复撤销天然不加数。

## 6. 目录结构

```
.
├── Dockerfile                 # python:3.11-slim + Flask，/data 卷，内置 healthcheck
├── docker-compose.yml         # 服务 + 命名卷 piece-line-wal-data + FAULT_INJECTION
├── requirements.txt           # Flask==3.0.3
├── .dockerignore
├── app/
│   ├── __init__.py            # create_app 懒加载
│   ├── __main__.py            # python -m app 启动
│   ├── wal.py                 # 帧编码/CRC、原子提交边界、恢复校验与截断、半写注入、heal
│   ├── store.py               # 状态机、归班/换班/幂等撤销、写入临界区、拒写与自愈
│   ├── web.py                 # Flask 路由与 JSON 错误处理（503 语义）
│   ├── templates/index.html   # 单页（写入暂停横幅 + 故障注入卡片）
│   └── static/{styles.css,app.js}
├── samples/
│   ├── reproduce.py           # 标准库 HTTP 客户端 + A/B/C 三故事；local 自启/强退/重启编排
│   ├── docker_demo.sh         # Compose 全流程（A → B → C）
│   └── run_local.sh           # 找解释器并跑 reproduce.py local
└── tests/
    └── check_core.py          # 94 项核心语义核对
```

## 7. 交付前实际验证记录（本构建环境）

本沙箱为 Debian 12、Python 3.11.2，**没有 Docker/Containerd 且无法安装系统包**，
因此未能真正 `docker build/up`；Dockerfile 与 compose 做 YAML/脚本语法核对，
样例在宿主机 Flask 上真实执行。以下均为本次实际跑出的结果：

1. `python3 -I tests/check_core.py`（系统 Python，不导入 Flask）：**94 项核对全部 PASS**，覆盖
   帧往返字节、半笔 MERGE（85/170 字节）截断恢复、重启后两班仍在、42 件合计不少、
   撤销合并 25、双单号前班号/合并产量、他班照旧、重复撤销 0 写入、二次重启合并持久、
   10 线程×20 报件 + 5 并发换班（200 笔/200 条目，重启后一致）、参数校验；
   以及新增的：写到一半失败后不建班/不推进 seq/尾部回滚、四种写操作 503、
   拒写期查询不变、存储恢复同进程续写（`repair_count=1`）、重启后逐笔保留；
   半帧之后曾有已确认记录的最坏现场重启仍全部保留；旧版无提交边界 WAL 升级；
   并发中遇到写失败（150/153/150 笔成功的三次运行均与内存、重启结果一致，失败者未计入）。
2. 宿主机 Flask（3.1.3，仅测试环境版本；`requirements.txt` 仍为 `Flask==3.0.3`）运行
   `samples/reproduce.py local`：A/B/C 三故事 **29 + 4 + 17 + 5 + 37 + 12 = 104 项断言全部 PASS**，
   `LOCAL SAMPLE DEMO OK`；真实 `SIGKILL` 退出码 `-9`；故事 C 强退前
   `K00=10、K01=16、K02=110、seq=108、WAL=11943B`，挂原卷重启后
   `有效帧 108、提交边界 11943B、截断 0B`，当前班与各班产量完全一致；
   写失败的换班前后都不存在，重启后仍可继续报件/换班。
3. `samples/run_local.sh` 用 `PYTHON=<已装 Flask 的解释器>` 实际执行成功，退出码 0。
4. Web 层冒烟（Flask test client，真实走 store）：`GET /` 200（7291 B，模板含“写入已暂停/故障注入”区块）；
   直接向 WAL 追加半帧后经 HTTP `POST /api/report`：**503 WriteFailed**、`writable=false` 且有原因、
   页面仍 200；`POST /api/debug/clear-fault` 后同一进程报件成功（`W01=12`）；
   杀掉进程并挂原卷重启后恢复 5 条帧、`W0=5/W1=12`、当前班 `W1` 不变。
5. `py_compile` 全部 Python 文件通过；`bash -n` 两个 shell 脚本通过；`node --check app.js` 通过。

## 8. 已知限制 / 未完成事项

- **未在本沙箱执行真实 Docker 构建与容器运行**（环境无 Docker 守护进程、无 root/sudo）。
  `samples/docker_demo.sh` 已按 A→B→C 全流程改写并通过 `bash -n`，但未实际跑 Compose；
  在有 Docker 的机器上首次 `docker compose up --build` 需能访问 PyPI（或配置镜像源）。
- 应用使用 Flask 内置多线程开发服务器（单进程 + 进程内锁），满足单线、样例与中小并发；
  多副本/多进程水平扩展需要共享存储或文件锁，当前架构假设「一个服务进程挂载一个数据卷」。
- 故障注入相关接口仅在 `FAULT_INJECTION=1` 时可用；生产部署不要开启。
- 已确认区域若发生 CRC 损坏，当前策略是**拒绝启动**而不是猜测修复；需要人工介入。
  提交边界文件损坏同样是拒绝启动（不静默猜测）。
- 未做用户认证/权限与多产线隔离；时间戳为 UTC ISO-8601。
- 本沙箱的 Flask 3.1.3 是手动解包 wheel 用于验证；镜像构建仍按 `requirements.txt` 安装 3.0.3，
  两者在本项目使用的 API 上一致，但未在 3.0.3 下重复跑样例。

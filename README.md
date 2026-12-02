# 路由配置分批发布系统（publisher + 本地代理）

纯 Python 标准库实现，无第三方依赖。发布端与代理各自用 **SQLite + 本地文件**
持久化全部状态，可独立启停、崩溃接管、断点续传。

## 目录结构

```
releng/
  common.py         原子写、哈希、状态常量
  delta.py          内容定义分块（Buzhash CDC）与增量清单线格式
  publisher.py      发布端：批次门控、令牌、暂停/继续、状态查询、HTTP 服务
  proxy.py          本地代理：增量下载、原子切换、离线回退、流量计量
  make_packages.py  生成约 2 MiB 不可压缩旧/新样例包（编辑量 ≤ 4 KiB）
tests/
  e2e_test.py          端到端测试（80 秒内，覆盖全部需求）
  status_query_test.py 发布状态查询专项验收（本地中继复现断联、冻结长轮询、回执/轮询乱序）
run_demo.sh         单机四代理演示脚本
```

## 设计要点（与需求逐条对应）

| 需求 | 实现方式 |
| --- | --- |
| 前一批全部确认后才授权下一批 | 发布端 `_authorize_if_due`：仅当更早批次的代理全部 `CONFIRMED`，才给当前批次签发持久化切换令牌 |
| 暂停只冻结新授权，已发授权仍有效 | 暂停只把发布状态置 `PAUSED`；令牌已落库，`/delta/*` 只校验令牌，不看发布状态 |
| 发布端被强杀后新实例接管同一次发布 | 发布、批次、令牌、回执全部在 `synchronous=FULL` 的 SQLite 中；新进程打开同一数据目录即恢复 |
| 传输中断代理继续服务 | 当前生效包通过 `versions/<sha>.bin` + 原子指针提供，下载只写 `staging/`，未完成绝不触碰生效指针 |
| 重连从已落盘进度续传 | 每个分块独立落盘并登记 `pending_chunks`；重启后重发 offer，已存在的分块不再请求 |
| 业务读取始终得到完整生效配置 | 仅在整包重建且 SHA-256 校验通过后，`atomic_write` + 原子元数据更新才切换指针 |
| 即使回执丢失，一次发布只正向切换一次 | 代理以持久化 `stage` 守卫（仅 `DOWNLOADING` 可切换）；服务端令牌只签一次，回执按令牌幂等收敛 |
| 发布端离线可回退到切换前实际配置 | 切换时保留旧包并记录 `switched_from_*`；`rollback` 是纯本地原子指针操作，无需联网 |
| 重连后保留回退结果并显示实际版本 | 回退状态落库，代理轮询时携带回退报告（幂等），查询显示 `ROLLED_BACK` 与实际版本 |
| 发布端获知回退后停止新授权 | 任一回退报告把发布置 `ABORTED`，门控立即拒绝一切新令牌 |
| 代理失联显示最后确认版本 | 状态查询标注 `ONLINE/OFFLINE`、最后出现时间、`confirmed_*`（仅来自生效回执）与 `observed_*`（每次真实轮询上报的当前实际版本/哈希，PENDING 与下载中也显示；观测不等于确认） |
| 长轮询不刷新接触时间 | 只有请求真正到达（轮询、offer、分块拉取）才更新 `last_seen`；挂起中的长轮询不写心跳，断联后从最后一次真实接触按离线阈值判定，最后观测版本/哈希保留 |
| 旧消息不得覆盖回退结果 | 代理每次真实轮询带单调 `seq`，发布端拒绝过期轮询（不刷新接触、不覆盖观测）；旧回执受令牌与 `ROLLED_BACK` 状态双重守卫，无法复活分配或改写实际版本/哈希；下一批仍只由有效生效回执放行 |
| 128 KiB 双向流量约束 | Buzhash 内容定义分块：中间插入只影响含编辑的 1–3 个块；实测约 50–60 KiB（含 HTTP 开销，套接字层逐字节计量并落库） |

### 为什么必须用内容定义分块（CDC）

新版相对旧版只在**前部和中部**改动 ≤ 4 KiB，但中部插入会平移之后的全部字节，
定长分块会让后半段 2 MiB 全部"失效"。CDC 在数据决定的边界切块，平移不改变
未编辑区域的边界，因此 2 MiB 随机包通常只有约 5 个块（≈ 37 KiB）需要传输，
加上约 9 KiB 的哈希清单，总量远低于 128 KiB。

## 快速开始

```bash
# 1. 生成样例包（old.bin / new.bin，各 2 MiB，zlib-9 压缩率 ≈ 1.0）
python3 -I releng/make_packages.py --out ./sample

# 2. 启动发布端（--port 0 自动选空闲端口，实际地址写入
#    <data>/publisher.endpoint；也可显式指定固定端口）
python3 -I releng/publisher.py serve --data ./data/publisher --port 0
cat ./data/publisher/publisher.endpoint      # => http://127.0.0.1:<port>

# 3. 另一个终端：导入两个配置包（用上面的实际地址替换 <url>）
python3 -I releng/publisher.py import-package --server <url> \
        --path ./sample/old.bin --version v1.0.0
python3 -I releng/publisher.py import-package --server <url> \
        --path ./sample/new.bin --version v2.0.0

# 4. 准备两台代理并加载旧版（每台一个独立数据目录）
python3 -I releng/proxy.py load-local --data ./data/p1 --path ./sample/old.bin --version v1.0.0
python3 -I releng/proxy.py load-local --data ./data/p2 --path ./sample/old.bin --version v1.0.0

# 5. 创建发布：第一批 p1，第二批 p2
python3 -I releng/publisher.py create-release --name rollout \
  --package-sha <上一步输出的 new sha256> \
  --order '[["p1"],["p2"]]'

# 6. 代理加入发布并启动（可独立启停）
python3 -I releng/proxy.py join --data ./data/p1 --release <rid>
python3 -I releng/proxy.py run  --data ./data/p1 --proxy-id p1
python3 -I releng/proxy.py join --data ./data/p2 --release <rid>
python3 -I releng/proxy.py run  --data ./data/p2 --proxy-id p2

# 7. 观察（另一终端）
python3 -I releng/publisher.py status --release <rid>
python3 -I releng/proxy.py status --data ./data/p1
python3 -I releng/proxy.py read-config --data ./data/p1 --out /tmp/effective.bin
```

## 值班操作手册

```bash
# 暂停：冻结新的切换授权（已持令牌的代理不受影响）
python3 -I releng/publisher.py pause  --release <rid>
# 继续
python3 -I releng/publisher.py resume --release <rid>

# 发布端被 kill -9 后，在原数据目录重新起进程即可接管：
python3 -I releng/publisher.py serve --data ./data/publisher --port 8080

# 代理失联：status 中显示 OFFLINE 与最后确认版本
python3 -I releng/publisher.py status --release <rid>

# 发布端离线时的本地回退（代理已切换过才允许）
python3 -I releng/proxy.py rollback --data ./data/p1
# 代理重启、发布端恢复后，回退结果自动上报，发布被置 ABORTED，
# 此后不会再为该发布签发任何新令牌。
```

## 一键测试（80 秒内输出可读结果）

```bash
# 发布状态查询专项验收（断联 / 冻结长轮询 / 回执与轮询乱序，约 25 秒、31 项检查）
python3 -I tests/status_query_test.py

# 全量端到端（约 45 秒、54 项检查）
python3 -I tests/e2e_test.py
```

覆盖：样例约束校验、严格批次门控、暂停语义、发布端 SIGKILL 接管、
传输中断+代理重启续传、回执丢失幂等、离线回退（含代理重启与上报熔断）、
失联标记（挂起长轮询不刷新接触时间、观测版本/哈希保留）、
过期轮询/旧回执不得覆盖回退结果、128 KiB 流量预算。
也可直接运行 `./run_demo.sh` 看单机双代理演示（自动发现端口）。

## 数据目录布局

发布端：`publisher.sqlite3`、`packages/<sha>.bin`、`packages/<sha>.order`、
`chunks/<sha>.bin`。
代理：`proxy.sqlite3`、`versions/<sha>.bin`（完整生效包）、
`chunks/<sha>.bin`（内容块库）、`staging/<rid>/`（下载中的块与顺序清单）。
所有写操作均为临时文件 + fsync + rename 的原子落盘。

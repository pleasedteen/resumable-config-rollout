# 路由配置分批发布系统（publisher + 本地代理）

纯 Python 标准库实现，无第三方依赖。发布端与代理各自用 **SQLite + 本地文件**
持久化全部状态，可独立启停、崩溃接管、断点续传。

## 目录结构

```
releng/
  common.py         原子写、哈希、状态常量
  delta.py          内容定义分块（Buzhash CDC）与增量清单线格式
  publisher.py      发布端：批次门控、令牌、暂停/继续、撤回、状态查询、HTTP 服务
  proxy.py          本地代理：增量下载、原子切换、离线回退、撤回核对、流量计量
  make_packages.py  生成约 2 MiB 不可压缩旧/新样例包（编辑量 ≤ 4 KiB）
tests/
  e2e_test.py             端到端测试（80 秒内，覆盖全部需求）
  recall_acceptance.py    撤回验收命令（混用起始版本 + 断连/重启场景）
  test_recall.py          撤回状态机单元测试（秒级，无需启动进程）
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
| 撤回进行中的发布 | 发布端 `recalled_at` 持久化标记：`_authorize_if_due`、`validate_token`、`/api/v1/recall` 都先看它，重启不恢复授权；已授权代理转为 `RECALL_PENDING`，代理落库 `recalled` 标记并上报真实结果后才 `RECALLED` |
| 撤回后未切换者保持原配置 | 代理解析撤回时按自身持久化 `stage` 判断：未进入 `SWITCHED` 就只上报当前生效包；迟到授权与旧令牌被本地标记/服务端 403 拒绝 |
| 撤回后已切换者恢复切换前配置 | 切换时保存 `switched_from_sha/version` 与完整旧包，撤回时原子指针切回；回执丢失也由代理自身上报真实恢复结果 |
| 失联代理等待处理 | 撤回受理时写 `RECALL_PENDING`，`status` 同时给 ONLINE/OFFLINE；只有收到代理 `recall_report` 才置 `RECALLED` |
| 两端重启/丢消息仍可撤回 | 撤回标记与上报结果都落 SQLite；代理循环对 `unreconciled_recalls()` 持续轮询重发，发布端按轮询下发 `RECALL` 指令 |
| 代理失联显示最后确认版本 | 状态查询标注 `ONLINE/OFFLINE`、最后出现时间与 `confirmed_version` |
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
# 暂停：冻结新的切换授权（已持令牌的代理不受影响，可 resume 恢复）
python3 -I releng/publisher.py pause  --release <rid>
# 继续
python3 -I releng/publisher.py resume --release <rid>

# 撤回（撤回进行中的发布）：受理瞬间起，本批与后续批次都不再签发任何
# 新授权；发布端重启也不会恢复授权，resume 也无法解除撤回。
python3 -I releng/publisher.py recall --release <rid> --note "值班撤回"
# 代理行为：
#  - 尚未切换的：继续用原配置；迟到的授权/旧令牌也不能让本次发布生效；
#  - 已切换的：恢复各自“切换前实际使用”的完整配置与版本（含成功回执
#    未送达的代理，由代理把自己的真实结果上报）；
#  - 失联的：状态显示 RECALL_PENDING + OFFLINE（等待处理），重连并上报
#    真实结果后才变为 RECALLED；
#  - 两端重启或消息/回执丢失后，仅靠轮询即可继续收敛（撤回标记已落库）。

# 发布端被 kill -9 后，在原数据目录重新起进程即可接管：
python3 -I releng/publisher.py serve --data ./data/publisher --port 8080

# 代理失联：status 中显示 OFFLINE 与最后确认版本
python3 -I releng/publisher.py status --release <rid>

# 发布端离线时的本地回退（代理已切换过才允许；普通暂停不影响此入口）
python3 -I releng/proxy.py rollback --data ./data/p1
# 代理重启、发布端恢复后，回退结果自动上报，发布被置 ABORTED，
# 此后不会再为该发布签发任何新令牌。
```

`status` 中每个代理的 `state` 含义：`PENDING`（未授权）、`AUTHORIZED`（已持
令牌）、`CONFIRMED`（已切换并回执）、`RECALL_PENDING`（撤回已受理、等待该
代理确认实际结果；此时常伴随 `OFFLINE`）、`RECALLED`（该代理已确认撤回后的
实际版本，`recall_to` 即其当前生效包）、`ROLLED_BACK`（代理本地回退已上报）。

## 一键测试（80 秒内输出可读结果）

```bash
python3 -I tests/e2e_test.py
```

覆盖：样例约束校验、严格批次门控、暂停语义、发布端 SIGKILL 接管、
传输中断+代理重启续传、回执丢失幂等、离线回退（含代理重启与上报熔断）、
失联标记、128 KiB 流量预算。实测约 40 秒、51 项检查全部通过。
也可直接运行 `./run_demo.sh` 看单机双代理演示（自动发现端口）。

### 撤回验收命令

```bash
python3 -I tests/recall_acceptance.py
```

一条命令、纯标准库、自包含，驱动真实 publisher/proxy 进程并检查撤回的
全部语义：受理后本批/后续批次不再授权且重启不恢复、未切换者保持原配置、
已切换者恢复各自切换前的完整配置（含回执丢失的代理）、失联代理先
`RECALL_PENDING`+OFFLINE 重连确认后才 `RECALLED`、两端重启/消息丢失后仅靠
轮询收敛、迟到令牌 403、普通暂停仍可 resume、离线本地回退入口照常可用。
代理起始版本刻意混用 v1.0.0 / 待发布的 v2.0.0 / 无关的 v3.0.0，实测约 20
秒、53 项检查全部通过。快速的状态机单元测试额外可用
`python3 -I tests/test_recall.py`（无需启动进程）。

## 数据目录布局

发布端：`publisher.sqlite3`、`packages/<sha>.bin`、`packages/<sha>.order`、
`chunks/<sha>.bin`。
代理：`proxy.sqlite3`、`versions/<sha>.bin`（完整生效包）、
`chunks/<sha>.bin`（内容块库）、`staging/<rid>/`（下载中的块与顺序清单）。
所有写操作均为临时文件 + fsync + rename 的原子落盘。

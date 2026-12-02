# 路由配置差分发布系统（publisher + 本地代理 + 本地中继验收）

纯 Python 标准库实现，无第三方依赖。发布端与代理各自用 **SQLite + 本地文件**
持久化全部状态，可独立启停、崩溃接管、断点续传。低带宽链路上的首次差分交付
**每台代理 ≤ 32 KiB**（从触发授权的轮询请求到生效确认应答，双向 HTTP 头和正文
都计入）。

## 目录结构

```
releng/
  common.py         原子写、哈希、状态常量
  delta.py          内容定义分块（Buzhash CDC）与差分线格式（清单 + 取块）
  publisher.py      发布端：批次门控、令牌、暂停/继续、状态查询、差分端点、HTTP 服务
  proxy.py          本地代理：差分下载、原子切换、离线回退、流量计量
  make_packages.py  生成约 2 MiB 不可压缩样例包（目标包 + 两份不同旧包 + 无基线旧包）
tests/
  acceptance_test.py  本地中继验收（一条命令，覆盖全部需求）
run_acceptance.sh     一键验收入口
run_demo.sh           单机双代理演示脚本
```

## 设计要点（与需求逐条对应）

| 需求 | 实现方式 |
| --- | --- |
| 首次差分交付 ≤ 32 KiB/代理（轮询→确认，双向头+正文） | 内容定义分块 + **8 字节线上块 ID** + 只传缺失块；计量窗口精确覆盖"触发授权的轮询 → 生效确认应答"，套接字层逐字节计量并落库，重启不丢 |
| 同一次发布验收 | 单个发布同时下发给 a、b、c 三台代理，各自经独立本地中继 |
| 目标包约 2 MiB 且不可压缩 | `make_packages.py` 用 SHA-256 链生成高熵字节，zlib-9 压缩率 ≈ 1.0，测试断言 |
| 两份不同旧包只预装在各自代理上 | `old_a`/`old_b` 内容不同，仅 `load-local` 到各自代理；发布端只持有目标包，无法服务端算差 |
| 前部插入 + 中部删除，插删合计各 ≤ 4 KiB | 每份旧包 = 目标包删前部 2048 B、中部插 2048 B 随机字节；故旧→新为前部插入 + 中部删除，各 4096 B；测试独立重放编辑脚本验证 |
| 断线重启复用已校验落盘数据并最终确认 | 每个块到达即校验 SHA-256 并原子落盘（`pending_chunks`）；重启后读已存清单、跳过已存块，只取剩余，最终切换并确认 |
| read-config 交付期间返回完整旧包、完成后返回完整目标包 | 生效指针只在整包重建且 SHA-256 校验通过后原子切换；交付期间指针仍指旧包 |
| 发布端离线后各代理可回退到切换前实际旧包 | 切换时保留旧包并记录 `switched_from_*`；`rollback` 是纯本地原子指针操作，无需联网 |
| 无可用基线的代理全量交付并确认，流量单独计量 | `old_c` 与目标包 0 个公共块 → 清单全部缺失 → 流式全量下载；每台代理独立计量（`traffic_bytes`），c 约 2 MiB 与 32 KiB 预算分开断言 |
| 一条命令跑本地中继验收 | `./run_acceptance.sh`（即 `python3 -I tests/acceptance_test.py`），全程 127.0.0.1，每代理一条可控中继 |

## 为什么能满足 32 KiB

* **内容定义分块（CDC）**：前部插入/中部删除会平移后续字节，定长分块会让后半段
  全部"失效"；CDC 在数据决定的边界切块，平移只影响含编辑的 1–4 个块。512 字节小
  窗口在编辑后快速重新同步，实测每份旧包只有 3–4 个块（7–11 KiB）需要传输。
* **8 字节线上块 ID**：块在内部仍按完整 SHA-256 寻址，线上只取前 8 字节。整包完整性
  由目标包的完整 SHA-256 端到端校验兜底，短 ID 只是紧凑的内容地址。2 MiB 约 939 块，
  有序清单因此约 7.6 KiB 而非约 30 KiB。
* **只传缺失块**：代理先取目标包的有序块清单，与本地已有块（旧包 + 已落盘暂存块）
  求差，仅取缺失块；取块响应为流式，逐块校验落盘。

实测（验收中打印）：a = 16.9 KiB，b = 20.0 KiB（均 < 32 KiB），c = 2.04 MiB（全量，
单独计量）。

## 一键验收（本地中继，约 25 秒）

```bash
./run_acceptance.sh          # 等价于 python3 -I tests/acceptance_test.py
```

覆盖：样例约束（2 MiB、不可压缩、两份不同旧包、前插+中删 ≤ 4 KiB、无基线旧包
0 公共块）、32 KiB 差分预算（含计量下限健全性检查）、交付期间/完成后 read-config、
断线+代理重启续传并复用落盘块、无基线全量交付且单独计量、发布端离线后三台代理
各自回退到实际旧包。

也可运行 `./run_demo.sh` 看单机双代理（两份不同旧包、两个批次）演示。

## 快速开始（手动）

```bash
# 1. 生成样例包（target.bin / old_a.bin / old_b.bin / old_c.bin，各 2 MiB）
python3 -I releng/make_packages.py --out ./sample

# 2. 启动发布端（--port 0 自动选空闲端口，实际地址写入 <data>/publisher.endpoint）
python3 -I releng/publisher.py serve --data ./data/publisher --port 0
cat ./data/publisher/publisher.endpoint      # => http://127.0.0.1:<port>

# 3. 导入目标包（发布端只需要目标包；旧包各自预装在代理上）
python3 -I releng/publisher.py import-package --server <url> \
        --path ./sample/target.bin --version v2.0.0

# 4. 两台代理各自预装自己的旧包
python3 -I releng/proxy.py load-local --data ./data/a --path ./sample/old_a.bin --version v1.0.0-a
python3 -I releng/proxy.py load-local --data ./data/b --path ./sample/old_b.bin --version v1.0.0-b

# 5. 创建发布（单批次或分批均可）
python3 -I releng/publisher.py create-release --server <url> --name rollout \
  --package-sha <上一步输出的 sha256> --order '[["a","b"]]'

# 6. 代理加入发布并启动（可独立启停）
python3 -I releng/proxy.py join --data ./data/a --release <rid>
python3 -I releng/proxy.py run  --data ./data/a --proxy-id a --publisher <url>

# 7. 观察
python3 -I releng/publisher.py status --server <url> --release <rid>
python3 -I releng/proxy.py status --data ./data/a
python3 -I releng/proxy.py read-config --data ./data/a --out /tmp/effective.bin
```

## 值班操作手册

```bash
# 暂停：冻结新的切换授权（已持令牌的代理不受影响）
python3 -I releng/publisher.py pause  --server <url> --release <rid>
python3 -I releng/publisher.py resume --server <url> --release <rid>

# 发布端被 kill -9 后，在原数据目录重新起进程即可接管：
python3 -I releng/publisher.py serve --data ./data/publisher --port 8080

# 代理失联：status 中显示 OFFLINE 与最后确认版本
python3 -I releng/publisher.py status --server <url> --release <rid>

# 发布端离线时的本地回退（代理已切换过才允许；回到切换前实际使用的旧包）
python3 -I releng/proxy.py rollback --data ./data/a
# 代理重启、发布端恢复后，回退结果自动上报，发布被置 ABORTED，
# 此后不会再为该发布签发任何新令牌。
```

## 数据目录布局

发布端：`publisher.sqlite3`、`packages/<sha>.bin`、`packages/<sha>.order`
（目标包的有序线上块 ID 清单）、`chunks/<sha>.bin`。
代理：`proxy.sqlite3`、`versions/<sha>.bin`（完整生效包）、
`chunks/<sha>.bin`（内容块库）、`staging/<rid>/`（下载中的块与顺序清单）。
所有写操作均为临时文件 + fsync + rename 的原子落盘。

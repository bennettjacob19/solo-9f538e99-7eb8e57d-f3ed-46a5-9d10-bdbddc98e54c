# logops —— SQLite 日志归档运维页

场景：旧部署日志已经删了，但 SQLite 库文件没变小——因为库是 `journal_mode=WAL`、`auto_vacuum=NONE`，
删行只把页放进 freelist，文件不会回收。本服务提供一个 Flask 单实例运维页，在线上把库**重建并换库**，
把空闲页真正还给文件系统，同时保证换库期间**日志查询和追加都不中断、已确认的日志不丢不重**。

## 快速启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

首次启动会把 `sample/logs.db` 种进数据卷（`sample/` 是样例库：WAL、`auto_vacuum=NONE`、
800 行有效日志 + 635 个空闲页、主文件约 2.9 MiB）。

不装 Docker 也可以直接跑：

```bash
python3 -m pip install flask waitress
python3 scripts/make_sample_db.py sample       # 已附带，可用来自检/重建样例
LOGOPS_DATA_DIR=$PWD/data LOGOPS_SEED_DB=$PWD/sample/logs.db python3 scripts/entrypoint.py
```

## 页面能做什么

* **磁盘占用**：主库、`-wal`、`-shm`、`-journal`、临时文件分别列字节数，以及合计；并显示
  `page_count × page_size`、`freelist_count`、`journal_mode`、`auto_vacuum`、行数与最大 id。
  统计接口是**即时**的：不再附带全库扫描。
* **完整性检查（quick_check）**：值班员从运维页**按需发起**，后台线程扫描，页面显示检查状态、
  结论与结束时间；扫描期间查日志、追加、读统计照常。换库不等检查结束；旧库结论不计入新库。
* **发起瘦身**：可选 `INCREMENTAL` / `FULL` / `NONE` 的新库布局；可勾选「换库前暂停」。
* **暂停 / 继续**：暂停发生在**新库已备好、尚未换库**的时刻。暂停期间查询与追加照常走旧库；
  只有真正「继续」后的补增量 + 换库阶段会有一次毫秒级写入停顿。
* **仅合并 WAL**：不重建库，只是 checkpoint + 截断 WAL（用于 WAL 比库里数据还大的情况）。
* **日志查询 / 追加**：按级别、全文（message/request_id/source）过滤；表单追加带 request_id 去重。

## 瘦身流程（为什么这样设计）

```
snapshot   记录 max_id → VACUUM INTO logs.db.next      （读写照常，最耗时的部分）
ready      新库就绪。可无限期暂停，值班员继续查询/追加  （暂停点）
catchup    短暂挂起写入 → 把 id>max_id 的行 INSERT OR IGNORE 进新库 → 行数比对
swap       checkpoint 旧库 → os.replace(.next → logs.db) → 重开写入连接 → 删旧 WAL/shm
verify     quick_check + 行数复核 → 记录释放的字节
```

关键点：

* **空闲页回不来**：`VACUUM INTO` 写的是全新页，旧库的 freelist 页根本不会出现在新库里；
  换库后旧文件（含 WAL）被删除，占用真正归还文件系统。默认新库设 `auto_vacuum=INCREMENTAL`，
  以后删日志可用 `PRAGMA incremental_vacuum` 小步回收。
* **不丢**：写入只经单一 writer 线程，HTTP 返回 2xx 表示已 `COMMIT`（`synchronous=FULL`）。
  catch-up 先停写、再拷、再原子 rename；停写是把 writer 线程停在队列上，排队的追加只是等待，不会失败。
* **不重**：`request_id` 有 UNIQUE 约束，插入用 `INSERT OR IGNORE` 且 id 原样复制；catch-up 可重复执行。
  客户端超时后可用同一 `request_id` 重发。
* **读不断**：读用独立只读连接。换库前用一个读写闸门（`reader_scope` / `begin_maintenance_exclusive`）
  排空在途读，rename 只有毫秒级；暂停期间读完全不经过该闸门。
* **中断可恢复**：`slim-state.json` 每次相位转换都 fsync。`pending_swap` 在 rename 之前写、之后清，
  所以重启时能区分「还没换」和「已经换完但没来得及记」。重启后：
  * 新库存在 → 显示 `interrupted`，点「继续」从 catch-up 接着做；
  * 已换完（无 `.next`）→ 显示 `verify` / `finish_only`，点「开始」只做收尾校验；
  * 任何情况下后台先 `quick_check` 当前生效库；坏文件不会被当作生效库。
* **换库失败不影响服务**：`_run` 的异常路径会重开 writer、解除停写，旧库继续可用；
  日志里 `failed` + `resumable=true`，可直接重试。

## 完整性检查（quick_check）的设计

`PRAGMA quick_check` 要扫全库。它曾经在 `LogStore.stats()` 里执行——也就是每次打开运维页、
每次 `GET /api/stats` 都扫一遍，库越大，值班员越刷新越慢。现在：

* **移出热路径**：`stats()` / `GET /api/stats` / 日志查询页不再做任何全库扫描；
  启动时（`_ensure_active`）和瘦身换库前后（`_swap` / `_verify`）的校验**保持不变**。
* **按需后台扫描**：`POST /check/start`（运维页按钮）或 `POST /api/check` 发起，
  后台线程用独立的只读连接扫描，**不经过读写闸门**，因此查询、追加、统计都不受影响，
  换库也永远不会等它。状态、结论、结束时间见 `GET /api/check` 和运维页面板。
* **结论跟着文件走**：结论按生效库的 inode 记录在 `check-state.json`。生效文件没换掉
  （包括重启、checkpoint、追加），旧结论保留并继续展示；一旦 `os.replace` 换库成功，
  旧结论立即归档为「旧库结论」，**不计入新库**，页面提示值班员可立即检查新库。
* **检查横跨换库**：换库瞬间仍在扫描的检查，通过已打开的文件描述符继续读旧 inode
  （POSIX 语义），换库不受它影响。扫描结束后页面标明旧检查是**随后完成**（after_swap）
  还是**中途取消**；此时点「立即检查新库」会先取消旧扫描再对新库发起检查。
* **换库不被拖住**：`checkpoint_and_close_writer` 只等 250ms 让 WAL 落盘，
  长时间读事务（如扫描）占着 WAL 时直接放弃折叠——旧文件随即被删除，折叠本就不必要；
  新库 `.next` 已包含全部已确认行，数据安全不受影响。

演示/测试开关：`LOGOPS_CHECK_SLOW_MS=<毫秒>` 让后台扫描每个进度 tick 睡眠指定毫秒，
便于现场观察「检查没扫完就换库」。生产保持 `0`。

## 实测

```
$ python3 -m unittest discover -s tests -v
Ran 25 tests ... OK
```

覆盖：幂等追加、批量中部分重复、统计文件、WAL checkpoint 收缩、瘦身后空闲页归零与文件变小、
暂停期间查询+追加、id/自增序列跨换库连续、崩溃在 snapshot 后 / catch-up 后 / rename 后、
注入失败后重试、8 写线程 × 400 条 + 4 读线程跨换库（3200 条确认写入，0 丢失 0 重复）；
完整性检查：统计接口不再含扫描、后台检查完成并跨重启保留、损坏库检出 failed、
启动校验拒绝坏库、重复发起返回冲突、**慢检查期间换库照常完成**（门控扫描确定性复现）、
旧库结果「随后完成 / 中途取消」不计入新库、替换失败后旧结论保留、Web 端点与页面渲染。

真实进程级中断（`SIGKILL` 等价）用 `LOGOPS_FAULT_AT=<phase>` 启动服务复现：进程以 42 退出，
重启后状态如下：

| 注入点 | 重启后 phase | 处理 | 结果 |
| --- | --- | --- | --- |
| `after_snapshot` | `interrupted` | 期间追加 1 条，点继续 | `done`，801 行，空闲页 0 |
| `after_rename` | `verify`（finish_only） | 点开始 | `done`，800 行，0 空闲页 |

样例库瘦身实测：`3,051,520 B → 438,272 B`（约 2.9 MiB → 428 KiB），`freelist_count` 635 → 0，
`auto_vacuum` 0 → 2，`journal_mode` 保持 `wal`；换库停写约 1–30 ms（取决于并发写入量）。

完整性检查现场实测（3.08 万行 / 约 10 MiB 库，`LOGOPS_CHECK_SLOW_MS=50` 放慢扫描到约 11.6 s）：

* 扫描期间 `GET /`、`POST /api/logs`、`GET /api/stats` 均为毫秒级响应；
* 扫描进行中发起瘦身：`snapshot → done` 正常完成，**换库没有等扫描**；
  换库后 `/api/check` 显示旧扫描 `running → completed(after_swap)`，`current=null`（不计入新库）；
* 立即对新库发起检查：`ok`，`for_current_file=true`；
* 换库前暂停 → 破坏 `.next` → 继续：瘦身 `failed`（`新库 quick_check 未通过`），
  **旧结论原样保留**，服务正常；`resume=false` 重试后 `done`；
* 重启服务（未换库）：结论从 `check-state.json` 恢复，继续展示；
* 停服后破坏生效库：进程启动即 `DbError: active database failed quick_check`，拒绝上线。

## 接口

```
POST /api/logs                     {"records":[{"request_id":"r-1","level":"INFO","message":"..."}]}
GET  /api/logs?q=&level=&limit=&offset=&request_id=
GET  /api/stats                    即时统计（不含扫描），附 slim/check 状态
POST /api/check                    发起后台 quick_check；旧库扫描在跑时先取消再查新库
GET  /api/check                    检查状态 / 当前库结论 / 旧库检查去向
GET  /api/slim
POST /api/slim                     {"auto_vacuum":"INCREMENTAL","pause_before_swap":false,"resume":true}
POST /api/slim/pause | /api/slim/continue
POST /api/wal/checkpoint
GET  /healthz
```

## 已知限制 / 待补

* **单实例**：换库逻辑假设只有一个属主进程。不要给 compose 服务扩到 >1 副本；
  若需多副本，应改为「外部编排 + 只读副本重建」，而不是就地 rename。
* **catch-up 是行级拷贝**：补增量时间与「快照后新写入量」成正比。日志写入极快时，
  停写窗口会变长；生产上可改为「两次快照 + 短 catch-up」或直接短暂停写做 `VACUUM`。
* **旧库删除后无法回滚**：rename 成功后旧文件立即删除。若要保留回滚点，可加 `--keep-old`
  把旧文件改名保留 N 天（当前未做）。
* **暂停只在换库前**：`snapshot` 阶段不接受暂停（它本来就不阻塞读写，且中断会产生半成品）。
* **磁盘余量**：重建期间新旧两个文件同时存在，需要约 2× 库大小 + WAL 的空间，未做预检查。
* **认证**：运维页无登录，默认只适合内网/反代后使用；上线前应加鉴权。
* **检查去向只在内存**：旧库检查的「随后完成 / 中途取消」去向是会话内状态，重启后不再展示
  （旧文件已不存在，结论本就无意义）；跨重启只保留「未换库时的最近结论」。
* **检查依赖 POSIX 语义**：横跨换库的扫描靠「已打开 fd 继续读旧 inode」成立，
  仅限 Linux/Unix 部署（compose 镜像满足）；Windows 上删除使用中的文件会失败。
* **关机不停检查**：进程退出时若有扫描在跑，`stop()` 的 WAL 折叠最多等 15 s；
  容器场景由 daemon 线程随进程退出，无额外影响。
* **`.next` 损坏后的重试**：若瘦身因「新库 quick_check 未通过」失败，页面上的重试默认
  `resume=true` 会复用同一个坏文件而再次失败；需用 `POST /api/slim {"resume": false}`
  重新快照。后续可让失败后的重试自动丢弃损坏的 `.next`。
* **未在真实 Docker 里跑**：当前环境没有 Docker，`Dockerfile` / compose 只做了静态校验；
  上述现场实测是在宿主机用同一入口 `scripts/entrypoint.py`（waitress）完成的。
  发布前请在目标机 `docker compose up --build` 跑一遍上面的两个故障注入场景。

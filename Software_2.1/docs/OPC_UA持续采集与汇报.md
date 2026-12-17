# CNC 的 OPC UA 持续采集与故障恢复

[返回项目总览](../../README.md) · 下文保留 2026-12-16 下午批次的原始行号、计数和当时的 Git 状态。晚间复核是另一批次。实验库与日志链接仅本机有效。

## 周五汇报一页稿

**已验证**　2026 年 12 月 16 日，历史合成的 CNC 数据通过本机真实 OPC UA 通信写入 SQLite。首次连不上、传输中停服两种情况下，客户端都能自行恢复。断线期间可能漏数，现场设备尚未验收。

```text
历史仿真值 → 独立 Server 的四个节点
                   │ opc.tcp 订阅，一个节点变化一条通知
                   ↓
         Client → 有界队列 → 解析、统一封装、校验 → SQLite 提交 → 回读
```

### 约 90 秒口头稿

“这次接入的是数控机床 CNC_01。以前工厂文件里有电流和温度，但文件本身不能证明协议已经接通。我把这些仿真值放进本机独立的 OPC UA 服务端，采集程序只通过网络读取。MQTT 按主题收消息，这里是先建立会话，再订阅主轴电流、电机温度、主轴负载和报警码四个节点。哪个点变化就处理哪个点。

比如恢复后服务端写入电流 2.961461 安，客户端收到了这个节点的值、良好质量和时间。程序把它归到设备 E-ASM，校验后写入数据库，第 144 行可以查到。质量差就记录质量问题，不拿零代替。设备报警和网络掉线也分别处理。

我做了两次故障实验。第一次先开客户端，连接被拒，程序等待后自己重试。第二次在连续写库时关掉服务端，数据库停在 139 行。服务恢复后，原客户端重新订阅，先收到四个当前值，接着收到新的电流变化。这个新值和服务端写入时间都对上了。实验说明可以恢复未来的采集，断线期间有没有漏掉变化，还需要历史记录才能确认。”

### 两段实测时间线

以下为北京时间，日志为 UTC。主客户端 PID 52048，全程未重启。

| 故障 | 发生与处理 | 恢复证据 |
|---|---|---|
| 启动时无服务 | 17:47:32.758 发起连接，34.794 被拒，等待 1 秒。34.861 启动测试服务 | 35.797 重试，35.830 订阅成功，35.883 首次提交 |
| 写入中停服 | 17:47:50.590 强停本轮 Server，50.596 检测到断开。等待 1 秒后尝试被拒，再等 2 秒。53.690 和 56.202 都是 139 行 | 56.210 启动新 Server，正在进行的连接仍超时，再等 4 秒。17:48:02.691 重订阅成功，02.839 收到首个后续电流变化 |

[主库](../acceptance/opcua/20261216_174732_755600/cnc.db) 的两条主轴电流证据均为 Good、Float、initial=false。以下为客户端接收时间，精确到微秒。

| rowid | 北京时间 | 电流 A | message_id |
|---|---|---|---|
| 139 | 17:47:50.582512 | 3.0078649520874023 | 02c70c85-28f7-4a83-91fd-5576a28d2329 |
| 144 | 17:48:02.839355 | 2.961461067199707 | 52f21e87-0022-47b0-ae89-ba69e408d408 |

**导师可能追问**

- **旧值算新变化吗？** 第 140–143 行标为首值，表示新订阅看到的当前状态。第 140 行电流与最初相同。第 144 行的源时刻 17:48:02.797118 晚于重订阅，和新 Server 日志完全一致。
- **怎么判断掉线？** 没变化也会有订阅保活，客户端还检查会话。相同值再写一次并静默 4 秒，只有原来的 4 行，随后变化照常接收。
- **恢复后漏没漏？** 停服时没有补造记录，程序没有历史回补。另一次突发实验中服务端写了 120 次，小队列客户端只收到 64 条，主动丢弃 63 条，落库 1 条。不能承诺无损。
- **如何现场演示？** 在本机 Software_2.1 下运行下面命令。约一分钟生成新编号，输出目录内打开 result.json.log 看 before、after 与 offline_rows。每轮中断时的行数会变。

```powershell
.\.venv\Scripts\python.exe -B -X utf8 -m scripts.accept_opcua
```

---

## 工程复核

### 入口与证据

以 Software_2.1 为工作目录。Python 3.14.6，asyncua 2.2.0。独立预验环境 .task_work/ua21 和缓存 .task_work/ua21-cache，正式实验用本项目 .venv。预验首次 pip 因沙箱代理超时，获准后下载。共享环境用 pip install asyncua==2.2.0 添加缺失依赖，原 requests 2.34.2、pymodbus 3.16.3、paho-mqtt 2.1.0 及已有间接依赖版本保持不变。

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -B -X utf8 -m unittest discover -s tests -p test_opcua.py -v
& $py -B -X utf8 -m unittest discover -s tests -v
& $py -m pip check
& $py -B -X utf8 -m scripts.accept_opcua
& $py -B -X utf8 -m scripts.accept_opcua --four
```

普通演示只用倒数第二条。最后一条另起新批次，依赖本机已有 MQTT 工具、隔离 ERP 源库、工厂虚拟环境和空闲回环端口。勿与其他协议验收并行。单独长跑可在自有夹具在线时用 `& $py -B -X utf8 -m data_connector.runners.opcua_runner acceptance/opcua/demo_01.db --port 4840`，换未使用的库名，按 Ctrl+C 停止。无服务时会持续退避。

- 主验收 [结果](../acceptance/opcua/20261216_174732_755600/result.json.log) · [客户端](../acceptance/opcua/20261216_174732_755600/client.log) · [第一台 Server](../acceptance/opcua/20261216_174732_755600/first.server.log) · [重启 Server](../acceptance/opcua/20261216_174732_755600/second.server.log) · [全套 164 项通过，含 OPC UA 6 项](../acceptance/opcua/20261216_174732_755600/regression.log) · [依赖检查通过](../acceptance/opcua/20261216_174732_755600/pip.log)。客户端行 1–16、188–231、335–347。强停时库内 Publish 任务报告连接关闭，随后执行清理与退避。
- [四协议结果](../acceptance/opcua/20261216_174855_534145/four.json.log) · [同库](../acceptance/opcua/20261216_174855_534145/unified.db) · [客户端](../acceptance/opcua/20261216_174855_534145/client.log)。MQTT V2 会话结束后，复用 scripts/accept_mqtt.py 的 replay、append_other_protocols、readback。顺序实测 MQTT 155、HTTP 13、Modbus-TCP 1，再追加 OPC-UA 5，共 174。前 169 条 12 列不变，完整性检查通过。未验证四路并发写入或业务关联。新进程日志和 ERP 副本在 .task_work/opcua_four/20261216_174855_534145/，1883、8001、15020 启动前核空、退出后无监听。未操作 MQTT 原验收目录。
- 独立复查主库可用下列只读查询。两批库不可相加。

```sql
SELECT rowid,message_id,received_at,raw_data,
       json_extract(metadata,'$.generation') AS generation,
       json_extract(metadata,'$.initial') AS initial,
       json_extract(metadata,'$.quality') AS quality,
       json_extract(metadata,'$.source_timestamp') AS source_utc
FROM internal_messages WHERE rowid BETWEEN 139 AND 144 ORDER BY rowid;
```

### 代码与数据契约

| 文件及行号 | 职责 |
|---|---|
| [opcua_config.py](../data_connector/opcua_config.py#L19) | Station 和唯一节点表。固定回环地址、端口优先 4840，占用则验收脚本另选空闲端口。设备映射来自配置 |
| [transport/opcua.py](../data_connector/transport/opcua.py#L15) | subscribe 建会话，查 NamespaceArray 和节点类型，建暂停发布的 Subscription，核对四个 MonitoredItems 的结果、编号，再启用。Publish 回调逐项封装 RawMessage，保留 SDK 解码的 DataValue |
| [runners/opcua_runner.py](../data_connector/runners/opcua_runner.py#L81) | run_opcua 装配。collect 第 48 行管重试与队列，consume 第 23 行在单独线程创建、使用、关闭 SQLiteSink。命令行第 108 行 |
| [parser/opcua.py](../data_connector/parser/opcua.py#L8) | parse_opcua 校验标量类型、范围、质量，返回一条 equipment ParsedRecord |
| [pipeline.py](../data_connector/pipeline.py#L13) | run_pipeline 调用零参 lambda 交付当条 RawMessage，复用 normalize（normalizer.py 第 12、39 行）、validate（validator.py 第 6 行）、SQLiteSink.save_batch（sink/sqlite_sink.py 第 197 行，222 提交、228 回滚） |
| [opcua_test_server.py](../scripts/opcua_test_server.py#L27) | serve 独立进程读仿真素材，按场景更新，不等待链路消费 |
| [accept_opcua.py](../scripts/accept_opcua.py#L107) | server 第 55 行、client 第 93 行、experiment 第 107 行；append_cnc 第 211 行、four_protocols 第 225 行 |
| [test_opcua.py](../tests/test_opcua.py#L23) | TestCNC 与第 58 行 TestRunner，离线测试替身只用于单元测试 |

**来源和寻址**　Project 2/minimal_factory/simulation/field_protocols.py 第 142–159 行只生成本地帧。原工作区 .task_work/p1_local_20261123/proof/runs/SIM-16fd703a885b47fe8f929107e94aeafa/ 的 protocol_messages.jsonl 第 2 行提供首值，telemetry.jsonl 筛出 361 条 OPC-UA 正常样本。按零基序号取 1–120 连续更新、121–240 突发、241 恢复正常、300 故障及恢复对照。过载另取 .task_work/p1_local_20261123/worktree/minimal_factory/synthetic_signals/generated_v1/cnc_overload.jsonl 第 1 行，按 P1 规则注入质量故障。NaN、Uncertain、缺点、存储触发器和停服为主动注入。不把工单、run_id、虚拟时间或诊断文案当成网络字段。

**实测协议**　opc.tcp://127.0.0.1:4840/cnc/，匿名 NoSecurity，仅本机。夹具注册 urn:task21:cnc，实际索引 2，原帧未给 URI。NodeId 前缀 ns=2;s=Channel1.CNC_01.，三个 Float 为 SpindleCurrent、MotorTemperature、SpindleLoad，UInt16 为 AlarmCode。四个首值回读依次为 3.0217459201812744、30.565000534057617、50.36199951171875、0，按单精度转换核验。源时是夹具写值时间，服务时间来自 Server，接收时间为回调 UTC。前两项保留在 metadata，缺失存 null。公共 Normalizer 顶层源时只识别 created_at，故不伪造业务时间。设备提示 Equipment/E-ASM，context 为空。

**协商与恢复**　P1 的 1000 ms 用于默认请求，四协议批和小队列批实返 1000 ms。主实验加速至 50 ms，实返 50 ms。采样请求 0，服务端分别修订为 1000 和 50 ms，每项队列 64、满时丢旧，保活计数 3、寿命计数 60。夹具按写入触发通知，可在同一发布周期返回多条，不能从协商值推算现场采样完整性。Client 请求超时 3 秒，watchdog 每约 1 秒检查 ServerState。Publish 空保活刷新活跃时间，连续缺失按三倍保活周期加两秒的窗口定期检查。会话丢失或订阅状态故障退出当前会话，调用 disconnect 关闭订阅，重建新 Client。失败后等 1、2、4、8 秒，之后每次最多 8 秒，成功即重置，可取消。配置 URI 或类型不匹配直接报错；节点不存在会记录 UA 错误并退避。两台 Server 均分配订阅号 78，不能用编号判断恢复。看连接尝试代次 2 → 5、四个不同首值节点、后续唯一变化及源时间对照。

### 数量、失败与限制

- 主库两台 Server 日志共 138 + 121 次写值，另有两组各 4 个初始节点。同值重写 1 次无通知，突发 120 次只有 64 条进入主客户端。核算为 259 + 8 − 1 − 56 = 210 条通知。主队列容量 256，选取 210，溢出 0，NaN 拒绝 1，SQLite 触发器 ABORT 1，提交并回读 208，未处理 0。失败事务回滚后可继续写。连续段每次写后等待约 65 ms，共 120 个不同源时刻、17 个循环数值，相邻均变化，逐项值和时间核对通过。
- Good 204，含报警码 1。Bad 3，Uncertain 1，均只记质量诊断。该版本数值 0x803C0000 与 BadOutOfRange 一致。实测 Bad 的 Variant 为 Null，第 125 行没有正常电流；第 129 行 Uncertain 保留诊断温度 95.6719970703125。正常值和坏质量可分别查询。
- burst.db 为同轮另一客户端，容量 1，满时丢新并计数。含首值共 68 条，溢出 65，提交 3。只看突发段为 64、63、1，未交给客户端的 56 次不能计为应用队列丢弃。服务端日志与通知差额可见，未设计现场丢包定位。missing.db 缺 AlarmCode 报 BadNodeIdUnknown，0 行。retry.db 连续两次拒连，在 2 秒退避中约 8 ms 停止。
- 正常停止先取消网络，排空已入队记录再关闭 SQLite。主验收结束无待处理 asyncio 任务，只剩 MainThread，所有自启进程均已等待退出，端口可以重新绑定。另用独立客户端子进程，通过 threading.Timer(3, _thread.interrupt_main) 触发 Python SIGINT 路径，见 [interrupt.log](../acceptance/opcua/20261216_174732_755600/interrupt.log) 和 interrupt.db，4 条提交，退出码 0。未模拟物理按键。
- 早期批次 174110 因误把 120 次变化当作 120 个不同数值而断言失败，改为按相邻变化和独立源时刻逐条核对。174240 初验停机 138 行。174510 沙箱无法核验 Windows 监听，保护性退出，获准后 174555 初次四协议通过。改为四项核验后再启用发布，并让主客户端在第二台服务退出前正常停止，最终采用上方 174732 和 174855 两批。未覆盖物理断网、网络黑洞、真实设备、证书、长期高负载、历史回补或恰好一次。内存队列、断线和数据库失败均可能丢数据。

### Git 与并行边界

2026-12-16 北京时间约 17:50。Project 2-task21 的 feat/task21-rest-learning-20261125 前后均为 c8ab73d99515acdd47c5db135251a95603e00d8e；Project 2 的 codex/p1-original-sync-20261125 前后均为 1b7ebec038ef8e587c85ddfd15ced3b0df6afcdc。未执行 Git 写操作。初始已有 .gitignore、根 AGENTS.md、normalizer、规划文档、requirements、test_normalizer、项目索引修改以及 MQTT 未跟踪文件。本轮新增上表 OPC UA 专用 7 个 Python 文件、本文，仅向 requirements.txt 原三行后追加 asyncua==2.2.0。MQTT V2 并行更新其自身文件和规划文档，未由本轮覆盖。两侧工厂源码和历史素材只读，未查询正式业务状态。

SHA-256 前 12 位，公共 models 0F366E4DB54C、normalizer 2676876CC82F、pipeline 23BD792D07EF、validator B8B70BBDF001、软件 AGENTS CFDACCEB9982 均不变。requirements B09E04D81CE0 → 97E03A23322E，规划文档 327823964FE0 → 3CD441732143。实验输出仅用已忽略的 .db、旁文件、.log 和 .task_work。没有提交、推送或改第二层。工程自验完成，个人复述与外部审查待进行。

### 可复制给 Gemini 的只读审查提示

```text
请只读审查 D:/AAA-Myproject/postgraduate/Project 2-task21/Software_2.1 的 OPC UA 未提交交付。按严重性给出文件行号、证据、复现条件、最小修复建议及是否阻塞。禁止改文件、运行服务、访问正式库和 Git 写操作。引用本文件的两个 HEAD、初末差异和 2026-12-16 17:50 核查边界，新增提交为 0。检查七个 OPC UA 专用 Python 文件、requirements、公共 Pipeline/Normalizer/Validator/SQLiteSink。将历史 P1 合成素材、实际网络传输、主动注入和未测现场分开。
核对 acceptance/opcua/20261216_174732_755600 的 client.log、两份 Server 日志、result.json.log、各实验库、regression.log、pip.log，以及 20261216_174855_534145 的 four.json.log、unified.db。检查四项注册确认、时间和质量、首值和保活、会话清理、重试取消、满队列、线程归属及回滚。复算 210 收到、208 提交和第 139–144 行，另核小队列突发 120→64→1 与四协议顺序同库 174 行。审查 164 项测试是否支撑结论，标明缺证范围。正式业务状态未查，未验证现场、无损和异常级联。当前停在工程自验，用户学习程度未评估，下一步仅只读反馈。
```

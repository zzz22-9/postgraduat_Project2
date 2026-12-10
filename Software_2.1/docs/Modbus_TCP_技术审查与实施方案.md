# Modbus TCP 技术审查与实施方案

日期：2026-12-09（北京时间）。适用范围：Software_2.1 第一层 Data Connector。当前阶段为 Modbus TCP 接入准备，未完成真实通信或端到端验收。

## 1. 阶段目标与事实依据

REST 阶段已完成真实 HTTP 与 SQLite 端到端验收（4 条 ERP 订单、9 条 MES 工单，67 项自动化测试为用户此前本地运行证据），不重复开发。当前按 Modbus TCP → MQTT → OPC UA → 多协议联合验证 → 最终工程验收与汇报推进。PostgreSQL/MySQL 输入连接器仍为独立待办。

已读取远端 Minimal Factory README、simulation/field_protocols.py、Robot 样本及 manifest.json，并核对用户提供的本地 README 输出。现有 Modbus 帧为 local_frame，未取得真实 TCP Server/Client 通信证据。使用既有合成数据经真实协议传输，不能宣称真实传感器或工业现场设备已接入。

远端审查基线为 47ccf8a013f4d7b5137dfd8f6d5acd7bf69e08ee。用户本地输出显示 HEAD 为 2beadac，REST Transport 修改、REST Runner 目录及专项测试尚未提交，另有既有文档和根 AGENTS.md 修改。已阅读用户贴出的实际本地 rest_runner.py，确认 partial 装配、接口与记录类型检查、SQLiteSink 初始化、run_pipeline 调用及 finally 关闭连接。远端缺少 Runner 文件不代表本地未实现。本记录单独提交云端，不覆盖或同步用户本地未提交成果；后续 Git 同步须先核对差异，不直接 pull、强推或清理。

参考：[项目现状与真实协议接入规划](./项目现状与真实协议接入规划_2026-12-03.md)、[Minimal Factory README](../../minimal_factory/README.md)、[现场协议实现](../../minimal_factory/simulation/field_protocols.py)、[素材清单](../../minimal_factory/synthetic_signals/generated_v1/manifest.json)。

## 2. Gemini 独立审查与逐项裁决

Gemini 未取得最新本地源码及具体点表，基于阶段同步说明提出七项意见。ChatGPT 结合远端源码及用户提供的本地输出核对。以下为设计裁决，不是实施或测试结果。

| 编号 | 原意见及优先级 | 裁决与理由 |
| --- | --- | --- |
| 1 | P0：Transport / Parser 边界 | 采纳。Transport 负责 TCP 连接、FC03 请求、协议响应及错误处理、关闭资源和 RawMessage 封装；不写入业务物理量字段。Parser 不导入 pymodbus，不接收其响应对象；按点表解码并输出 ParsedRecord。 |
| 2 | P0：真实通信夹具与证据 | 采纳。独立 loopback Server，明确实际端口；记录真实 FC03 请求，服务关闭后验证读取失败，改变服务端寄存器后重读验证变化。Mock 只用于单元测试。 |
| 3 | P0：payload 与时间契约 | 部分修正后采纳。Modbus payload 使用大端 UInt16 字节数据区；公共 RawMessage.payload 已定义为 Any，不改为全协议 bytes 强制约束。Validator 已允许 source_timestamp 与 source_time_field 同时为 None，不修改。metadata 保存原始寄存器及通信参数。 |
| 4 | P0：地址和点表 | 采纳。使用现有点表、FC03、Unit ID 1、线上偏移 0、数量 4；明确参考编号和实际 PDU 偏移；按已核实缩放规则解码。 |
| 5 | P1：复用 Pipeline 与 Normalizer | 部分采纳。复用 run_pipeline、Validator、SQLiteSink；采用独立 Runner 装配。Normalizer 现仅支持 order/work_order，增加 equipment 分支。暂不采纳字典分发重构，三种类型下保留清晰的最小变更，避免不必要抽象。 |
| 6 | P1：工程测试覆盖 | 采纳并细化。单元、真实通信集成、端到端三层测试。覆盖正常、连接拒绝、超时、Modbus 异常响应、payload 长度不符、校验失败零写入等。Parser 的截断字节测试不等同于 TCP 异常报文测试；后者需独立网络异常夹具，不能用前者冒充。 |
| 7 | P1：最终验收证据 | 采纳并修正命名。归档全量测试、真实通信日志、独立只读 SQL、原始寄存器与解码入库值对照。采用源端现有协议名 Modbus-TCP，而非 Gemini 提出的 modbus_tcp；不在本阶段重构全项目协议命名。 |

## 3. 已核实设备及点表

设备 Robot_01，设备编号 E-MOVE。来源为 synthetic_signals/generated_v1/robot_normal.jsonl、robot_overload.jsonl。现有 build_robot_modbus_message() 读取 holding_registers 并构造本地帧，不启动真实 Server。

| 参考编号 | PDU 零基偏移 | 字段 | 数据类型 | 解码 |
| --- | --- | --- | --- | --- |
| 40001 | 0 | current_a | UInt16 | /1000，A |
| 40002 | 1 | temperature_c | UInt16 | /10，℃ |
| 40003 | 2 | load_percent | UInt16 | /10，% |
| 40004 | 3 | alarm_code | UInt16 | 不缩放；现有素材 0 正常、1 过载 |

Unit ID 1，FC03（Read Holding Registers），起始偏移 0，数量 4，每寄存器 2 字节，大端序。不能把点表编号 40001 直接传给 Client。正常样本首行 [2417, 285, 604, 0] → 2.417 A、28.5 ℃、60.4%、0；异常样本首行 [4421, 886, 1105, 1] → 4.421 A、88.6 ℃、110.5%、1。工程量对照以寄存器缩放后的量化值为准，不要求与量化前的合成浮点数完全相等。

## 4. MVP 数据契约与模块边界

- Transport 拟新增 transport/modbus_tcp.py。接受 source_id、host、port、unit_id、start_address、count、timeout 等采集配置；输出 RawMessage。protocol 为 Modbus-TCP；endpoint 如实反映隔离 TCP 服务地址和读取范围；received_at 为实际带时区 UTC 采集时间。
- payload 为从真实 Client 返回的 UInt16 值按大端序重新打包得到的寄存器数据区（本点表 8 字节），不是抓取的完整 MBAP/PDU 或 TCP 报文。metadata 保留 host、port、unit_id、function_code、start_address（线上偏移）、register_count、raw_registers；点表参考编号 register_reference_start=40001 由已知点表配置或 Parser 补充，不能假称来自网络响应。重复保留原始寄存器整数用于可追溯及一致性验证。
- Parser 拟新增 parser/modbus_tcp.py。校验协议、地址范围、寄存器数量、payload 类型及长度；以 payload 解包为准，核对原始寄存器 metadata，再按点表解码。每次四寄存器读取形成一条设备 ParsedRecord（单元素列表），record_type 拟为 equipment。物理量字段与原始寄存器均须可追溯。
- Normalizer 最小扩展 equipment 类型，生成 Equipment 对象提示；不生成正式语义对象，不改变既有 order/work_order 行为。设备身份必须来自显式且可信的采集配置。建议将 source_id 与 equipment_id 区分，具体由 Runner/Parser 如何传递设备绑定仍待最终确认；不能根据寄存器数值猜测设备身份，亦不能让 Transport 承担业务映射。
- 四个寄存器不含工单、工序、run_id 或绝对源时间。缺失的关联不补造；若以后引入额外来源关联，必须明确其独立来源和绑定方式。source_timestamp、source_time_field 均为 None；仿真相对时间不能伪装为 UTC 时间。
- Runner 拟新增 runners/modbus_runner.py，参考本地 REST Runner，先检查配置，再 partial 装配 Transport 与 Parser，调用现有 run_pipeline，finally 关闭 SQLiteSink。Transport 自己负责关闭其 Client。
- 公共 models.py、pipeline.py、validator.py、sink/sqlite_sink.py 保持不变为目标；仅在实际发现契约缺陷时另行审查，不预先重构。既有 SQLite 严格 JSON 约束意味着持久化字典中不能直接放 bytes 或 SDK 响应对象。

## 5. 本地环境证据

用户实际 PowerShell 输出：Python 3.14.6，Software_2.1 独立 .venv；PyModbus 安装前未找到，随后成功安装 pymodbus==3.16.3，导入输出 3.16.3，pip check 输出 No broken requirements found. 用户确认已消除 requirements.txt 中重复追加的依赖行，预计保留 requests==2.34.2 和 pymodbus==3.16.3；去重后未提供完整终端输出，远端 requirements.txt 尚未同步。具体 Client/Server API、地址偏移行为、请求日志接口及可用端口须以已安装版本的实际检查和测试为准。

## 6. 实施顺序与验收条件

1. 先检查本地已有 Robot 素材及已安装 PyModbus Server/Client API、隔离端口，准备轻量独立 Server 夹具，加载现有寄存器样本，不写正式数据。
2. 独立 Client 先证明真实 FC03 请求/响应、服务关闭失败及寄存器变化后的重新读取；避免同时开发所有层导致故障难以定位。
3. 分步骤实现 Transport、Parser、Normalizer 最小扩展、Runner，每步明确输入输出和必要测试。
4. 单元测试覆盖正常及异常处理；真实 TCP 集成覆盖实际请求、协议异常、连接失败、超时及动态改值；端到端验证真实 Server → Runner → 现有 Pipeline → 独立临时 SQLite。异常时不得生成成功消息或部分写入。
5. 独立只读 SQLite 核验行数、message_id 唯一性、protocol、设备身份、原始寄存器与工程量、UTC 接收时间、源时间 NULL；逐字段对照实际服务端值。
6. 回归原有 67 项与新增测试，归档实际运行命令、结果、真实请求日志、SQL 结果及限制。当前不声称任何 Modbus 测试通过。
7. 在验收后更新主规划及推进日志，检查 Git 差异，按授权精确提交至开发分支；不得提交虚拟环境、数据库或实验日志。

## 7. 安全边界与当前停点

不修改 Minimal Factory 核心仿真逻辑、正式数据库及历史仿真产物。Server 仅绑定隔离 loopback 地址，Client 使用只读 FC03，不连接文档示意的 192.168.10.30:502。测试输出数据库独立，实际端口未定。业务代码由用户分步参与开发，Gemini 独立审查，结论逐项核验。

当前停点：点表、审查裁决和本地依赖准备已完成；设备身份绑定细节、实际 API 和端口仍需核实；尚未启动 Modbus TCP Server、尚未实现 Modbus 适配器或进行真实通信。下一步为隔离真实 TCP Server 准备。本次云端操作仅新增此文档，不同步本地 REST Runner 或 requirements.txt，不修改其他代码或文档。

## 8. 2026-12-10 进度更新与第二轮 Gemini 独立审查裁决

本节为最新状态，覆盖前文关于 API、端口未定及尚无真实通信证据的历史描述，保留原审查记录。

### 8.1 已取得的实际证据

- 本地 Python 3.14.6 / pymodbus 3.16.3；通过实际源码确认旧 datastore Context 类已弃用；直接使用 pymodbus.simulator 中 SimData、SimDevice、DataType，及 ModbusTcpServer。SimData 的列表 values 使用默认 count=1，地址从 0 开始。单 SimData 属共享寄存器模式，本夹具仅验收 FC03，不宣称四类寄存器隔离。
- 用户已创建 Software_2.1/scripts/modbus_test_server.py，静态版本已启动在 127.0.0.1:15020，Unit ID 1；独立 Client 真实 FC03 请求 address=0、count=4、device_id=1，成功返回 ReadHoldingRegistersResponse(dev_id=1, transaction_id=1, registers=[2417, 285, 604, 0])，与原始首行一致。响应的 count 属性显示 0，不作为读取数量依据，使用实际 registers 长度。
- 仅静态真实通信已通过。动态回放、服务端请求日志、异常通信、正式 Modbus Transport/Parser/Normalizer/Runner、SQLite 端到端及全量回归均待实施或验收。未同步本地 Server 和依赖文件。

### 8.2 上游核查与选型

核查基线：5fda38085b84c88a07d646ae3bf5e09e81521706（GitHub 已提交版本，不代表未提交本地代码）。
- simulation/engine.py L60、L282 使用 simpy.Environment() 和 env.run()，非墙钟步进。
- engine.py L121-L152 与 simulation/continuous.py 已实现虚拟时间下基于可追溯合成模板的连续派生信号及 telemetry.jsonl 写入，不能说完全没有连续信号生成；不是真实物理传感器模型。
- simulation/field_protocols.py L197-L222 从素材读取并编码 local_frame；simulation/service.py 已有线程池与 telemetry 只读读取方法，但在本次检查的模块中未发现现成的 SimPy 到 asyncio Modbus Server 桥接。
- 因此采纳方案 B（完整离线序列回放 + 真实 TCP），淘汰 A（仅两条固定样本切换），C（在线仿真联动）归 minimal_factory 后续独立任务；不在当前主线改造上游。Gemini 的三个前置条件作为范围控制启发，不视为实现在线联动的普遍必要条件。

### 8.3 第二轮审查逐项裁决及回放契约

| 意见 | 裁决 |
| --- | --- |
| 方案 B、测试桩归 scripts，正式业务不依赖测试桩 | 采纳 |
| 独立更新节拍与 FC03 轮询 | 采纳，不以读取触发下一样本 |
| 时间戳 | 修正后采纳：received_at 为实际接收 UTC，source_timestamp/source_time_field 均为 None |
| 20 正常 / 10 过载 / 恢复 | 修正后采纳：远端实际两份素材各 12 条，sample_interval_s=1，全部按文件顺序循环回放，正常报警 0、过载报警 1；不编造额外样本 |
| 配置注入 | 采纳显式设备绑定、既有点表，不引入通用配置框架；E-MOVE 是设备身份，Robot_01 是名称，source_id 独立；物理量换算在 Parser，Server 只回放 UInt16 |
| 正式适配器实现 | 采纳功能边界，沿用函数式 API 与 partial Runner 装配，不强制引入三个新类；按第4节模块路径实现 |
| 验收和回归 | 采纳，沿用第6节；不声称本地尚未运行的测试通过 |

Server 固定 1 秒更新，顺序为正常 12 条→过载 12 条→恢复正常并循环（名义周期 24 秒）。Client 手动验收建议独立 0.5 秒轮询；该参数仅为测试设置，不保证操作系统调度下每个样本必被采集，也不是正式工业采集频率。回放工况切换是测试剧本，不代表真实物理过程。启动前一次性只读加载并校验两份素材；回放期间更新内存寄存器，记录实际请求/响应和样本索引；退出释放 Server。保留用户原有学习注释，修正因代码变更而不准确的描述。无需再重复已完成的 API 检查。

### 8.4 当前实施顺序

1. 本节记录选型及点表（点表沿用第3节）。
2. 一次性完善现有 scripts/modbus_test_server.py，保留学习注释；不修改 minimal_factory、正式适配器或原始素材。
3. 独立 Client 验收动态序列、报警触发/恢复、真实请求日志、非法地址和停止服务后的失败；超时等专项按既定测试计划覆盖。
4. 完成正式 Modbus Transport、Parser、Normalizer 最小扩展、Runner；既有 Pipeline、Validator、SQLiteSink 尽量保持不变。
5. 独立临时 SQLite 验收、原 67 项及新增测试全量回归，归档证据，再进入 MQTT。

本次仅更新云端此文档；用户本地代码及未提交成果不受影响。后续同步应先核对差异，不直接 pull 或覆盖本地文件。

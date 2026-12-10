# Modbus TCP 技术审查与实施方案

日期：2026-12-09（北京时间）。适用范围：Software_2.1 第一层 Data Connector。最新状态见第12节：V1 本机真实通信、落库与连接拒绝保护已通过，独立审查和工程收尾待完成；前文保留历史过程。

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

## 9. 2026-12-10 动态通信、Transport 验收及第三轮 Gemini 独立审查裁决

本节覆盖此前有关动态通信、Transport 尚未实施及配置契约待定的历史状态。以下区分实际运行证据与拟实施设计，未修改任何本地业务代码。

### 9.1 实际进度和验收证据

- 用户本地动态 Server 实际输出正常12条、过载12条及恢复正常样本，独立 Client 实际读取变化值并观察报警恢复；已看到18次请求/响应配对日志。不能把计划的54次轮询当成已观察次数，也不声称所有样本均被 Client 读取。单设备真实通信成立；多设备 Server 尚无实际验收证据。
- 停止 Server 后独立 Client 输出 Connection to (127.0.0.1, 15020) failed: timed out、Connected: False，证明该次停止服务后的连接失败；不等同于已验证请求响应超时或非法地址。
- 用户已完成本地 data_connector/transport/modbus_tcp.py 编写和学习，并手动调用 fetch_modbus_tcp(source_id="MODBUS_01", host="127.0.0.1", port=15020, unit_id=1, start_address=0, count=4)，实际返回如下：
  - source_id=MODBUS_01；protocol=Modbus-TCP；endpoint=modbus://127.0.0.1:15020/unit/1/holding-registers?address=0&count=4。
  - received_at=2026-12-10 07:53:28.795439+00:00；payload 类型 bytes；十六进制 09 71 01 1d 02 5c 00 00；长度8；metadata 中 host、port、unit_id、function_code=3、start_address、register_count=4 与请求一致；raw_registers=[2417,285,604,0]。
- 上述证据支持一次真实 FC03 采集和 RawMessage 封装成功；动态独立 Client 验证不是正式 Transport 自动化验收。Parser、Normalizer 扩展、Runner、SQLite 端到端、协议异常响应/响应超时专项及全量回归尚待开发或验证。
- Transport 现采用每次调用建立并关闭连接的单次采集方式。Modbus 为主动轮询而非被动订阅；短连接不等于不能持续轮询，但不具备连接复用。后续周期调度、长连接、断线重连独立规划，现不重写已通过手动验证的 Transport。
- 实际 RawMessage 中仅有通信寻址，无 E-MOVE/Robot_01 业务身份。已读取 robot_normal.jsonl 首行确认身份和寄存器；该身份需由可信的外部绑定提供，不能根据 Unit ID 或寄存器值猜测。

### 9.2 第三轮独立审查逐项裁决

审查依据：用户提供的 Gemini 第三轮审查文本、上述本地实际输出、GitHub 当前分支已提交源码（非最新未提交本地源码）。已重新核对 models.py（a69c03b5）、normalizer.py（fb7ece7e）、validator.py（0506f3ab）、sink/sqlite_sink.py（bd111f05）及 minimal_factory/synthetic_signals/generated_v1/manifest.json（6f148cc5，均为文件 blob SHA 前缀）。

| 意见 | 裁决 |
| --- | --- |
| 外部可信配置绑定设备身份；采集侧身份与语义对象层分离 | 采纳。只提供设备身份和对象提示，不做跨系统实体对齐、关系建模。 |
| Runner 装配 Transport/Parser，保留 Pipeline 等公共接口 | 采纳。保持函数式 API、partial，不引入通用配置框架。 |
| RawMessage.payload 统一 bytes | 修正。实际公共模型为 Any，仅 Modbus V1 明确 bytes；不限制其他协议，不修改 models.py。 |
| 短连接及后续有状态 fetch 接口 | 采纳为当前取舍及未来可能方案；不提前实现长连接。 |
| schema_version + endpoints 数组 | 采纳。每个 endpoint 表示一个采集块，而非必然一台物理设备；同一 equipment_id 可以绑定多个块，source_id 按采集块唯一。 |
| divisor、value_type、Decimal | 部分采纳。使用整数 divisor 和显式 int/float；int 要求 divisor=1 并保留原始整数，float 使用 raw/divisor；当前点表 2417/1000=2.417、285/10=28.5、604/10=60.4，无需 Decimal，且转回 float 也不保证所有十进制值精确表示。 |
| data_type、byte_order、function_code、register_ref、unit 等 | 采纳。V1 只支持 FC03、uint16、big；不支持值启动即拒绝，不宣称已实现其他功能码、多寄存器类型或字节序。 |
| RawMessage 与配置身份及长度匹配 | 采纳。补充 payload 类型、canonical endpoint、metadata 类型及 raw_registers 一致性校验；解包以 payload 为准，不把 raw_registers 当第二解析数据源。 |
| Server 与 Connector 独立配置 | 采纳。两端不互相导入，不共享运行时配置；共同依据为已核实点表及上游素材、部署绑定。集成测试用独立预期值验证。配置校验不能证明现实物理设备身份，仍需现场配置/台账确认。 |
| 配置加载期静态校验 | 采纳，提升 P0。所有配置在连接、写库前校验；禁止静默错配。 |
| 多设备验收只做构造测试；上游仅 Robot 素材 | 修正。manifest 实际还列出 CNC_01/E-ASM 的 normal/overload 各12条；仅 Robot_01 已有真实 Modbus TCP 证据。当前真实端到端聚焦 Robot，不扩大范围、不伪造上游数据；双设备及同设备多块通过构造 RawMessage/配置的测试实际验证，不冒充多设备真实通信。 |

源码结论：ParsedRecord 可携带 equipment 类型及任意字典数据；Normalizer 当前仅支持 order/work_order，必须最小增加 equipment 分支（Equipment/E-MOVE，context={}，不虚构关系）；源数据无 created_at，source_timestamp/source_time_field 均 None。Validator 未限定 object_type 枚举，非空字符串的 Equipment/object_id 可通过现有通用约束；SQLiteSink JSON 字典允许 str/int/float/bool/None/list/dict，禁止 bytes、Decimal 等，表无设备类型限制。公共模型、Validator、SQLiteSink 不因 equipment 预先修改；尚待实际测试。

### 9.3 V1 最终设计基线（待实施）

路径 configs/modbus.json；顶层 schema_version="1.0"、endpoints 非空数组。每个采集块包括 source_id、host、port、timeout、unit_id、function_code、start_address、count、byte_order、equipment_id、equipment_name、source_doc、registers。source_doc 指向核实点表的来源说明（本项目为本文第3节及上游素材/manifest）；配置文件 Git 历史追踪映射修改，schema_version 是结构版本而非映射修订号。Parser 输出 metadata 补充 config_schema_version、source_doc，保留通信参数和 raw_registers。温度单位沿用上游 manifest 的 degC。

当前唯一实际配置：MODBUS_01 / 127.0.0.1:15020 / timeout=5.0 / unit_id=1 / FC03 / start_address=0 / count=4 / big / E-MOVE / Robot_01。
registers 各项含 register_ref、offset（相对于读取块起点）、field、data_type、divisor、value_type、unit：
- "40001", 0, current_a, uint16, 1000, float, A
- "40002", 1, temperature_c, uint16, 10, float, degC
- "40003", 2, load_percent, uint16, 10, float, %
- "40004", 3, alarm_code, uint16, 1, int, 空字符串

V1 配置加载约束：支持且严格校验 schema_version；非空身份/地址/字段/来源说明；端口、Unit ID、地址、数量、超时遵循现有 Transport 边界；数值严格区分 bool 与 int。source_id 全局唯一；相同 host/port/unit_id/function_code/start_address 不重复；同一设备可有不同采集块；同一设备编号的名称保持一致。每块 offset 为相对零基偏移且在范围内、唯一；V1 要求全部 count 个寄存器均有定义，不默默丢弃未配置寄存器；field 唯一且不能覆盖 equipment_id、equipment_name 或触发当前 Normalizer 的 created_at 源时间解析；register_ref 与本项目约定的 40001+start_address+offset 一致（仅支持该参考编号约定，不宣称适配所有厂商点表编号）；divisor 为正整数、int 时为1；FC03/uint16/big 以外拒绝。对明确设计的不同起始地址采集块，不预先禁止一切范围重叠；不将重叠自动解释为不同设备。使用标准库，是否采用 dataclass 由实际最小代码需要决定，不强制新框架。

Parser 输入 RawMessage + 已验证的单块配置，输出 list[ParsedRecord]（单元素）；校验 protocol、source_id、endpoint、metadata 中 host/port/unit_id/function_code/start_address/register_count 与配置一致（含严格数值类型），payload 为 bytes 且长度 count*2，解包后与严格 UInt16 整数列表 raw_registers 完全一致；按点表换算，data 包含设备身份及工程量，record_type=equipment。不直接依赖 pymodbus 或测试 Server。Normalizer 仅新增 equipment 分支；Runner 加载全部配置并校验后，通过 partial 按块装配并运行 Pipeline，每块一次采集，使用现有 SQLiteSink 并 finally 关闭。不同采集块是独立 Pipeline 调用，不声称跨块全局事务原子性。持续调度另立任务。

### 9.4 实施顺序与验收

1. 创建配置文件及最小加载校验逻辑；先确定契约，不改已验证 Transport。验证双设备配置、同设备多块、重复 source_id/寻址、非法点表、保留字段冲突及不支持类型，非法配置不得连接或写库。
2. 实现 Parser；验证正常/过载样本、int/float 类型、跨设备错配、协议/寻址不符、payload 类型/长度不符、raw_registers 不一致，构造双设备绑定测试；实际网络异常测试与构造数据测试分别标注。
3. 最小扩展 Normalizer equipment，验证 object_hint、空 context、源时间均 None，保持 order/work_order 行为。
4. Runner 装配；用真实 Robot Server 验收 SQLite 独立临时库，按实际服务端寄存器与独立预期工程量对照，检查设备身份、UTC 接收时间、源时间 NULL、原始寄存器、JSON int/float、配置来源；单次失败不得产生成功消息或该次部分写入；不宣称多块原子事务。
5. 补齐非法地址、连接失败、响应超时等既定专项及全量回归（原67项及新增），归档实际结果；未运行不得标记通过。然后进入 MQTT。

本节设计尚未实现，未创建 configs/modbus.json、未修改 Transport 或其他业务代码。云端仅追加本审查文档，不覆盖本地学习注释或未提交工作；同步仍需先核对 Git 差异。

## 10. 设备与协议分配及后续开发约束（2026-12-10 用户确认）

用户明确说明：项目原计划三台设备采用三种设备数据协议。当前仅采集 Robot_01 的 Modbus 数据是按原设备协议分配实施，并非 Modbus 缺少其他设备素材、必须补充真实多设备 Modbus 验收或适配器只能采集一台设备。本节澄清第9节相关表述。

核对已提交 minimal_factory/simulation/field_protocols.py（blob ac7cfed6）L19、L114–224、L234–241：Robot_01/E-MOVE 的设备数据采用 Modbus-TCP（holding registers）；CNC_01/E-ASM 采用 OPC-UA（节点值及状态）；Vision_01/E-QC 采用 HTTP-Vision-Webhook（图像引用和检测结果）。MQTT 在现有源码中是 MES 面向目标设备的 command/PUBLISH，支持不同设备编号，CLI 示例向 CNC 下发，不能等同于 Vision 设备数据协议。若后续拟改为 Vision MQTT 数据采集，应另行明确需求、Topic/载荷及验收，不擅自改变源端协议分配。已完成的 REST 验收仅覆盖 ERP/MES 订单、工单，不代表 Vision Webhook 已接通。

后续必须注意：
- Modbus 真实 TCP→SQLite 验收只绑定 Robot_01/E-MOVE；不把 CNC/视觉数据伪装为 Modbus，也不为测试改变上游仿真或生产端数据。多设备、多采集块配置及错配拒绝仍须用独立构造测试验证，区分测试能力与真实部署范围。
- source_id 标识采集块，equipment_id 标识业务设备；设备身份、协议寻址、点表来自可信部署配置/源端契约。Server 与 Connector 配置独立，不互相导入；一致性校验不能替代对实际部署身份的确认。协议专用配置不强行共享 Modbus 寄存器模型。
- 遵循第9.3节配置契约（endpoints、严格类型和唯一性校验、source_doc、FC03/uint16/big 限定、整数 divisor、报警 int、payload 解包与 raw_registers 核对、来源与身份匹配）；不硬编码设备映射，不虚构工单/工序/源时间，不重复编写已经验证的 Transport；单次采集与持续调度/长连接是独立问题。
- 下一步依序创建配置及加载校验、Parser、Normalizer 最小 equipment 扩展、Runner、真实端到端及回归验收。保持现有 Pipeline/Validator/SQLiteSink 公共契约；真实协议传输合成数据不等于接入真实工业现场设备。
- 后续 MQTT 和 OPC UA 分别依据实际消息 Topic/载荷及 NodeId/数据类型/状态/时间契约设计，不机械复用 Modbus Parser。MQTT 重点核对命令方向、设备身份及消息确认/线程边界；OPC UA 重点核对 CNC 节点和质量/时间语义。Vision Webhook 的真实接入范围独立明确，不与 ERP/MES REST 验收混同。
- 保留原有学习注释、明确调用链、禁止未调用函数和无需求抽象；关键节点更新 docs，Gemini 审查意见逐项核查记录；不重复已经通过的 API/静态通信检查。正式验收以实际日志、SQL 和测试结果为准，未执行不标记通过。

本次为用户确认的范围澄清及开发约束记录，不修改业务代码、配置或本地文件。

## 11. Runner 与配置校验组织方式裁决及当前停点

用户转达 Gemini 架构审查结论，确认采用方案 A：独立 data_connector/modbus_config.py（纯函数 load_modbus_config(path) -> dict）和轻量 Modbus Runner。三层配置、跨字段约束及独立测试已具备拆分必要性；不建立类、通用配置框架或额外数据模型。配置全量校验必须先于网络连接和 SQLiteSink 初始化；保留已有 Transport、Parser 的运行时校验，不重构公共模块。

配置版本透传意见：修正 Gemini 首选 Sink 包装方案，采用 Runner 包装 Parser，在 ParsedRecord.metadata 中注入顶层 config_schema_version，经 Normalizer 复制 metadata 后进入 Validator，再持久化；避免在校验后改变消息。不硬编码版本，不改变 config 输入、不修改 Parser/Pipeline/Normalizer/SQLiteSink 接口。现有 Validator 不专门要求该字段，故专项测试应实际确认其值及最终落库结果；这是架构裁决，尚未实现。Runner 路径此前第4节为 runners/modbus_runner.py，本轮转述为 data_connector/modbus_runner.py；实际 Runner 开发授权时核对本地 REST Runner 目录并明确路径，不并存两套入口。

当前用户报告：configs/modbus.json 已创建且 JSON 语法校验成功；Parser 18 项离线测试通过，手动构造 RawMessage 解析得到 E-MOVE/Robot_01、2.417 A、28.5 degC、60.4%、整数报警0（非实时采集，接收时间为手动构造）。已审阅用户贴出的 Parser 源码，确认接口兼容并发现 divisor 接受 float 的偏差，正整数修正后的实际专项回归尚未取得证据。Normalizer 已增加 equipment 分支，用户贴出实际代码，其他逻辑保持；报告修改前9项、修改后12项专项测试通过，源码审查通过，测试源码尚未独立核查。以上本地代码尚未同步远端；不将离线测试描述为真实 TCP 或落库验收。

下一次只授权配置加载与校验模块及专项测试（沿用第9.3节完整约束）；Parser 正整数修正回归作为只读核验前置项，若未修正或回归失败须单独报告，不擅自修改 Parser。Runner 后续单独授权，不在本次配置开发中实现。真实 Robot_01 端到端验收、异常专项及全量回归仍待完成。本次仅更新远端文档，不改本地代码，不自行同步 Git。

## 12. Modbus TCP V1 本机真实通信、落库及连接拒绝验收（2026-12-10）

本节更新第1、9—11节的历史停点。证据来自用户本地 PowerShell 源码输出、Codex 执行报告、实际采集日志及 SQLite 独立只读查询；ChatGPT 未在用户电脑重新运行测试。当前 V1 正常主链及连接拒绝保护通过，完整工程收尾仍待独立审查、Git 安全同步及未覆盖异常项的裁决。

### 12.1 实现与离线回归

- Parser divisor 约束已修复为 type(divisor) is not int or divisor <= 0；用户 Select-String 磁盘输出核实第93—94行，Codex 报告19项通过。此前接受浮点和 inf 导致的漏洞已修正。
- Normalizer 仅增加 equipment 分支，Equipment / equipment_id，context={}，源时间缺失时两字段 None；报告12项通过。
- data_connector/modbus_config.py 已实际源码审查；20项专项通过为 Codex 报告。静态校验、UTF-8、点表覆盖、保留字段、严格整数、原样返回配置。最终六项寻址判重为 host/port/unit_id/function_code/start_address/count（更新第9.3节早期五项表述）；不检查 source_doc 实际文件是否存在。
- 实际 Runner 路径 data_connector/runners/modbus_runner.py，入口 run_modbus_once(config_path, db_path)。源码已审查：全量配置校验先于 SQLiteSink 和采集，按块 partial 装配，包装 Parser 在 Validator 前注入 config_schema_version，复用 Pipeline，异常停止后续块，finally 关闭 Sink，前序块可独立提交。若 close 同时失败可能覆盖主异常，暂记录为边界。Codex 报告6项 Runner 专项及115项 Connector 离线回归通过；专项测试源码未独立审阅。
- 本地报告分支 feat/task21-rest-learning-20261125，21:25 核查 HEAD 2beadac210b4a8dc17e2e823294b3246eb39306c，未新增提交、暂存区为空。最终验收后 Git 状态尚未重新核查。

### 12.2 真实 TCP 和数据库验收

启动 scripts/modbus_test_server.py，127.0.0.1:15020，Unit ID 1，FC03，起始偏移0、数量4，Server 每秒更新 Robot_01 合成寄存器样本。用户在第二终端连续调用 run_modbus_once 60次，间隔 sleep(0.5)，使用独立输出库 acceptance/modbus_e24301a8.db。采集 UTC 13:40:22.055032 至 13:40:52.558299（北京时间21:40:22至21:40:52）。全部60次真实通信成功，报警状态序列为1×11、0×24、1×23、0×2；覆盖过载、正常恢复、再过载及再次恢复。重复寄存器值符合约0.5秒采集/1秒更新的设计。

以 mode=ro 独立回读：60行、60个唯一 message_id、PRAGMA integrity_check=ok、报警1为34条、报警0为26条，校验错误0，PASS。逐条核对 raw_data、raw_registers 的缩放、设备身份 Equipment/E-MOVE、空 context、源时间两字段 NULL、config_schema_version 字符串1.0、消息 schema_version 1.0、来源及协议。首条 [4372,872,1093,1] 对应4.372 A、87.2 degC、109.3%、整数报警1，endpoint 为 modbus://127.0.0.1:15020/unit/1/holding-registers?address=0&count=4。正式数据库未作为本次验收目标。

### 12.3 Server 停止后异常验证

用户 Ctrl+C 停止 Server 后，重新调用同一 Runner，实际收到 WinError 10061（连接被拒绝），向调用方抛出 ConnectionError：无法连接 Modbus Server：127.0.0.1:15020。异常前后独立只读快照均60行，全行内容比较相等，integrity_check=ok，PASS。未产生虚假设备消息或新增行。此证据为连接拒绝，不等于已建立连接后的响应超时、非法地址异常响应或恶意报文实测。

### 12.4 范围与下一步

V1 本机动态合成回放→真实 Modbus TCP→统一消息→SQLite 主链与连接拒绝保护验收通过。未声称物理工业设备现场接入；响应超时、非法地址真实网络专项、长期连续运行及多协议统一链路仍未现场实测。原先第9.4节列出的未覆盖网络异常项须在最终独立审查中明确是补测还是延期，不得标为通过。下一步 Gemini 最终审查、精确 Git 状态及提交边界核查，经用户授权后同步，随后 MQTT。保留原协议分配，不重写 REST 或 Modbus；MQTT 源端 Topic、方向和真实 Broker 先核实。此次仅追加远端文档，不改本地业务代码、测试、正式配置、数据库或本地 Git 状态。

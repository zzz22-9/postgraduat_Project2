# MQTT V2 持续接入与源码学习指南

[返回项目总览](../../README.md) · 下文记录 2026-12-16 下午的本机工程自验。晚间修订了断线重复计数，函数行号可能偏移。本机日志与快照不随 Git 分发。

工程证据见[项目规划第 22 节](项目现状与真实协议接入规划_2026-12-03.md)。本页行号对应本次工作区，V1 原稿及源码保存在本机 [v1.zip](../.task_work/mqtt_v2/v1.zip)。

| 观察点 | V1 | V2 |
|---|---|---|
| 连接 | 每条运行一次 fetch_mqtt_once，选取后关闭 | 每次 run_mqtt 建一个客户端，断线恢复时重新订阅 |
| 等待 | 10 秒无消息结束本轮 | 队列最多等 0.25 秒再检查停止和通信状态，可一直静默 |
| 积压 | 选一条，其余计入 extra | 逐条消费，正常停止排空，队满丢新并计数 |
| 同步 | 连接、订阅、可用三个 Event 和显式 Lock | Queue 交接数据，ready 表示订阅获准，stop 表示请求停止 |
| 提交 | 单次返回消息列表 | 每条事务提交后累加，结束返回统计，不累计消息列表 |

## 1. MQTT 消息如何接收并交给 Pipeline？

```mermaid
flowchart TD
    A[Minimal Factory 历史隔离仿真帧] --> B[Publisher 从 hex 还原 bytes]
    B -->|PUBLISH QoS 1| C[Mosquitto]
    C --> D[Paho 网络线程 on_message]
    D -->|记录 UTC 和通信信息| E{通过通信检查且队列有空位?}
    E -->|否| F[filtered 或 overflow 计数]
    E -->|是| Q[有界 FIFO Queue]
    R[Runner 启动 SQLite 和 MQTTSubscriber] --> T[connect_async 与 loop_start]
    T --> U[CONNACK 后 subscribe]
    U --> V[核对 SUBACK 和三个授权]
    V --> D
    C -.断线.-> W[Paho 退避重连]
    W --> U
    Q --> G[消费线程 receive 生成 RawMessage]
    G --> H[process_one 调用 run_pipeline]
    H --> I[零参函数返回已收到的 RawMessage]
    I --> J[parse_mqtt_json 生成 ParsedRecord]
    J --> K[normalize 生成 InternalMessage]
    K --> L[validate 校验]
    L --> M[SQLiteSink.save_batch]
    M --> N[COMMIT 后统计成功]
    N --> G
    J -->|非法命令| O[记录失败]
    M -->|写入异常且已回滚| O
    O --> G
    S[Ctrl+C 设置 stop] --> X[断开并等待网络线程退出]
    X --> Y[余量沿同一流程处理完毕后关闭 SQLite]
```

先读 [mqtt.py 的 on_message 第 93 行](../data_connector/transport/mqtt.py#L93)。Paho 调用回调，回调返回后控制权交还 Paho。消费者靠队列取得数据。回调只记录接收时间、原始字节、Topic、QoS、retain、dup、mid 和地址。未确认订阅、未知主题、不可解码主题、非 QoS 1 和默认拒收的留存投递均计入 filtered。

[receive 第 126 行](../data_connector/transport/mqtt.py#L126) 在消费线程生成 hex 并封装 RawMessage。[process_one 第 66 行](../data_connector/runners/mqtt_runner.py#L66) 把已取得的 raw 绑定到零参数函数。这样 [run_pipeline 第 13 行](../data_connector/pipeline.py#L13) 仍按统一接口取一条消息，无需识别 MQTT，也不会再次连接。数据结构见 [models.py 第 7、18、30 行](../data_connector/models.py#L7)。

以第一条验收回放为例，142 字节从 factory/line1/CNC_01/command 到达。以下是解码后的业务字段，原始排版以数据库中 metadata.payload_bytes_hex 为准。

```json
{"cmd":"START","wo":"WO-b129387ecee44a8bb268596b0613d4cc","op":"OP-827a967a1ec64885b0bb4fdcc13547e9","quantity":2,"dataset":"FIELD-ASSETS-V1"}
```

1. [parse_mqtt_json 第 15 行](../data_connector/parser/mqtt_json.py#L15) 严格解码 UTF-8，拒绝重复键，检查五个字段、正整数数量和通信证据，输出一条 equipment_command。Topic 取自配置映射，CNC_01、Vision_01、Robot_01 依次对应 E-ASM、E-QC、E-MOVE。
2. [normalize 第 12、35 行](../data_connector/normalizer.py#L35) 生成内部消息。raw_data 保留五字段，object_hint 指向 Equipment / E-ASM，context 只记录工单和工序。START 表示收到开工命令，设备是否执行还需独立反馈。没有源时间，两列均为 NULL。
3. [validate 第 6 行](../data_connector/validator.py#L6) 检查契约。[save_batch 第 197 行](../data_connector/sink/sqlite_sink.py#L197) 执行 BEGIN IMMEDIATE、INSERT 与第 222 行 COMMIT，异常时回滚。配置版本 2.0 写在 metadata 内，内部消息仍为 1.0。

## 2. 如何持续接收和处理多条消息？

从 [main 第 117 行](../data_connector/runners/mqtt_runner.py#L117) 进入 [run_mqtt 第 84 行](../data_connector/runners/mqtt_runner.py#L84)。[load_mqtt_config 第 21 行](../data_connector/runners/mqtt_runner.py#L21) 校验 [mqtt.json](../configs/mqtt.json)。同一个消费线程创建、使用和关闭 SQLite，复用绑定配置的 Parser。网络线程只写通信计数，消费线程只写处理计数，退出网络循环后汇总。Queue 自带同步，无需再加业务锁或用 Event 表示单条消息可用。

容量 512 按条限制，给本次 150 条突发留出余量。put_nowait 遇满保留较早消息，首次报警并逐次累计。peak 是入队后采样的近似峰值。空队列用有限阻塞等待，Empty 只触发下次检查。Ctrl+C 设置 stop，当前处理完成后执行 [close 第 132 行](../data_connector/transport/mqtt.py#L132)，再用零等待排空剩余消息。不可恢复异常会向外传播，未处理数量随最终统计记录。

- received = filtered + overflow + enqueued
- enqueued = processed + failed + unprocessed
- 每条合法命令恰好产生一条记录，因此本次 processed = persisted。storage_errors 属于 failed。可回滚的 SQLite 错误记录后跳过该条，未完成回滚则停止。没有自动补写。

真实验收入口见 [replay 第 241 行](../scripts/accept_mqtt.py#L241)。[publish_batch 第 154 行](../scripts/accept_mqtt.py#L154) 先连续调用 publish，全部提交给 Paho 后再检查发布回执。验收用观察函数记录实际 Parser 输入及 Pipeline 返回值，调用原实现。只在场景之间核对整批结果。主链路不需要这些观察函数。

## 3. 网络异常后如何恢复采集？

按 [MQTTSubscriber 第 20 行](../data_connector/transport/mqtt.py#L20) 的调用顺序阅读。

| 函数及行号 | 核心动作 |
|---|---|
| start 43、on_connect_fail 50 | 异步启动，TCP 超时 5 秒，首次失败也保留循环。Paho 退避参数 1 至 8 秒，实际尝试间隔还受连接耗时影响 |
| on_connect 54 | 每次成功 CONNACK 后订阅三个精确 Topic。随机 Client ID 在本次运行内固定，Clean Session 开启，避免复用旧会话 |
| on_subscribe 71 | 核对 mid、授权数量和三个 QoS 1。回调在同一网络线程串行执行，确认后才设置 ready |
| on_disconnect 86 | 清除 ready 与本次请求状态，保留已排队数据。异常掉线由 Paho 自动重连 |
| check_health 118 | 错误授权或 SUBACK 超过 5 秒会报错退出。TCP 建立后等待 CONNACK 和失活检测依赖 Paho，keepalive 15 秒，未设置独立 CONNACK 定时器 |

QoS 1 允许重复。Publisher 收到 PUBACK 证明对应发布已获 Broker 确认。订阅端 Paho 在回调返回后自动确认，过滤、溢出或稍后入库失败也可能已确认。SQLite 提交独立发生。断线窗口、重订阅前、进程崩溃及队满均可能损失消息。dup 和 mid 不能充当跨会话业务去重键。默认拒收带 retain 标记的投递，无法由此推断所有实时发布的原始留存策略。

**独立复核练习**　从 [check_rows 第 177 行](../scripts/accept_mqtt.py#L177) 追到同库回读，解释两条已获 PUBACK 的非法消息为何没有 message_id。再从两份 Broker 日志找到同一 Client ID，核对两次 SUBACK。最后说明提交成功能证明哪些事实，为什么仍不能证明设备已经加工。

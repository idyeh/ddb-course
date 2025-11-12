---
title: "分布式数据库开发"
subtitle: "第8讲：架构对比"
author: "S"
date: "2025-11-12"
lang: zh-CN
format:
  revealjs:
    theme: [default]
    slide-number: true
    toc: false
    overview: true
    transition: slide
    code-line-numbers: true
    preview-links: auto
    chalkboard: true
mermaid-format: svg
---

## 最后一讲要做什么？

- “不同架构如何选择？”
- 用本学期的几条主线，比较几个重要系统：
  - **Spanner / CockroachDB**
  - **Calvin**
  - **FoundationDB**
  - **TiDB / TiKV / PD**

## 最后一讲要做什么？（续）

- 建立方法论：看论文/白皮书 → 拆成决策维度 → 做架构取舍
- 最后聊两件事：
  1. 这门课对你后续开发课程或工程实践有什么用？
  2. 以后要怎么继续学分布式系统？


## 回顾：本课程的主线

- **1. 分区与分片**：如何切数据，如何路由，如何负载均衡？
- **2. 分布式事务与并发控制**：2PC / 悲观 vs 乐观 / 写偏差 / 确定性事务
- **3. 分布式查询**：分布式 JOIN / 谓词下推 / Shuffle vs 广播 vs 本地化
- **4. 快照与恢复**：WAL / Checkpoint / MVCC / Follower Read / Time Travel
- **5. 验证与可靠性**：Jepsen / 线性一致性 / Elle / 故障注入
- **6. 架构与取舍**（本讲）：把前面所有东西，投影到几个真实系统上

# 比较的维度

## 架构对比维度

1. **一致性与事务模型**
   - 线性一致 / 严格可串行化 / SI / RC…
   - 单键 vs 多键事务；读写路径怎么走
2. **时间与顺序**
   - 依赖 **物理时间**（TrueTime / HLC）还是 **逻辑顺序**（全局日志）
3. **分片与路由**
   - Range / Hash / 复合分片；Chunk/Region/Shard 管理

## 架构对比维度（续）

4. **复制与故障恢复**
   - 主从 / 多主 / Raft / Paxos；同步 / 异步；快照 & 日志设计
5. **查询与上层接口**
   - KV / SQL / 文档 / OLTP vs OLAP；层次化架构
6. **验证与工程实践**
   - 仿真 / Jepsen / Chaos / 内建 Invariant

::: callout-note
语义（一致性） + 数据（分片/复制） + 计算（查询/事务） + 生命周期（恢复/验证）
:::


# Spanner 系列

## Spanner：全球分布式、外部一致 {.smaller}

- 目标：**“Google 内部的全球事务 SQL”**
- 核心承诺：**外部一致性（Strict Serializable）**
  - 对外像一个大单机数据库；事务顺序符合**真实时间**直觉
- 主路径：
  - 数据分成 **Tablet**，每个 Tablet 一个 **Paxos 组**复制
  - 跨 Tablet / 跨数据中心事务：**2PC + Paxos 日志**
  - 使用 **TrueTime API**（GPS + 原子钟）给事务分配时间戳，控制**上界/下界**保证无“时间穿越”

```{mermaid}
%%| fig-height: 1
flowchart LR
  TT[TrueTime] --> TS[全局时间戳]
  TS --> MVCC[多版本存储]
  MVCC --> TX[事务执行]
```


## Spanner 的选择 {.smaller}

* **一致性**：严格可串行化（基于时间戳 + MVCC + 2PL/2PC）
* **时间与顺序**：TrueTime 提供 `[earliest, latest]` 区间

  * 提交时等待到 `now > latest(commit_ts)` 避免“读到未来”
* **分片**：Range 分片（Tablet），按 key 范围拆，自动迁移
* **复制**：每个 Tablet 一个 Paxos 组，多副本 + 同步提交
* **查询**：SQL（Spanner）/ PostgreSQL 方言（Cloud Spanner 兼容层）
* **验证**：Google 内部的各种仿真 + 生产经验；论文本身是**设计级证明**

> 关键词：**“时间即顺序”**；用强时间源换简洁模型，但成本高（硬件 + 延迟）。

## CockroachDB

Spanner 思路的工程版

* 没有 GPS/原子钟，而是使用 **Hybrid Logical Clock（HLC）**
* 每个 Range 一个 **Raft 副本组**，与 Spanner 类似的 MVCC + TS
* 依然追求近似 **Strict Serializable**，但时间源是软件/协议级
* 与你实验的 **分片 + 多 Raft** 模型非常类似


# Calvin 系统族

## Calvin 的核心思路 {.smaller}

**“先确定所有事务的全局顺序，再在每个分片按这个顺序执行。”**

* 三阶段流水线：

  1. **Sequencing**：把客户端事务写入全局日志（有序）
  2. **Replication**：把日志复制到各分片（类似复制 WAL）
  3. **Execution**：各分片按照同一日志顺序执行对应事务片段
* 结果：

  * **不需要经典 2PC**：因为顺序已确定、所有分片“按同一剧本演”
  * 冲突检测可以在“确定顺序之前/之中”做规划

```{mermaid}
%%| fig-height: 2
flowchart LR
  C[Clients TX] --> SQ[Sequencer: 全局日志]
  SQ --> REP[Log Replication]
  REP --> EXE1[Shard1 执行]
  REP --> EXE2[Shard2 执行]
```

## Calvin 的选择 {.smaller}

* **一致性**：可串行化（通过全局确定顺序保证）
* **时间与顺序**：不依赖物理时间；**日志顺序就是事实**
* **分片**：可以 Hash / Range；关键是“所有分片都拿到同一日志”
* **复制**：复制的是**事务日志**（类似复制 WAL），容错类似状态机复制
* **查询**：适合 **OLTP** 模式的短事务，预先知道读/写集效果更好
* **验证**：论文里给出理论分析；工程上同样可以接 Jepsen / 仿真

> 关键词：**顺序 = 一致性**；用“全局强顺序 + 执行确定性”换掉 2PC 的复杂度。


## Calvin 的权衡 {.smaller}

**优势：**

* 跨分片事务高吞吐：一次日志 append → 所有分片都有顺序
* 不用为每个事务在线协调锁/2PC 队列

**代价/适用边界：**

* 要求事务逻辑**尽量确定**：

  * 难以处理“边读边决定下一步写什么”的复杂交互事务
* 热点事务集中会拖慢全局流水线
* 更适合**固定模式、大流量 OLTP**，不那么适合复杂 OLAP/临时查询


# FoundationDB

## FoundationDB 架构速写

* **底层**：一个强事务、分布式的 KV 存储（支持 ACID 事务）
* **上层**：各种“层”（Layers）：SQL、文档、时序、目录等，全部构建在 KV 事务之上
* 组件：

  * **Coordinators / Cluster Controller**：管理拓扑
  * **Proxies**：处理客户端事务（解析读写集，交给日志 + storage）
  * **Log Servers**：写事务日志（类似共享 commit 日志）
  * **Storage Servers**：持久化 KV + 提供 MVCC 读


## FoundationDB 的选择 {.smaller}

* **一致性**：默认提供**可串行化事务**（外部看起来强一致）
* **时间与顺序**：通过内部**事务版本号**与日志顺序实现（不用 TrueTime）
* **分片**：按 key 范围拆分为 **shard** 分配给 Storage Servers
* **复制**：对日志和数据做多副本复制（容错多个节点/机架）
* **查询**：底层是 KV；SQL/文档等由上层自己实现（“层”）
* **验证**：著名的 **Simulation 测试**：

  * 把整个集群放进**确定性仿真环境**，注入各种乱七八糟故障
  * 每次提交都跑海量 correctness tests

> 关键词：**“小而强的事务内核 + 百分百仿真”**；极度重视 correctness。


# TiDB

## 架构速写 {.smaller}

* **TiDB Server**：无状态 SQL 层，负责 SQL 解析/优化/执行计划
* **TiKV**：分布式 KV 存储节点

  * 数据划分为 **Region**（固定大小范围），每个 Region 一个 **Raft 组**复制
  * 使用 **MVCC + 2PC**（Percolator 风格）实现分布式事务
* **PD (Placement Driver)**：

  * 集群元信息/Region 路由/负载均衡/调度
  * 类似 “中枢＋元数据”的角色

```{mermaid}
%%| fig-height: 2
flowchart LR
  C[Client] --> TSQL[TiDB Server]
  TSQL --> PD
  TSQL --> KV1[TiKV Region/Raft]
  TSQL --> KV2[TiKV Region/Raft]
  PD --> KV1
  PD --> KV2
```


## TiDB 的选择 {.smaller}

* **一致性**：默认提供**事务（RC/SI/可串行化）**等级，内部以 MVCC + 2PC 为主
* **时间与顺序**：

  * 早期依赖 **TSO（PD 提供全局单调时间戳）** 分配事务版本
  * 后续也引入了更丰富的时间/一致性特性
* **分片**：Range 分片 → Region；Region 自动 split & merge & rebalance
* **复制**：Region 为粒度的 **Raft 复制组**
* **查询**：MySQL 协议兼容；分布式查询执行器做 JOIN/聚合下推
* **验证**：开源社区大量测试；有 Jepsen 类实验及各种 chaos 测试

> 可以把它想象成：**Spanner 思路 + MySQL 兼容接口 + 工程权衡版**。


## 维度对比 {.smaller}

| 系统           | 一致性/事务                    | 时间与顺序               | 分片/复制          | 查询接口          | 典型适用场景              |
| ------------ | ------------------------- | ------------------- | -------------- | ------------- | ------------------- |
| Spanner      | 严格可串行化, 全局事务 | TrueTime, TS+MVCC | Tablet+Paxos | SQL           | 跨地区强一致 OLTP         |
| CockroachDB  | 接近严格可串行化    | HLC+MVCC          | Range+Raft   | SQL           | “Spanner-like” OLTP |
| Calvin 系列    | 可串行化（确定性调度）       | 全局日志顺序              | 任意分片+日志复制    | 多样            | 高吞吐 OLTP，模式固定       |
| FoundationDB | 强事务（可串行化）                 | 版本+日志             | Shard+多副本    | KV+层   | 事务内核+多模型          |
| TiDB         | SI/RC/可串行化        | TSO+MVCC          | Region+Raft  | SQL | MySQL 兼容 + 水平扩展     |

# 架构选择

## 牺牲 vs 保留 {.smaller}

* Spanner / CockroachDB：

  * **牺牲**：跨地域写延迟、复杂的时间基础设施
  * **保留**：对开发者来说“就像单机数据库”的简单语义
* Calvin：

  * **牺牲**：通用临时查询能力、复杂事务灵活性
  * **保留**：在可控模式下的**非常高吞吐 + 简洁冲突控制**
* FoundationDB：

  * **牺牲**：直接提供“高层”接口（交给上层自己实现）
  * **保留**：一个可验证、强事务的稳定“内核”
* TiDB：

  * **牺牲**：部分极端低延迟场景（多层跳转），一些实现复杂度
  * **保留**：MySQL 生态兼容 + 水平扩展 + 一定程度的强事务

## 设计问题模板

看到一个新系统/论文，可以按下面四问来思考：

1. **一致性承诺是什么？**（Linearizable/SI/RC/…）
2. **分片与事务如何交互？**（2PC/确定性/局部事务）
3. **故障模型 & 恢复机制？**（Raft/Paxos/WAL/Checkpoint/Time Travel）
4. **对开发者可见的“成本曲线”？**

   * 写延迟 vs 一致性 vs 可用性
   * 调参时在哪里“跌入坑里”

这门课教的是**看这些问题的语言和工具**。

## 当我们讨论选型，其实在回答什么？ {.smaller}

* **业务约束**：

  * 跨机房还是单机房？强一致还是“几秒旧”可以接受？
  * OLTP 为主还是 OLAP 为主？
* **团队能力**：

  * 能不能自己实现/维护一致性协议？
  * 更熟悉哪一个生态（MySQL / PostgreSQL / KV / 文档）？
* **运维与成本**：

  * 多数据中心、专用时间硬件（Spanner 类）是否现实？
  * 是否有能力做 Jepsen / 仿真等高强度验证？

最常见现实：**选一个相对成熟系统**，然后在应用层顺着它的语义设计业务。


## 对你之后写代码有什么帮助？ {.smaller}

* 更能判断库或者中间件的宣发：

  * 看到“强一致”“分布式事务”“多活”时，会问：

    * 它的**一致性模型**是什么？
    * 分片 + 事务是怎么做的？有没有读写热点？
* 更容易写出连得上数据库的代码：

  * 知道**分片键选择**的重要性（对齐热点/冲突域）
  * 知道**事务边界**怎么划分才不导致写偏差
  * 知道**读写路径**中 cache/follower read 的坑
* **对系统性 Bug 更敏感**：

  * 看到“偶发丢单/重复扣款”，脑子里会自动浮现：这是 **G1** 还是 **G2**？是**读副本**还是**幂等性**问题？


## 与其它课程或实践的衔接 {.smaller}

* **数据库系统**：

  * 你学到的 **WAL / Checkpoint / MVCC / B+ 树** 概念，可以直接搬过去
* **操作系统/计算机网络**：

  * 对 **磁盘/IO/时钟/网络** 的理解，都会影响你对故障的建模
* **服务端开发/微服务架构**，你会更有能力讨论：

  * 要不要用分布式事务？
  * Saga / Outbox / 事件溯源 到底提供什么保证？
* **毕业设计/实习项目**：

  * 可以更自然地选择：**用现成系统**，还是做一个**实验性的小存储/中间件**


# 未来计划

## 方向 1：读论文 & 白皮书 {.smaller}

* 经常被提到的几篇：

  * **Spanner / F1 / Calvin / FoundationDB / Fauna** 等
  * Raft / Paxos / Viewstamped Replication / ZAB
* 建议方法：

  * 用课堂学到的**六条主线 + 一致性/事务图**当工作框架
  * 每篇纸可以尝试回答：“它在每条主线上的取舍是什么？”


## 方向 2：动手做 & 动手测 {.smaller}

* **实现一个玩具系统**：

  * 迷你 KV、迷你 Raft、迷你 SQL 引擎
  * 尝试加入：**WAL + Checkpoint + MVCC + 简单事务**
* **动手验证**：

  * 用课堂的 Python 验证器/Jepsen/Maelstrom：

    * 制造故障 → 记录历史 → 用 checker 判断是否线性化/可串行化
* **参与开源项目**：

  * TiDB / CockroachDB / FoundationDB 社区问题
  * 小任务：写测试、补文档、加一个简单运维工具


## 方向 3：形式化与模型检查（进阶）

* **TLA+ / Alloy / P / Ivy**：

  * 用形式方法严格写下“系统应该做什么”，然后让工具找反例
* 学会**写不变式（Invariant）**：

  * 比如“总额守恒”“不重复”“单调”“线性化读写”
* 把**不要相信，要验证**延伸到你自己的项目里


# 结束之前的两个问题

## 问题 1：你希望在后续项目里做到什么程度？

* 能说清楚项目的数据一致性语义？
* 能设计出合理的分片键和事务边界？
* 能搭一套最小的“验证工装”，在上线前帮你找出一类 Bug？

> 想一想：你未来想写的那类系统，它最怕的错误是什么？


## 问题 2：未来三年，你想在哪个方向更深入？

* 更偏**系统实现**？存储/事务/复制协议
* 更偏**大规模工程**？多集群、多业务、多云
* 更偏**形式化与验证**？模型检查/Jepsen/仿真
* 还是先在**业务开发** 里，把这边学到的分布式直觉用起来？

> 无论选哪条路，这门课希望留给你的是：遇到 “分布式” 三个字时，脑子里先浮现**概念、问题和工具**，而不仅是它很难。


## 最后一页

* **感谢陪我走完🙇**
* 希望你们：

  * 以后听到“分布式数据库”不会觉得恐惧，而是**知道从哪里问起**；
  * 在自己的代码里，慢慢养成**先写不变式，再写实现**的习惯；
  * 有朝一日也能给别人讲：“Spanner/Calvin/TiDB 的区别，其实就那个几个维度……”

> 祝你们在后续课程和项目里，一路踩坑，一路成长😄
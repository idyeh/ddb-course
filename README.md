# 分布式数据库开发

本仓库收录叶鸿老师的《分布式数据库开发》课程讲义、Python 演示代码和课程大作业说明。课程从分布式环境下的时间与事件顺序讲起，依次讨论复制与共识、分片、事务、查询、恢复和正确性验证。

## 课程讲义

克隆仓库后，在浏览器中打开 `lectures/` 下的 HTML 文件即可查看课件。课件与相邻的 `slideNN_files/` 目录配合使用，移动课件时请一并保留对应目录。

| 课次 | 主要内容 | 课件 |
| --- | --- | --- |
| 绪论：世界观与方法论 | 从单机到分布式、CAP、PACELC | [HTML](lectures/slide01.html) · [源文件](lectures/slide01.qmd) |
| 第 1 讲：分布式时间观 | 物理时钟、Lamport 时钟、向量时钟、混合逻辑时钟 | [HTML](lectures/slide02.html) · [源文件](lectures/slide02.qmd) |
| 第 2 讲：复制语义与共识 | 状态机复制、Paxos、Raft 选举与日志复制 | [HTML](lectures/slide03.html) · [源文件](lectures/slide03.qmd) |
| 第 3 讲：分区与分片 | 分区剪枝、分片键、路由、热点与再均衡 | [HTML](lectures/slide04.html) · [源文件](lectures/slide04.qmd) |
| 第 4 讲：分布式事务与并发控制 | ACID、隔离级别、MVCC、两阶段提交、Saga | [HTML](lectures/slide05.html) · [源文件](lectures/slide05.qmd) |
| 第 5 讲：分布式查询 | JOIN 策略、谓词下推、部分聚合、代价估算 | [HTML](lectures/slide06.html) · [源文件](lectures/slide06.qmd) |
| 第 6 讲：快照与恢复 | WAL、检查点、ARIES、快照读和时间旅行查询 | [HTML](lectures/slide07.html) · [源文件](lectures/slide07.qmd) |
| 第 7 讲：验证与可靠性 | 一致性模型、事务异常、Jepsen、故障注入 | [HTML](lectures/slide08.html) · [源文件](lectures/slide08.qmd) |
| 第 8 讲：架构对比 | Spanner、CockroachDB、Calvin、FoundationDB 和 TiDB 的设计取舍 | [HTML](lectures/slide09.html) · [源文件](lectures/slide09.qmd) |
| 课程大作业说明 | 选题、过程要求、评分标准和提交方式 | [HTML](lectures/slide10.html) · [源文件](lectures/slide10.qmd) |

如果修改了 `.qmd` 源文件，可安装 Quarto，然后在仓库根目录重新生成对应课件。例如，以下命令会生成第 2 讲的 Reveal.js 幻灯片。

```bash
quarto render lectures/slide03.qmd --to revealjs
```

## 运行 Python 示例

项目配置要求 Python 3.13 或更高版本。示例只使用 Python 标准库，可以从仓库根目录直接运行。

| 对应讲义 | 示例 | 观察内容 |
| --- | --- | --- |
| 绪论 | [dist_counter_demo.py](code/dist_counter_demo.py)、[dist_counter.py](code/dist_counter.py) | 并发计数与最终一致性。`dist_counter.py` 也包含更新丢失与操作复制的对照演示，可在脚本末尾启用 |
| 第 1 讲 | [time_gap.py](code/time_gap.py)、[dist_counter_lamport.py](code/dist_counter_lamport.py) | 对照物理时间、Lamport 时间和 HLC，观察网络分区恢复后各副本如何收敛 |
| 第 2 讲 | [raft_youth.py](code/raft_youth.py) | 观察 Leader 选举、日志复制、多数派提交与故障恢复 |
| 第 5 讲 | [mini_dq.py](code/mini_dq.py) | 查看不同分片布局下选择的 JOIN 策略、网络传输量和代价估算 |
| 第 6 讲 | [aries_demo.py](code/aries_demo.py)、[kv_snap_recover.py](code/kv_snap_recover.py) | 追踪 ARIES 的 Analysis、Redo 和 Undo，观察键值版本、快照读和重启恢复 |
| 第 7 讲 | [mini_jepsen.py](code/mini_jepsen.py) | 对比强弱一致性场景下的寄存器操作历史和银行转账不变量 |

```bash
python3 --version

# 观察网络分区恢复后各副本的计数是否收敛。
python3 code/dist_counter_lamport.py

# 对照分片对齐和分片未对齐时的查询计划与估算代价。
python3 code/mini_dq.py

# 对比弱、强一致性寄存器的线性化检查结果。
python3 code/mini_jepsen.py --scenario register-weak --clients 8 --duration 5
python3 code/mini_jepsen.py --scenario register-strong --clients 8 --duration 5
```

`kv_snap_recover.py` 会删除并重建当前工作目录中的 `wal.jsonl` 和 `checkpoint.json`。从仓库根目录执行下面的命令，可将演示产物留在独立的临时目录。

```bash
repo_dir="$PWD"
demo_dir="$(mktemp -d)"
(cd "$demo_dir" && python3 "$repo_dir/code/kv_snap_recover.py")
```

## 课程大作业

[课程大作业说明](lectures/slide10.html)列出了四类选题，分别是实现与验证、基于现有系统的验证实验、论文阅读与对比，以及分布式数据库应用开发。查看课件中的选题编号、立项要求、评分标准和提交方式。[讲义源文件](lectures/slide10.qmd)

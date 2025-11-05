#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
最小可行的“分布式查询器”
================================================
目标：
  - 演示三种分布式 JOIN 策略：本地化 / 广播 / 重分区
  - 演示谓词下推、部分聚合、简单代价估算
  - 可调参数，观察不同配置下的代价/延迟/字节数
"""

from __future__ import annotations
import math
import random
import time
from collections import defaultdict, namedtuple
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Sequence, Tuple

# ------------------------------
# 数据模型与合成
# ------------------------------
Order = namedtuple("Order", "tenant_id user_id amount ts")
User = namedtuple(
    "User", "tenant_id user_id tier"
)  # tier in {"gold","silver","bronze"}


@dataclass
class TableBlock:
    """一段行块（简化为行式存储）"""

    rows: List[Tuple]  # list of tuples (projected)
    cols: Tuple[str, ...]  # 列名（project 后的列序）
    est_row_width: int  # 估计单行字节数（用于网络/IO估算）

    def __len__(self):
        return len(self.rows)

    def byte_size(self) -> int:
        return self.est_row_width * len(self.rows)


# ------------------------------
# “网络”与指标统计
# ------------------------------
@dataclass
class Metrics:
    scanned_rows: int = 0
    processed_rows: int = 0
    bytes_scanned: int = 0
    bytes_sent: int = 0
    rtts: int = 0  # 发生了几次“网络交换”的往返
    cpu_us: int = 0  # 估计 CPU 开销（微秒）
    plan: str = ""

    def merge(self, other: "Metrics"):
        self.scanned_rows += other.scanned_rows
        self.processed_rows += other.processed_rows
        self.bytes_scanned += other.bytes_scanned
        self.bytes_sent += other.bytes_sent
        self.rtts += other.rtts
        self.cpu_us += other.cpu_us


class Network:
    """极简网络模拟：累加字节与RTT，输出估计耗时"""

    def __init__(self, bandwidth_MBps: float = 100.0, rtt_ms: float = 1.0):
        self.bandwidth_MBps = bandwidth_MBps
        self.rtt_ms = rtt_ms
        self.bytes_sent_total = 0
        self.rtts_total = 0

    def send(self, byte_size: int, count_exchange: bool = True):
        self.bytes_sent_total += byte_size
        if count_exchange:
            self.rtts_total += 1

    def snapshot(self) -> Tuple[int, int, float]:
        secs = self.bytes_sent_total / (
            self.bandwidth_MBps * 1024 * 1024
        ) + self.rtts_total * (self.rtt_ms / 1000.0)
        return self.bytes_sent_total, self.rtts_total, secs


# ------------------------------
# 分片与执行节点
# ------------------------------
class Executor:
    """持有若干分片的执行节点。按 tenant_id 做 hash 分片。"""

    def __init__(self, name: str):
        self.name = name
        self.orders: List[Order] = []  # 本节点持有的订单分片
        self.users: List[User] = []  # 本节点持有的用户分片

    # --- 本地算子：Scan / Filter / Project ---
    def local_scan_orders(
        self, pred: Callable[[Order], bool], cols: Sequence[str], metrics: Metrics
    ) -> TableBlock:
        projected = []
        row_width = 0
        # 估算行宽
        width_map = {"tenant_id": 8, "user_id": 8, "amount": 8, "ts": 8}
        row_width = sum(width_map[c] for c in cols)

        for r in self.orders:
            metrics.scanned_rows += 1
            metrics.bytes_scanned += 32  # 简化：订单行估算 32 bytes
            if pred(r):
                tup = tuple(getattr(r, c) for c in cols)
                projected.append(tup)
        metrics.processed_rows += len(projected)
        metrics.cpu_us += len(self.orders) * 1  # 粗略
        return TableBlock(projected, tuple(cols), row_width)

    def local_scan_users(
        self, pred: Callable[[User], bool], cols: Sequence[str], metrics: Metrics
    ) -> TableBlock:
        projected = []
        width_map = {"tenant_id": 8, "user_id": 8, "tier": 6}
        row_width = sum(width_map.get(c, 8) for c in cols)
        for r in self.users:
            metrics.scanned_rows += 1
            metrics.bytes_scanned += 24  # 简化：用户行估算 24 bytes
            if pred(r):
                tup = tuple(getattr(r, c) for c in cols)
                projected.append(tup)
        metrics.processed_rows += len(projected)
        metrics.cpu_us += len(self.users) * 1
        return TableBlock(projected, tuple(cols), row_width)

    # --- 本地散列 JOIN（等值） ---
    def local_hash_join(
        self, A: TableBlock, B: TableBlock, on_cols: Tuple[str, ...], metrics: Metrics
    ) -> TableBlock:
        # 决定 build/probe（谁小谁build）
        if len(A) <= len(B):
            build, probe = A, B
        else:
            build, probe = B, A
        b_idx = [build.cols.index(c) for c in on_cols]
        p_idx = [probe.cols.index(c) for c in on_cols]

        # 建表
        h: Dict[Tuple, List[Tuple]] = defaultdict(list)
        for row in build.rows:
            key = tuple(row[i] for i in b_idx)
            h[key].append(row)

        joined_rows = []
        for prow in probe.rows:
            key = tuple(prow[i] for i in p_idx)
            if key in h:
                for brow in h[key]:
                    joined_rows.append(brow + prow)  # 简单拼接
        # 估算行宽：两侧相加
        width = A.est_row_width + B.est_row_width
        metrics.cpu_us += (len(build) + len(probe)) * 3  # 粗略
        return TableBlock(joined_rows, A.cols + B.cols, width)

    # --- 本地部分聚合（SUM） ---
    def local_partial_sum(
        self, block: TableBlock, key_col: str, val_col: str, metrics: Metrics
    ) -> TableBlock:
        k_i = block.cols.index(key_col)
        v_i = block.cols.index(val_col)
        agg = defaultdict(float)
        for r in block.rows:
            agg[r[k_i]] += float(r[v_i])
        rows = [(k, v) for k, v in agg.items()]
        metrics.cpu_us += len(block) * 1
        return TableBlock(rows, (key_col, f"sum_{val_col}"), 16)


# ------------------------------
# 协调者与策略选择
# ------------------------------
@dataclass
class Cluster:
    executors: List[Executor]
    network: Network

    def all(self) -> List[Executor]:
        return self.executors


def hash_partition(key: int, n: int) -> int:
    return (hash(key) & 0x7FFFFFFF) % n


@dataclass
class JoinStats:
    size_mb: float
    rows: int


def estimate_stats(blocks: Dict[str, TableBlock]) -> JoinStats:
    total_rows = sum(len(b) for b in blocks.values())
    total_bytes = sum(b.byte_size() for b in blocks.values())
    return JoinStats(size_mb=total_bytes / (1024 * 1024), rows=total_rows)


def choose_join_strategy(
    aligned_by_tenant: bool,
    statsA: JoinStats,
    statsB: JoinStats,
    small_threshold_mb: float = 50.0,
) -> str:
    if aligned_by_tenant:
        return "LOCAL"
    # 尝试广播小表
    if statsA.size_mb <= small_threshold_mb <= statsB.size_mb:
        return "BROADCAST_A"
    if statsB.size_mb <= small_threshold_mb <= statsA.size_mb:
        return "BROADCAST_B"
    # 都不小：重分区
    return "REPARTITION"


# ------------------------------
# 数据生成
# ------------------------------
def synthesize_data(
    n_tenants: int = 100,
    users_per_tenant: int = 200,
    orders_per_tenant: int = 1000,
    gold_ratio: float = 0.2,
    days_span: int = 60,
    seed: int = 42,
) -> Tuple[List[Order], List[User]]:
    rnd = random.Random(seed)
    orders: List[Order] = []
    users: List[User] = []
    for t in range(n_tenants):
        # 生成用户
        for u in range(users_per_tenant):
            tier = (
                "gold"
                if rnd.random() < gold_ratio
                else ("silver" if rnd.random() < 0.5 else "bronze")
            )
            users.append(User(t, u, tier))
        # 生成订单
        for _ in range(orders_per_tenant):
            u = rnd.randrange(users_per_tenant)
            amount = rnd.randint(1, 500)  # 1~500
            ts = rnd.randint(1, days_span)  # 天序号，越大越新
            orders.append(Order(t, u, amount, ts))
    return orders, users


def distribute_to_cluster(
    orders: List[Order],
    users: List[User],
    cluster: Cluster,
    partition_by: str = "tenant",  # "tenant" or "random"
    seed: int = 0,
):
    rnd = random.Random(seed)
    n = len(cluster.executors)
    for o in orders:
        if partition_by == "tenant":
            idx = hash_partition(o.tenant_id, n)
        else:  # 不对齐演示：随机分片
            idx = rnd.randrange(n)
        cluster.executors[idx].orders.append(o)
    for u in users:
        if partition_by == "tenant":
            idx = hash_partition(u.tenant_id, n)
        else:
            idx = rnd.randrange(n)
        cluster.executors[idx].users.append(u)


# ------------------------------
# 分布式执行
# ------------------------------
@dataclass
class QueryConfig:
    # 过滤条件：近 N 天 + tier='gold'
    time_window_days: int = 30
    tier: str = "gold"

    # 策略相关
    small_threshold_mb: float = 20.0
    aligned_by_tenant: bool = (
        True  # True: LOCAL 可能；False: 只能 BROADCAST / REPARTITION
    )

    # 性能参数
    bandwidth_MBps: float = 100.0
    rtt_ms: float = 1.0


def run_query_sum_by_tenant(
    cluster: Cluster, cfg: QueryConfig
) -> Tuple[Dict[int, float], Metrics]:
    """
    计算：
      SELECT tenant_id, SUM(amount)
      FROM orders o JOIN users u USING(tenant_id, user_id)
      WHERE o.ts >= (max_ts - cfg.time_window_days + 1) AND u.tier=cfg.tier
      GROUP BY tenant_id;
    """
    net = cluster.network
    M = Metrics()

    # 1) 下推扫描（在每个节点本地执行）
    max_ts = max((o.ts for ex in cluster.all() for o in ex.orders), default=0)
    t0 = max(1, max_ts - cfg.time_window_days + 1)

    local_orders: Dict[str, TableBlock] = {}
    local_users: Dict[str, TableBlock] = {}
    for ex in cluster.all():
        # orders 下推：只保留 (tenant_id,user_id,amount)
        blk_o = ex.local_scan_orders(
            pred=lambda r, t0=t0: r.ts >= t0,
            cols=("tenant_id", "user_id", "amount"),
            metrics=M,
        )
        local_orders[ex.name] = blk_o

        # users 下推：只保留 (tenant_id,user_id)
        blk_u = ex.local_scan_users(
            pred=lambda r, tier=cfg.tier: r.tier == tier,
            cols=("tenant_id", "user_id"),
            metrics=M,
        )
        local_users[ex.name] = blk_u

    statsA = estimate_stats(local_orders)
    statsB = estimate_stats(local_users)
    strategy = choose_join_strategy(
        cfg.aligned_by_tenant, statsA, statsB, cfg.small_threshold_mb
    )
    M.plan = strategy

    # 2) JOIN + 部分聚合
    partials: List[TableBlock] = []

    if strategy == "LOCAL":
        # 各分片本地 JOIN + partial SUM
        for ex in cluster.all():
            joined = ex.local_hash_join(
                local_orders[ex.name],
                local_users[ex.name],
                on_cols=("tenant_id", "user_id"),
                metrics=M,
            )
            pa = ex.local_partial_sum(
                joined, key_col="tenant_id", val_col="amount", metrics=M
            )
            partials.append(pa)

    elif strategy == "BROADCAST_A" or strategy == "BROADCAST_B":
        # 先决定谁小、谁被广播
        if strategy == "BROADCAST_A":
            small_name, small_blocks = "orders", local_orders
            large_blocks = local_users
            join_on = ("tenant_id", "user_id")
            # 这里实际上是“将 orders 广播给每个拿着 users 的节点”，仅为演示
        else:
            small_name, small_blocks = "users", local_users
            large_blocks = local_orders
            join_on = ("tenant_id", "user_id")
        # 广播：把“所有分片的小表数据”汇合→发到每个节点
        small_union_rows = sum((b.rows for b in small_blocks.values()), [])
        small_union = TableBlock(
            small_union_rows,
            cols=next(iter(small_blocks.values())).cols
            if small_blocks
            else ("tenant_id", "user_id"),
            est_row_width=next(iter(small_blocks.values())).est_row_width
            if small_blocks
            else 16,
        )
        total_bcast_bytes = small_union.byte_size() * len(cluster.executors)
        net.send(total_bcast_bytes, count_exchange=True)
        M.bytes_sent += total_bcast_bytes
        M.rtts += len(cluster.executors)

        for ex in cluster.all():
            # JOIN: 大表=本地， 小表=广播整体
            joined = ex.local_hash_join(
                large_blocks[ex.name], small_union, on_cols=join_on, metrics=M
            )
            pa = ex.local_partial_sum(
                joined, key_col="tenant_id", val_col="amount", metrics=M
            )
            partials.append(pa)

    else:  # REPARTITION
        # 双向重分区：按 (tenant_id,user_id) 对 orders/users 各自打散到 K 个 join 分区
        K = len(cluster.executors)

        def exch(blocks: Dict[str, TableBlock]) -> List[List[Tuple]]:
            out: List[List[Tuple]] = [[] for _ in range(K)]
            cols = next(iter(blocks.values())).cols if blocks else ()
            row_width = next(iter(blocks.values())).est_row_width if blocks else 0
            # 统计网络开销：每个源节点把数据按 K 份发出
            for src_name, b in blocks.items():
                # 将 block 按 join 键 hash 分发
                if ("tenant_id" in cols) and ("user_id" in cols):
                    ti = cols.index("tenant_id")
                    ui = cols.index("user_id")
                    for row in b.rows:
                        key = (row[ti], row[ui])
                        dst = hash_partition(hash(key), K)
                        out[dst].append(row)
                else:
                    # 理论上不会发生，这里容错
                    dst = 0
                    out[dst].extend(b.rows)
                # 网络：b 发往 K-1 个其他节点（估算为一次 Exchange）
                net.send(b.byte_size(), count_exchange=True)
                M.bytes_sent += b.byte_size()
                M.rtts += 1
            return out, cols, row_width

        A_partitions, A_cols, A_w = exch(local_orders)
        B_partitions, B_cols, B_w = exch(local_users)

        # 每个“目标 join 分区”在对应的执行节点做 join + partial
        for i, ex in enumerate(cluster.all()):
            A_blk = TableBlock(A_partitions[i], A_cols, A_w)
            B_blk = TableBlock(B_partitions[i], B_cols, B_w)
            joined = ex.local_hash_join(
                A_blk, B_blk, on_cols=("tenant_id", "user_id"), metrics=M
            )
            pa = ex.local_partial_sum(
                joined, key_col="tenant_id", val_col="amount", metrics=M
            )
            partials.append(pa)

    # 3) 协调者做全局聚合（sum of partials）
    global_sum: Dict[int, float] = defaultdict(float)
    for pa in partials:
        for tenant_id, s in pa.rows:
            global_sum[int(tenant_id)] += float(s)
    M.cpu_us += sum(len(pa) for pa in partials) * 1

    return dict(global_sum), M


# ------------------------------
# 实验入口
# ------------------------------
def run_experiment(
    n_nodes: int = 3,
    n_tenants: int = 100,
    users_per_tenant: int = 200,
    orders_per_tenant: int = 1000,
    gold_ratio: float = 0.2,
    days_span: int = 60,
    time_window_days: int = 30,
    aligned_by_tenant: bool = True,
    small_threshold_mb: float = 20.0,
    bandwidth_MBps: float = 100.0,
    rtt_ms: float = 1.0,
    seed: int = 42,
):
    # 1) 造数据
    orders, users = synthesize_data(
        n_tenants=n_tenants,
        users_per_tenant=users_per_tenant,
        orders_per_tenant=orders_per_tenant,
        gold_ratio=gold_ratio,
        days_span=days_span,
        seed=seed,
    )

    # 2) 建集群
    net = Network(bandwidth_MBps=bandwidth_MBps, rtt_ms=rtt_ms)
    cluster = Cluster([Executor(f"N{i}") for i in range(n_nodes)], net)
    # 若 aligned_by_tenant=False，则让 orders/users 以不同策略分布，制造“无法本地化 JOIN”的情况
    distribute_to_cluster(
        orders,
        users,
        cluster,
        partition_by="tenant" if aligned_by_tenant else "random",
        seed=seed,
    )

    # 3) 查询配置
    cfg = QueryConfig(
        time_window_days=time_window_days,
        small_threshold_mb=small_threshold_mb,
        aligned_by_tenant=aligned_by_tenant,
        bandwidth_MBps=bandwidth_MBps,
        rtt_ms=rtt_ms,
    )

    # 4) 执行与统计
    t0 = time.time()
    result, M = run_query_sum_by_tenant(cluster, cfg)
    wall = time.time() - t0
    bytes_sent, rtts, net_secs = cluster.network.snapshot()

    # 5) 打印报告
    print("\n=== 分布式查询器 · 实验报告 ===")
    print(f"节点数           : {n_nodes}")
    print(
        f"租户/用户/订单   : tenants={n_tenants}, users/tenant={users_per_tenant}, orders/tenant={orders_per_tenant}"
    )
    print(
        f"金用户占比       : {gold_ratio:.2f}, 时间窗口={time_window_days}天 / 总跨度={days_span}天"
    )
    print(
        f"分片对齐         : {aligned_by_tenant}  （True→可能LOCAL；False→只能BROADCAST/REPARTITION）"
    )
    print(f"小表广播阈值     : {small_threshold_mb} MB")
    print(f"网络带宽/RTT     : {bandwidth_MBps} MB/s, {rtt_ms} ms")
    print(f"选择的JOIN策略   : {M.plan}")
    print("--- 代价与延迟估算 ---")
    print(
        f"本地扫描行数     : {M.scanned_rows:,}  （估算字节 {M.bytes_scanned / 1e6:.2f} MB）"
    )
    print(f"本地处理行数     : {M.processed_rows:,}")
    print(f"网络发送字节     : {bytes_sent / 1e6:.2f} MB ； Exchange次数≈{rtts}")
    print(f"CPU估算          : {M.cpu_us / 1e6:.3f} s ； 网络估算 {net_secs:.3f} s")
    print(f"墙钟时间         : {wall:.3f} s  （含Python解释器开销/非并行）")
    # 只展示前10个租户的结果
    sample_items = list(result.items())[:10]
    print("--- 结果示例（前10个租户的 SUM(amount)）---")
    if not result:
        print("(无结果：过滤条件过严，可能 time_window_days 过小或 tier 未命中)")
    else:
        for k, v in list(result.items())[:10]:
            print(f"tenant {k:>3}: sum(amount) = {v:.1f}")
    print("=== 结束 ===\n")


# ------------------------------
# main demo
# ------------------------------
if __name__ == "__main__":
    # Demo 1：分片对齐 → 可能 LOCAL；小表阈值 20MB
    run_experiment(
        n_nodes=3,
        n_tenants=80,
        users_per_tenant=120,
        orders_per_tenant=400,
        gold_ratio=0.25,
        days_span=60,
        time_window_days=30,
        aligned_by_tenant=True,
        small_threshold_mb=20.0,
        bandwidth_MBps=100.0,
        rtt_ms=1.0,
        seed=7,
    )

    # Demo 2：分片不对齐 → 被迫 BROADCAST/REPARTITION；调小阈值让它倾向重分区
    run_experiment(
        n_nodes=4,
        n_tenants=100,
        users_per_tenant=200,
        orders_per_tenant=600,
        gold_ratio=0.2,
        days_span=90,
        time_window_days=14,
        aligned_by_tenant=False,  # 不对齐
        small_threshold_mb=5.0,  # 更小阈值→更可能 REPARTITION
        bandwidth_MBps=50.0,
        rtt_ms=2.0,
        seed=11,
    )

# 极简“分析/重做/撤销”规划器
from dataclasses import dataclass
from typing import Optional, Dict, List, Tuple
import heapq


@dataclass
class LogRec:
    lsn: int
    prev: int
    xid: int
    typ: str
    page: Optional[str] = None


# 示例日志
LOG = [
    LogRec(10, -1, 1, "BEGIN"),
    LogRec(20, 10, 1, "UPDATE", "A"),
    LogRec(30, 20, 1, "UPDATE", "B"),
    LogRec(40, -1, 2, "BEGIN"),
    LogRec(50, 30, 1, "COMMIT"),
    LogRec(60, 40, 2, "UPDATE", "A"),
    LogRec(70, 60, 2, "UPDATE", "C"),
    LogRec(80, 70, 2, "ABORT"),
]


def analysis(log: List[LogRec]):
    DPT: Dict[str, int] = {}
    TT: Dict[int, Tuple[str, int]] = {}  # xid -> (status,lastLSN)
    last_end_ckpt = 0  # 简化：从头扫描
    for r in log[last_end_ckpt:]:
        if r.typ in ("BEGIN", "UPDATE", "COMMIT", "ABORT"):
            status = {
                "BEGIN": "RUNNING",
                "UPDATE": "RUNNING",
                "COMMIT": "COMMITTING",
                "ABORT": "ABORTED",
            }[r.typ]
            TT[r.xid] = (status, r.lsn)
        if r.typ == "UPDATE" and r.page not in DPT:
            DPT[r.page] = r.lsn
    start_lsn = min(DPT.values()) if DPT else 0
    winners = {x for x, (st, _) in TT.items() if st == "COMMITTING"}
    losers = {x for x, (st, _) in TT.items() if st in ("RUNNING", "ABORTED")}
    return DPT, TT, start_lsn, winners, losers


def build_prev_chain(log: List[LogRec]):
    # xid -> map lsn->prev，便于UNDO回溯
    chain: Dict[int, Dict[int, int]] = {}
    for r in log:
        chain.setdefault(r.xid, {})[r.lsn] = r.prev
    # 加速：xid -> lastLSN
    last = {xid: max(d.keys()) for xid, d in chain.items()}
    return chain, last


def plan_redo(log: List[LogRec], DPT: Dict[str, int], start_lsn: int):
    plan = []
    for r in log:
        if r.lsn < start_lsn:
            continue
        if r.typ not in ("UPDATE",):  # CLR 也要重做，这里示例无CLR
            continue
        if r.page in DPT and DPT[r.page] <= r.lsn:
            plan.append(("REDO", r.lsn, r.page))
    return plan


def plan_undo(log: List[LogRec], losers: set, chain, last):
    # 优先队列（最大堆）按 lastLSN 回溯
    pq = []
    for x in losers:
        heapq.heappush(pq, (-last[x], x))  # max-heap via negative
    undo = []
    while pq:
        neg_lsn, xid = heapq.heappop(pq)
        lsn = -neg_lsn
        # 找到该 xid 在 lsn 及之前的 UPDATE
        rec = next((r for r in log if r.lsn == lsn and r.xid == xid), None)
        if not rec:
            continue
        if rec.typ == "UPDATE":
            undo.append(("UNDO", xid, lsn, rec.page))
        prev = chain[xid].get(lsn, -1)
        if prev >= 0:
            heapq.heappush(pq, (-prev, xid))
        # 到 BEGIN 为止即写 END
    return undo


if __name__ == "__main__":
    DPT, TT, start, winners, losers = analysis(LOG)
    chain, last = build_prev_chain(LOG)
    print("DPT:", DPT)
    print("TT :", TT)
    print("REDO from LSN:", start, "→", plan_redo(LOG, DPT, start))
    print("Losers:", losers, "UNDO plan:", plan_undo(LOG, losers, chain, last))

from __future__ import annotations
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple
import json, os, time


@dataclass
class LogRec:
    lsn: int
    ts: int  # 提交时间戳（逻辑时钟）
    op: str  # "PUT"|"DEL"|"BEGIN"|"COMMIT"|"ABORT"
    key: Optional[str] = None
    val: Optional[str] = None
    txn: Optional[int] = None


class MVCCKV:
    """
    - MVCC: state[key] = [(ts, val, tombstone), ...] 递减按 ts 排序
    - WAL:  追加到 wal_path；checkpoint 将快照写到 ckpt_path
    """

    def __init__(self, wal_path="wal.jsonl", ckpt_path="checkpoint.json"):
        self.wal_path = wal_path
        self.ckpt_path = ckpt_path
        self.state: Dict[str, List[Tuple[int, str, bool]]] = {}
        self.next_lsn = 1
        self.next_ts = int(time.time())  # 逻辑近似
        self.open_txns: Dict[int, List[LogRec]] = {}  # txn_id -> records

    # ---------- 基础工具 ----------
    def _append_wal(self, rec: LogRec):
        with open(self.wal_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec.__dict__, ensure_ascii=False) + "\n")

    def _apply_rec(self, rec: LogRec, applying_recovery=False):
        # 仅应用提交后的 PUT/DEL 到 MVCC
        if rec.op == "PUT":
            self.state.setdefault(rec.key, []).insert(0, (rec.ts, rec.val, False))
        elif rec.op == "DEL":
            self.state.setdefault(rec.key, []).insert(0, (rec.ts, "", True))

    # ---------- 事务 API（简版） ----------
    def begin(self) -> int:
        txn_id = int(time.time() * 1000) % 10**9
        self.open_txns[txn_id] = []
        self._append_wal(LogRec(self.next_lsn, self.next_ts, "BEGIN", txn=txn_id))
        self.next_lsn += 1
        self.next_ts += 1
        return txn_id

    def put(self, txn_id: int, key: str, val: str):
        assert txn_id in self.open_txns
        rec = LogRec(self.next_lsn, self.next_ts, "PUT", key, val, txn=txn_id)
        self.open_txns[txn_id].append(rec)
        self._append_wal(rec)
        self.next_lsn += 1
        self.next_ts += 1

    def delete(self, txn_id: int, key: str):
        assert txn_id in self.open_txns
        rec = LogRec(self.next_lsn, self.next_ts, "DEL", key, None, txn=txn_id)
        self.open_txns[txn_id].append(rec)
        self._append_wal(rec)
        self.next_lsn += 1
        self.next_ts += 1

    def commit(self, txn_id: int):
        # 写 COMMIT 后才算持久
        assert txn_id in self.open_txns
        self._append_wal(LogRec(self.next_lsn, self.next_ts, "COMMIT", txn=txn_id))
        # 将本事务的更新按 ts 应用到 MVCC
        for rec in self.open_txns[txn_id]:
            self._apply_rec(rec)
        del self.open_txns[txn_id]
        self.next_lsn += 1
        self.next_ts += 1

    def abort(self, txn_id: int):
        assert txn_id in self.open_txns
        self._append_wal(LogRec(self.next_lsn, self.next_ts, "ABORT", txn=txn_id))
        del self.open_txns[txn_id]
        self.next_lsn += 1
        self.next_ts += 1

    # ---------- 读 API ----------
    def get(self, key: str, as_of_ts: Optional[int] = None) -> Optional[str]:
        versions = self.state.get(key, [])
        t = as_of_ts if as_of_ts is not None else float("inf")
        for ts, val, tomb in versions:
            if ts <= t:
                return None if tomb else val
        return None

    # ---------- 检查点 & 恢复 ----------
    def checkpoint(self):
        snap = {k: versions for k, versions in self.state.items()}
        with open(self.ckpt_path, "w", encoding="utf-8") as f:
            json.dump({"state": snap, "next_ts": self.next_ts}, f, ensure_ascii=False)
        # 可配合记录 last_ckpt_lsn；这里简单从头重放（教学）

    def recover(self):
        # 1) 读取快照
        self.state.clear()
        last_ts = 0
        if os.path.exists(self.ckpt_path):
            with open(self.ckpt_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                self.state = {
                    k: [tuple(x) for x in v] for k, v in data["state"].items()
                }
                last_ts = data.get("next_ts", 0)
        # 2) 重放 WAL（redo 已提交事务；撤销未提交）
        in_txn: Dict[int, List[LogRec]] = {}
        if os.path.exists(self.wal_path):
            with open(self.wal_path, "r", encoding="utf-8") as f:
                for line in f:
                    d = json.loads(line)
                    rec = LogRec(**d)
                    self.next_lsn = max(self.next_lsn, rec.lsn + 1)
                    self.next_ts = max(self.next_ts, rec.ts + 1, last_ts)
                    if rec.op == "BEGIN":
                        in_txn[rec.txn] = []
                    elif rec.op in ("PUT", "DEL"):
                        in_txn.setdefault(rec.txn, []).append(rec)
                    elif rec.op == "COMMIT":
                        for r in in_txn.get(rec.txn, []):
                            self._apply_rec(r, applying_recovery=True)
                        in_txn.pop(rec.txn, None)
                    elif rec.op == "ABORT":
                        in_txn.pop(rec.txn, None)
        # 未见 COMMIT 的事务自动视为 ABORT（撤销）
        # 简化：因我们只在 commit 时才应用，对未提交的无需额外 undo 日志


if __name__ == "__main__":
    for p in ("wal.jsonl", "checkpoint.json"):
        try:
            os.remove(p)
        except FileNotFoundError:
            pass

    kv = MVCCKV()
    t1 = kv.begin()
    kv.put(t1, "a", "v1")
    kv.commit(t1)
    t2 = kv.begin()
    kv.put(t2, "a", "v2")
    kv.commit(t2)
    print("最新 a =", kv.get("a"))  # v2
    ts_now = kv.next_ts
    print("as_of(ts_now-1) =", kv.get("a", ts_now - 1))  # v2 或 v1 取决于时序
    kv.checkpoint()

    # 模拟崩溃后恢复
    kv2 = MVCCKV()
    kv2.recover()
    print("恢复后 a =", kv2.get("a"))

# --------------------------------------------
# 课堂用最小验证：Generator / Nemesis / History / Checker
# --------------------------------------------
from __future__ import annotations
from dataclasses import dataclass, asdict
from typing import Any, Dict, List, Optional, Tuple
import argparse, json, random, threading, time, queue, itertools
from collections import defaultdict, deque

# =============== 通用：事件/历史记录 =================

@dataclass
class Event:
    typ: str            # "invoke" | "ok" | "fail" | "info"
    process: int        # 会话/线程ID
    t: float            # 时间戳
    f: str              # 操作名
    value: Any          # 载荷（含key/value/tx等）

class History:
    def __init__(self, path: Optional[str] = None):
        self.lock = threading.Lock()
        self.events: List[Event] = []
        self.path = path
        if path:
            open(path, "w").close()

    def append(self, ev: Event):
        with self.lock:
            self.events.append(ev)
            if self.path:
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(asdict(ev), ensure_ascii=False) + "\n")

    def snapshot(self) -> List[Event]:
        with self.lock:
            return list(self.events)

# =============== SUT：寄存器（强/弱） =================

class LinearizableRegister:
    """单副本、加锁；读写线性化"""
    def __init__(self):
        self._lock = threading.Lock()
        self._val = 0

    def write(self, v: int):
        with self._lock:
            self._val = v

    def read(self) -> int:
        with self._lock:
            return self._val

class AsyncReplicatedRegister:
    """
    leader/follower 两副本，异步复制；读可路由到 follower。
    配合 Nemesis 可暂停复制或强制把读路由到 follower，制造陈旧读/RYW失败。
    """
    def __init__(self, base_val: int = 0):
        self._leader = base_val
        self._follower = base_val
        self._lead_lock = threading.Lock()
        self._foll_lock = threading.Lock()

        self._replicate_q: "queue.Queue[int]" = queue.Queue()
        self._replication_paused = threading.Event()
        self._replication_paused.clear()  # default: running
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._replication_loop, daemon=True)
        self._thread.start()

        self.route_reads_to_follower = False  # 由 Nemesis 控制
        self.replication_lag_ms = (5, 25)     # 复制延迟范围

    def _replication_loop(self):
        while not self._stop.is_set():
            try:
                v = self._replicate_q.get(timeout=0.05)
            except queue.Empty:
                continue
            # 人为延迟 + 可暂停
            while self._replication_paused.is_set() and not self._stop.is_set():
                time.sleep(0.01)
            if self.replication_lag_ms:
                time.sleep(random.uniform(*self.replication_lag_ms)/1000.0)
            with self._foll_lock:
                self._follower = v

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=1)

    # API
    def write(self, v: int):
        with self._lead_lock:
            self._leader = v
            # 异步复制
            self._replicate_q.put(v)

    def read(self) -> int:
        if self.route_reads_to_follower:
            with self._foll_lock:
                return self._follower
        else:
            with self._lead_lock:
                return self._leader

# =============== SUT：银行（弱/强） =================

class BankWeak:
    """
    两账户 A/B，不加锁事务：制造明显的丢失更新
    """
    def __init__(self, a0=1000, b0=1000):
        self.A = a0
        self.B = b0

    def transfer(self, from_acc: str, to_acc: str, amount: int) -> Dict[str, Any]:
        # 模拟读-算-写（无锁），加入延迟放大竞态窗口
        if from_acc == "A":
            old_from = self.A
            time.sleep(0.001)  # 放大竞态窗口
            self.A = old_from - amount
        else:
            old_from = self.B
            time.sleep(0.001)
            self.B = old_from - amount
            
        if to_acc == "B":
            old_to = self.B
            time.sleep(0.001)
            self.B = old_to + amount
        else:
            old_to = self.A
            time.sleep(0.001)
            self.A = old_to + amount
            
        return {"reads": {from_acc: old_from, to_acc: old_to},
                "writes": {from_acc: (old_from - amount), to_acc: (old_to + amount)}}

    def total(self) -> int:
        return self.A + self.B

class BankStrong:
    """粗暴全局锁，确保串行化（课堂用）"""
    def __init__(self, a0=1000, b0=1000):
        self.A = a0
        self.B = b0
        self._lock = threading.Lock()

    def transfer(self, from_acc: str, to_acc: str, amount: int) -> Dict[str, Any]:
        with self._lock:
            if from_acc == "A":
                old_from = self.A
                self.A = old_from - amount
            else:
                old_from = self.B
                self.B = old_from - amount
                
            if to_acc == "B":
                old_to = self.B
                self.B = old_to + amount
            else:
                old_to = self.A
                self.A = old_to + amount
                
            return {"reads": {from_acc: old_from, to_acc: old_to},
                    "writes": {from_acc: (old_from - amount), to_acc: (old_to + amount)}}

    def total(self) -> int:
        with self._lock:
            return self.A + self.B

# =============== Nemesis：故障注入 =================

class Nemesis:
    """
    - 对寄存器：lag -> 暂停复制；route -> 强制走 follower 读
    - 对银行：此处不做磁盘/时钟，聚焦并发导致的逻辑异常
    """
    def __init__(self, sut: Any, modes: List[str], period=0.5):
        self.sut = sut
        self.modes = set(modes)
        self.period = period
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=1)

    def _loop(self):
        while not self._stop.is_set():
            # 每个周期切换/扰动一次
            if isinstance(self.sut, AsyncReplicatedRegister):
                if "route" in self.modes:
                    self.sut.route_reads_to_follower = not self.sut.route_reads_to_follower
                if "lag" in self.modes:
                    # 交替暂停复制
                    paused = self.sut._replication_paused.is_set()
                    if paused:
                        self.sut._replication_paused.clear()
                    else:
                        self.sut._replication_paused.set()
            time.sleep(self.period)

# =============== 生成器：并发工作负载 =================

def run_register_workload(client_id: int, hist: History, reg, stop_evt: threading.Event):
    """
    混合读写；写入“会话自增序列”方便做 RYW/Monotonic 检查
    """
    my_counter = 0
    rnd = random.Random(client_id * 1337 + int(time.time()))
    while not stop_evt.is_set():
        op = "write" if rnd.random() < 0.4 else "read"
        if op == "write":
            my_counter += 1
            val = (client_id << 24) | my_counter  # session-tagged value
            hist.append(Event("invoke", client_id, time.time(), "write", {"v": val}))
            try:
                reg.write(val)
                hist.append(Event("ok", client_id, time.time(), "write", {"v": val}))
            except Exception as e:
                hist.append(Event("fail", client_id, time.time(), "write", {"v": val, "err": str(e)}))
        else:
            hist.append(Event("invoke", client_id, time.time(), "read", {}))
            try:
                v = reg.read()
                hist.append(Event("ok", client_id, time.time(), "read", {"v": v}))
            except Exception as e:
                hist.append(Event("fail", client_id, time.time(), "read", {"err": str(e)}))
        time.sleep(rnd.uniform(0.001, 0.01))

def run_bank_workload(client_id: int, hist: History, bank, stop_evt: threading.Event):
    rnd = random.Random(client_id * 999 + int(time.time()))
    accs = [("A", "B"), ("B", "A")]
    while not stop_evt.is_set():
        (src, dst) = rnd.choice(accs)
        amt = rnd.choice([1, 2, 5, 10])
        txid = (client_id << 20) | rnd.randrange(1 << 18)
        hist.append(Event("invoke", client_id, time.time(), "xfer", {"txid": txid, "from": src, "to": dst, "amt": amt}))
        try:
            info = bank.transfer(src, dst, amt)
            hist.append(Event("ok", client_id, time.time(), "xfer", {"txid": txid, "from": src, "to": dst, "amt": amt, "meta": info}))
        except Exception as e:
            hist.append(Event("fail", client_id, time.time(), "xfer", {"txid": txid, "err": str(e)}))
        time.sleep(rnd.uniform(0.005, 0.02))

# =============== Checkers：必要条件/会话/不变式 =================

def checker_linearizability_necessary(history: List[Event]) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """
    单键寄存器的“必要条件”线性化检查（能抓典型陈旧读）：
    - 对每个 read(ok) 事件 R：找在 R.invoke 之前完成的「最后一次 write(ok)」= W*
      * 若 R 返回的值 != W* 的值，且也 != 任一与 R 并发的 write 值 => 报告陈旧读
    - 该方法非充分
    """
    # 提取 write/read 成对事件，并记录 invoke/ok 时间
    writes = []
    reads = []
    inflight_write_by_proc = {}
    inflight_read_by_proc = {}

    for ev in history:
        if ev.f == "write":
            if ev.typ == "invoke":
                inflight_write_by_proc[ev.process] = ev
            elif ev.typ == "ok":
                inv = inflight_write_by_proc.pop(ev.process, None)
                if inv:
                    writes.append({"inv": inv.t, "ok": ev.t, "val": ev.value["v"]})
        elif ev.f == "read":
            if ev.typ == "invoke":
                inflight_read_by_proc[ev.process] = ev
            elif ev.typ == "ok":
                inv = inflight_read_by_proc.pop(ev.process, None)
                if inv:
                    reads.append({"inv": inv.t, "ok": ev.t, "val": ev.value["v"]})

    writes.sort(key=lambda x: x["ok"])

    def overlapping_writes(r):
        return [w for w in writes if (w["inv"] < r["ok"] and w["ok"] > r["inv"])]

    for r in reads:
        # 找 R.invoke 之前完成的最后一次写
        prior = [w for w in writes if w["ok"] <= r["inv"]]
        last = prior[-1] if prior else None
        if last and r["val"] != last["val"]:
            # 若与 R 并发的写也没写出 r["val"]，则一定是陈旧读
            ov = overlapping_writes(r)
            if all(w["val"] != r["val"] for w in ov):
                return False, {"reason": "stale-read-after-complete-write",
                               "read": r, "last_write_before": last, "overlaps": ov[:3]}
    return True, None

def decode_value(v: int) -> Tuple[int, int]:
    """解码 session-tagged value: (session_id, counter)"""
    session = v >> 24
    counter = v & 0xFFFFFF
    return session, counter

def checker_session_guarantees(history: List[Event]) -> Dict[str, Tuple[bool, Optional[Dict[str, Any]]]]:
    """
    同一会话的：
    - RYW（读己之写）：在该会话一次 write(ok) 之后的 read(ok)，
      如果读到本会话的值，counter 应该 >= 最后写的 counter；
      如果读到其他会话的值，需要确保不是比自己写入之前更旧的值
    - Monotonic Reads：同一会话多次 read，如果读到同会话的值，counter 应单调递增
    """
    by_proc = defaultdict(list)
    for ev in history:
        by_proc[ev.process].append(ev)

    # 构建全局写序列（按完成时间排序）
    all_writes = []
    inflight_write = {}
    for ev in history:
        if ev.f == "write":
            if ev.typ == "invoke":
                inflight_write[ev.process] = ev
            elif ev.typ == "ok":
                inv = inflight_write.pop(ev.process, None)
                if inv:
                    all_writes.append({"proc": ev.process, "inv": inv.t, "ok": ev.t, "val": ev.value["v"]})
    all_writes.sort(key=lambda x: x["ok"])

    ryw_ok = True
    ryw_e = None
    mono_ok = True
    mono_e = None

    for proc, evs in by_proc.items():
        # Monotonic Reads: 如果读到同一会话的值，counter 应该递增
        last_read_val = None
        last_read_session = None
        for ev in evs:
            if ev.f == "read" and ev.typ == "ok":
                v = ev.value["v"]
                session, counter = decode_value(v)
                
                # 如果连续两次读都是同一个会话的值，检查单调性
                if last_read_session == session and last_read_val is not None:
                    _, last_counter = decode_value(last_read_val)
                    if counter < last_counter:
                        mono_ok = False
                        mono_e = {"proc": proc, "prev": last_read_val, "now": v, "t": ev.t,
                                "detail": f"session {session} counter {counter} < {last_counter}"}
                        break
                
                last_read_val = v
                last_read_session = session

        # RYW: 读到的值不能比自己写的更旧
        last_write_val = None
        last_write_time = None
        for ev in evs:
            if ev.f == "write" and ev.typ == "ok":
                last_write_val = ev.value["v"]
                last_write_time = ev.t
            elif ev.f == "read" and ev.typ == "ok":
                if last_write_val is not None:
                    read_val = ev.value["v"]
                    read_session, read_counter = decode_value(read_val)
                    write_session, write_counter = decode_value(last_write_val)
                    
                    # 如果读到本会话的值，counter 必须 >= 最后写的
                    if read_session == proc and read_counter < write_counter:
                        ryw_ok = False
                        ryw_e = {"proc": proc, "expected_at_least": last_write_val, 
                               "got": read_val, "t": ev.t,
                               "detail": f"read own value with counter {read_counter} < {write_counter}"}
                        break
                    
                    # 如果读到其他会话的值，检查是否比自己写之前的全局状态更旧
                    # 找到自己写入时的全局位置
                    my_write_pos = None
                    for i, w in enumerate(all_writes):
                        if w["proc"] == proc and w["val"] == last_write_val:
                            my_write_pos = i
                            break
                    
                    if my_write_pos is not None:
                        # 检查读到的值是否在自己写之前
                        read_write = None
                        for w in all_writes:
                            if w["val"] == read_val:
                                read_write = w
                                break
                        
                        if read_write and read_write["ok"] < last_write_time - 0.05:  # 给一点时间容差
                            # 读到了明显更旧的值（在自己写之前完成的）
                            ryw_ok = False
                            ryw_e = {"proc": proc, "expected_at_least": last_write_val,
                                   "got": read_val, "t": ev.t,
                                   "detail": f"read stale value from before own write"}
                            break

    return {
        "RYW": (ryw_ok, ryw_e),
        "MonotonicReads": (mono_ok, mono_e),
    }

def checker_bank_conservation(history: List[Event], a0=1000, b0=1000, final_sum: Optional[int]=None) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """
    守恒不变式：总额应恒为 a0+b0。若提供 final_sum（来自 SUT），也会对齐检查。
    同时输出可能的最小反例（取一组互相覆盖的并发转账）。
    """
    total0 = a0 + b0
    if final_sum is not None and final_sum != total0:
        # 提取最小反例：找两笔互相覆盖（同一账户读旧写新）
        xfers = [ev for ev in history if ev.f == "xfer" and ev.typ == "ok"]
        # 简易启发：找读取相同旧余额并发写入的两笔
        for e1, e2 in itertools.combinations(xfers, 2):
            r1 = e1.value["meta"]["reads"]; w1 = e1.value["meta"]["writes"]
            r2 = e2.value["meta"]["reads"]; w2 = e2.value["meta"]["writes"]
            # 只要有同一账户读到相同旧值，且最终写入不同结果，就足以展示丢失更新
            inter = set(r1.keys()).intersection(r2.keys())
            for acc in inter:
                if r1[acc] == r2[acc] and w1.get(acc) != w2.get(acc):
                    return False, {"reason": "conservation-violated",
                                   "expected": total0, "got": final_sum,
                                   "witness": [{"tx": e1.value}, {"tx": e2.value}]}
        return False, {"reason": "conservation-violated", "expected": total0, "got": final_sum}
    return True, None

# =============== 主程序：装配/运行/报告 =================

def run_scenario(args):
    hist = History(args.history)
    stop_evt = threading.Event()
    threads: List[threading.Thread] = []

    if args.scenario.startswith("register"):
        if args.scenario.endswith("strong"):
            reg = LinearizableRegister()
            nem = Nemesis(reg, modes=[], period=args.nemesis_period)
        else:
            reg = AsyncReplicatedRegister()
            nem = Nemesis(reg, modes=args.nemesis.split(",") if args.nemesis else [], period=args.nemesis_period)
            nem.start()

        for cid in range(args.clients):
            th = threading.Thread(target=run_register_workload, args=(cid, hist, reg, stop_evt), daemon=True)
            th.start()
            threads.append(th)

        time.sleep(args.duration)
        stop_evt.set()
        for th in threads: th.join()
        if isinstance(reg, AsyncReplicatedRegister):
            nem.stop(); reg.stop()

        H = hist.snapshot()
        ok, reason = checker_linearizability_necessary(H)
        sess = checker_session_guarantees(H)
        print("\n=== Register Report ===")
        print("Necessary Linearizability:", "PASS" if ok else f"FAIL -> {reason}")
        for k, (okk, detail) in sess.items():
            print(f"{k}: {'PASS' if okk else 'FAIL -> '+str(detail)}")

    elif args.scenario.startswith("bank"):
        if args.scenario.endswith("strong"):
            bank = BankStrong()
        else:
            bank = BankWeak()

        for cid in range(args.clients):
            th = threading.Thread(target=run_bank_workload, args=(cid, hist, bank, stop_evt), daemon=True)
            th.start()
            threads.append(th)

        time.sleep(args.duration)
        stop_evt.set()
        for th in threads: th.join()

        H = hist.snapshot()
        ok, detail = checker_bank_conservation(H, final_sum=bank.total())
        print("\n=== Bank Report ===")
        print("Conservation:", "PASS" if ok else f"FAIL -> {detail}")
        print(f"Final A+B = {bank.total()} (expected {2000})")
    else:
        raise ValueError("unknown scenario")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--scenario", required=True,
                   choices=["register-weak","register-strong","bank-weak","bank-strong"])
    p.add_argument("--clients", type=int, default=8)
    p.add_argument("--duration", type=int, default=5)
    p.add_argument("--history", type=str, default=None, help="保存 JSONL 历史到文件")
    p.add_argument("--nemesis", type=str, default="lag,route", help="register-weak 可用: lag,route（逗号分隔）")
    p.add_argument("--nemesis-period", type=float, default=0.5)
    args = p.parse_args()
    run_scenario(args)

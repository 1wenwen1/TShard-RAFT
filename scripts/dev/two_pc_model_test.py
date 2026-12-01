#!/usr/bin/env python3
"""Model-level test for the P0 decision-first 2PC (run: python3 scripts/dev/two_pc_model_test.py).

Simulates the protocol rules implemented in server.cpp / transaction_coordinator.cpp
(not the C++ code itself, which cannot be built in this workspace) and checks the
safety invariants under every crash point:

  I1  receiver credited at most once per tx
  I2  sender refunded at most once per tx
  I3  no refund once a COMMIT decision exists
  I4  no credit once an ABORT decision exists
  I5  client is told success only if the receiver was credited
  I6  after recovery + drain, balances are exactly "committed xor refunded"
  I7  after recovery + drain, no pending tx remains
"""

INIT = 1000


class State:
    def __init__(self, amount=10):
        self.amount = amount
        self.src = INIT
        self.dst = INIT
        self.pending = {}          # tx_id -> None | 1 (commit) | -1 (abort)
        self.pending_tx = None
        self.credited = 0
        self.refunded = 0
        self.client_success = 0
        self.client_failure = 0
        self.participant_pending = False
        self.decided = False
        self.finalized = False
        self.tx_applied = False
        # queues (records to apply)
        self.src_records = []      # ('decision', c) / ('finalize', c)
        self.part_records = []     # ('commit',) / ('abort',)

    # ---- source shard ----
    def apply_tx(self):
        self.tx_applied = True
        self.src -= self.amount
        self.pending[self.pending_tx] = None

    def enqueue_decision(self, committed):
        self.src_records.append(("decision", committed))

    def enqueue_finalize(self, committed):
        self.src_records.append(("finalize", committed))

    def apply_src(self):
        while self.src_records:
            kind, c = self.src_records.pop(0)
            if kind == "decision":
                if self.pending.get(self.pending_tx) is not None:
                    continue            # duplicate decision: ignored
                self.pending[self.pending_tx] = 1 if c else -1
                self.decided = True
                if not c:
                    self.src += self.amount   # refund exactly once
                    self.refunded += 1
            else:  # finalize
                if self.pending.get(self.pending_tx) is None:
                    continue            # duplicate finalize: ignored
                del self.pending[self.pending_tx]
                self.finalized = True
                if c:
                    self.client_success += 1
                else:
                    self.client_failure += 1

    # ---- participant shard ----
    def apply_prepare(self):
        self.participant_pending = True

    def enqueue_delivery(self, committed):
        self.part_records.append(("commit" if committed else "abort",))

    def apply_part(self):
        while self.part_records:
            kind, = self.part_records.pop(0)
            if kind == "commit":
                if self.participant_pending:
                    self.participant_pending = False
                    self.dst += self.amount
                    self.credited += 1
            else:
                self.participant_pending = False

    def leader_start(self):
        # undecided -> abort decision (safe: no commit was ever sent);
        # decided -> re-drive the recorded outcome.
        if self.pending_tx not in self.pending:
            return
        d = self.pending[self.pending_tx]
        if d is None:
            self.enqueue_decision(False)
        else:
            self.enqueue_delivery(d > 0)


def run(fault_at, abort_path=False):
    """fault_at: kill all future steps after this index (None = no fault)."""
    st = State()
    st.pending_tx = "tx1"
    steps = []
    steps.append(("tx", None))
    steps.append(("prepare", None))
    steps.append(("decision", not abort_path))
    steps.append(("apply_src", None))
    steps.append(("deliver", "commit" if not abort_path else "abort"))
    steps.append(("apply_part", None))
    steps.append(("finalize", None))
    steps.append(("apply_src", None))

    for i, (kind, arg) in enumerate(steps):
        if fault_at is not None and i >= fault_at:
            break
        if kind == "tx":
            st.apply_tx()
        elif kind == "prepare":
            if not abort_path:
                st.apply_prepare()
        elif kind == "decision":
            st.enqueue_decision(arg)
        elif kind == "apply_src":
            st.apply_src()
        elif kind == "deliver":
            st.enqueue_delivery(arg == "commit")
        elif kind == "apply_part":
            st.apply_part()
        elif kind == "finalize":
            # Only a decided tx may be finalized; a crashed coordinator simply
            # never reaches this step.
            d = st.pending.get(st.pending_tx)
            if d is not None:
                st.enqueue_finalize(d > 0)

    # ---- recovery ----
    # A crash loses everything that was only queued in the block producer and
    # not yet applied (both shards).
    st.src_records.clear()
    st.part_records.clear()
    # The block producer may have been killed with an undecided tx still queued:
    # leader_start would have re-queued nothing either way, so clear first.
    st.leader_start()
    st.apply_src()          # may enqueue delivery if undecided->abort
    st.apply_part()         # participant applies whatever was delivered
    # finish() re-drives any decided-but-unfinalized tx until ack
    if st.pending_tx in st.pending:
        d = st.pending[st.pending_tx]
        st.enqueue_delivery(d > 0)
        st.apply_part()
        st.enqueue_finalize(d > 0)
        st.apply_src()

    # ---- invariants ----
    if not st.tx_applied:
        assert st.src == INIT and st.dst == INIT
        assert not st.pending and st.client_success == 0
        return "not-started"
    committed = st.credited == 1
    refunded = st.refunded == 1
    assert st.credited <= 1, f"double credit at fault {fault_at}"
    assert st.refunded <= 1, f"double refund at fault {fault_at}"
    if committed:
        assert not refunded, f"refund after commit at fault {fault_at}"
        assert st.src == INIT - st.amount, f"src balance {st.src} at fault {fault_at}"
        assert st.dst == INIT + st.amount, f"dst balance {st.dst} at fault {fault_at}"
    else:
        assert st.src == INIT, f"src not restored at fault {fault_at}"
        assert st.dst == INIT, f"dst changed without credit at fault {fault_at}"
        assert refunded, f"tx neither committed nor refunded at fault {fault_at}"
    assert st.client_success <= 1
    assert st.client_success == (1 if committed else 0), (
        f"false client success at fault {fault_at}")
    assert not st.pending, f"pending left after drain at fault {fault_at}"
    return "commit" if committed else "abort"


def main():
    results = []
    for abort_path in (False, True):
        for fault in [None] + list(range(8)):
            outcome = run(fault, abort_path)
            results.append((abort_path, fault, outcome))
    for abort_path, fault, outcome in results:
        path = "abort" if abort_path else "commit"
        print(f"  path={path:<6} fault_at={str(fault):<4} -> {outcome}")
    print(f"[model] {len(results)} scenarios passed")


if __name__ == "__main__":
    main()

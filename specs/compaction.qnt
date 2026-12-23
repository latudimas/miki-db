// Miki DB — Crash-Safe WAL Compaction & Ping-Pong A/B Checkpointing Spec
//
// Models append-only WAL writes interleaved with two-slot (A/B) checkpointing:
//   1. Pick inactive checkpoint slot (lower valid txId).
//   2. Write & flush full CRC32-checked snapshot into inactive slot.
//   3. Truncate obsolete WAL frames.
// Models crashes at EVERY stage (mid-snapshot write, post-snapshot pre-truncate,
// mid-WAL truncate, and corrupt WAL tail) and proves zero committed data loss.

module compaction {
  type WalEntry = {
    txId: int,
    key: int,
    value: int,
    valid: bool
  }

  type SnapshotSlot = {
    present: bool,
    valid: bool,
    txId: int,
    state: int -> int
  }

  pure val KEYS: Set[int] = Set(1, 2, 3)
  pure val VALUES: Set[int] = Set(10, 20, 30)

  pure val EMPTY_SLOT: SnapshotSlot = {
    present: false,
    valid: false,
    txId: 0,
    state: Map()
  }

  var wal: List[WalEntry]
  var ckptA: SnapshotSlot
  var ckptB: SnapshotSlot
  var compactPhase: str
  var targetSlot: str
  var pendingSnapTxId: int
  var pendingSnapState: int -> int
  var liveState: int -> int
  var oracleState: int -> int
  var nextTxId: int
  var crashed: bool
  var completedCompactions: int

  pure def validWalPrefixLen(entries: List[WalEntry]): int =
    entries.foldl(
      { len: 0, stopped: false },
      (acc, e) =>
        if (acc.stopped)
          acc
        else if (e.valid)
          { len: acc.len + 1, stopped: false }
        else
          { len: acc.len, stopped: true }
    ).len

  pure def validWalPrefix(entries: List[WalEntry]): List[WalEntry] =
    entries.slice(0, validWalPrefixLen(entries))

  pure def pickBestSlot(a: SnapshotSlot, b: SnapshotSlot): SnapshotSlot = {
    val aOk = a.present and a.valid
    val bOk = b.present and b.valid
    if (aOk and bOk)
      if (a.txId >= b.txId) a else b
    else if (aOk)
      a
    else if (bOk)
      b
    else
      EMPTY_SLOT
  }

  pure def pickInactiveSlotName(a: SnapshotSlot, b: SnapshotSlot): str = {
    val aOk = a.present and a.valid
    val bOk = b.present and b.valid
    if (aOk and bOk)
      if (a.txId >= b.txId) "B" else "A"
    else if (aOk)
      "B"
    else
      "A"
  }

  pure def replayWalAfter(
    baseState: int -> int,
    baseTxId: int,
    entries: List[WalEntry]
  ): int -> int =
    entries.foldl(
      baseState,
      (acc, e) =>
        if (e.txId > baseTxId)
          acc.put(e.key, e.value)
        else
          acc
    )

  pure def recoverStateFromDisk(
    a: SnapshotSlot,
    b: SnapshotSlot,
    entries: List[WalEntry]
  ): int -> int = {
    val best = pickBestSlot(a, b)
    val cleanWal = validWalPrefix(entries)
    replayWalAfter(best.state, best.txId, cleanWal)
  }

  action init = all {
    wal' = List(),
    ckptA' = EMPTY_SLOT,
    ckptB' = EMPTY_SLOT,
    compactPhase' = "IDLE",
    targetSlot' = "A",
    pendingSnapTxId' = 0,
    pendingSnapState' = Map(),
    liveState' = Map(),
    oracleState' = Map(),
    nextTxId' = 1,
    crashed' = false,
    completedCompactions' = 0,
  }

  // Normal committed transaction appended to WAL and applied to live memory.
  action commitWrite = all {
    not(crashed),
    compactPhase == "IDLE",
    wal.length() < 6,
    nondet key = oneOf(KEYS)
    nondet value = oneOf(VALUES)
    val entry: WalEntry = {
      txId: nextTxId,
      key: key,
      value: value,
      valid: true
    }
    all {
      wal' = wal.append(entry),
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = pendingSnapTxId,
      pendingSnapState' = pendingSnapState,
      liveState' = liveState.put(key, value),
      oracleState' = oracleState.put(key, value),
      nextTxId' = nextTxId + 1,
      crashed' = false,
      completedCompactions' = completedCompactions,
    }
  }

  // Step 1 of compaction: acquire writer lock and select the inactive slot.
  action beginCompaction = all {
    not(crashed),
    compactPhase == "IDLE",
    wal.length() > 0,
    val chosen = pickInactiveSlotName(ckptA, ckptB)
    all {
      wal' = wal,
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "WRITING_SLOT",
      targetSlot' = chosen,
      pendingSnapTxId' = nextTxId - 1,
      pendingSnapState' = liveState,
      liveState' = liveState,
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = false,
      completedCompactions' = completedCompactions,
    }
  }

  // Step 2 of compaction: write & flush complete valid snapshot into targetSlot.
  action finishSnapshotFlush = all {
    not(crashed),
    compactPhase == "WRITING_SLOT",
    val snap: SnapshotSlot = {
      present: true,
      valid: true,
      txId: pendingSnapTxId,
      state: pendingSnapState
    }
    all {
      wal' = wal,
      ckptA' = if (targetSlot == "A") snap else ckptA,
      ckptB' = if (targetSlot == "B") snap else ckptB,
      compactPhase' = "SLOT_FLUSHED",
      targetSlot' = targetSlot,
      pendingSnapTxId' = pendingSnapTxId,
      pendingSnapState' = pendingSnapState,
      liveState' = liveState,
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = false,
      completedCompactions' = completedCompactions,
    }
  }

  // Step 3 of compaction: truncate obsolete WAL after snapshot is durable.
  action finishTruncateWal = all {
    not(crashed),
    compactPhase == "SLOT_FLUSHED",
    all {
      wal' = List(),
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = liveState,
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = false,
      completedCompactions' = completedCompactions + 1,
    }
  }

  // Power loss while writing targetSlot leaves targetSlot partial/CRC-invalid.
  action crashDuringSnapshotWrite = all {
    not(crashed),
    compactPhase == "WRITING_SLOT",
    val brokenSnap: SnapshotSlot = {
      present: true,
      valid: false,
      txId: pendingSnapTxId,
      state: Map()
    }
    all {
      wal' = wal,
      ckptA' = if (targetSlot == "A") brokenSnap else ckptA,
      ckptB' = if (targetSlot == "B") brokenSnap else ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = Map(),
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = true,
      completedCompactions' = completedCompactions,
    }
  }

  // Power loss after snapshot flushed but before WAL was truncated.
  action crashAfterSnapshotFlush = all {
    not(crashed),
    compactPhase == "SLOT_FLUSHED",
    all {
      wal' = wal,
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = Map(),
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = true,
      completedCompactions' = completedCompactions,
    }
  }

  // Power loss during WAL truncate leaves garbage bytes in WAL while new snapshot is durable.
  action crashDuringWalTruncate = all {
    not(crashed),
    compactPhase == "SLOT_FLUSHED",
    val garbage: WalEntry = { txId: nextTxId, key: 1, value: 10, valid: false }
    all {
      wal' = [garbage],
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = Map(),
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = true,
      completedCompactions' = completedCompactions,
    }
  }

  // Power loss during normal write leaves a partial/corrupt tail frame in WAL.
  action crashCorruptWalTail = all {
    not(crashed),
    compactPhase == "IDLE",
    val badTail: WalEntry = { txId: nextTxId, key: 1, value: 10, valid: false }
    all {
      wal' = wal.append(badTail),
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = Map(),
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = true,
      completedCompactions' = completedCompactions,
    }
  }

  // Startup recovery: load highest valid snapshot slot, truncate corrupt WAL tail,
  // and replay all valid WAL entries with txId > snapshot.txId.
  action recover = all {
    crashed,
    val best = pickBestSlot(ckptA, ckptB)
    val cleanWal = validWalPrefix(wal)
    val recovered = replayWalAfter(best.state, best.txId, cleanWal)
    all {
      wal' = cleanWal,
      ckptA' = ckptA,
      ckptB' = ckptB,
      compactPhase' = "IDLE",
      targetSlot' = targetSlot,
      pendingSnapTxId' = 0,
      pendingSnapState' = Map(),
      liveState' = recovered,
      oracleState' = oracleState,
      nextTxId' = nextTxId,
      crashed' = false,
      completedCompactions' = completedCompactions,
    }
  }

  action step = any {
    commitWrite,
    beginCompaction,
    finishSnapshotFlush,
    finishTruncateWal,
    crashDuringSnapshotWrite,
    crashAfterSnapshotFlush,
    crashDuringWalTruncate,
    crashCorruptWalTail,
    recover,
  }

  // Core Invariant:
  // Recovering from on-disk (ckptA, ckptB, wal) at ANY reachable state—before,
  // during, or after compaction or crash—ALWAYS yields the exact committed `oracleState`.
  val compactionPreservesCommitted: bool = and {
    recoverStateFromDisk(ckptA, ckptB, wal) == oracleState,
    not(crashed) implies (liveState == oracleState),
  }
}

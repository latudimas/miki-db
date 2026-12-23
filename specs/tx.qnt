// Miki DB — Atomic Transaction & Single-Writer Queue Specification (ADR-0003)
//
// Models a single-writer semaphore queue, buffered mutations, two-phase commit
// (WAL write+flush then atomic in-memory apply), rollback (discard buffer),
// concurrent reader snapshots, and crash recovery from the committed WAL.

module tx {
  type Mutation = {
    key: int,
    op: str,   // "PUT" | "DELETE"
    value: int
  }

  type CommittedTx = {
    txId: int,
    mutations: List[Mutation]
  }

  pure val KEYS: Set[int] = Set(1, 2, 3)
  pure val VALUES: Set[int] = Set(10, 20, 30)
  pure val OPS: Set[str] = Set("PUT", "DELETE")

  // Single-writer queue (Effect.Semaphore(1) waiters).
  var writerQueue: List[int]

  // Active writer holding the write lock (0 = none).
  var activeTx: int

  // Active transaction lifecycle phase: "IDLE" | "BUFFERING" | "WAL_FLUSHED"
  var phase: str

  // Uncommitted mutations buffered by `activeTx`.
  var writeBuffer: List[Mutation]

  // Committed transactions durably flushed to the WAL.
  var walCommitted: List[CommittedTx]

  // Live in-memory table state observed by readers.
  var memState: int -> int

  // Last snapshot observed by a concurrent reader.
  var lastReadSnapshot: int -> int

  // Ghost state: transaction IDs that were explicitly rolled back.
  var rolledBackTxs: Set[int]

  // Monotonic transaction ID generator.
  var nextTxId: int

  pure def removeKey(m: int -> int, k: int): int -> int =
    m.keys().exclude(Set(k)).mapBy(key => m.get(key))

  pure def applyMutation(state: int -> int, mut: Mutation): int -> int =
    if (mut.op == "PUT")
      state.put(mut.key, mut.value)
    else
      removeKey(state, mut.key)

  pure def applyMutations(state: int -> int, muts: List[Mutation]): int -> int =
    muts.foldl(state, (acc, mut) => applyMutation(acc, mut))

  pure def replayLog(log: List[CommittedTx]): int -> int =
    log.foldl(Map(), (acc, entry) => applyMutations(acc, entry.mutations))

  pure def queueContains(q: List[int], id: int): bool =
    q.indices().exists(i => q[i] == id)

  pure def logTxIds(log: List[CommittedTx]): Set[int] =
    log.foldl(Set(), (acc, entry) => acc.union(Set(entry.txId)))

  action init = all {
    writerQueue' = List(),
    activeTx' = 0,
    phase' = "IDLE",
    writeBuffer' = List(),
    walCommitted' = List(),
    memState' = Map(),
    lastReadSnapshot' = Map(),
    rolledBackTxs' = Set(),
    nextTxId' = 1,
  }

  // Enqueue a new writer onto the single-writer queue.
  action enqueueWriter = all {
    writerQueue.length() < 4,
    writerQueue' = writerQueue.append(nextTxId),
    activeTx' = activeTx,
    phase' = phase,
    writeBuffer' = writeBuffer,
    walCommitted' = walCommitted,
    memState' = memState,
    lastReadSnapshot' = lastReadSnapshot,
    rolledBackTxs' = rolledBackTxs,
    nextTxId' = nextTxId + 1,
  }

  // Acquire the single-writer lock for the head of the queue.
  action beginTx = all {
    activeTx == 0,
    phase == "IDLE",
    writerQueue.length() > 0,
    writerQueue' = writerQueue.slice(1, writerQueue.length()),
    activeTx' = writerQueue[0],
    phase' = "BUFFERING",
    writeBuffer' = List(),
    walCommitted' = walCommitted,
    memState' = memState,
    lastReadSnapshot' = lastReadSnapshot,
    rolledBackTxs' = rolledBackTxs,
    nextTxId' = nextTxId,
  }

  // Buffer a PUT or DELETE inside the active transaction without altering memState.
  action bufferWrite = all {
    activeTx > 0,
    phase == "BUFFERING",
    writeBuffer.length() < 4,
    nondet key = oneOf(KEYS)
    nondet op = oneOf(OPS)
    nondet value = oneOf(VALUES)
    val mut: Mutation = { key: key, op: op, value: value }
    all {
      writerQueue' = writerQueue,
      activeTx' = activeTx,
      phase' = "BUFFERING",
      writeBuffer' = writeBuffer.append(mut),
      walCommitted' = walCommitted,
      memState' = memState,
      lastReadSnapshot' = lastReadSnapshot,
      rolledBackTxs' = rolledBackTxs,
      nextTxId' = nextTxId,
    }
  }

  // COMMIT phase 1: write buffered mutations + COMMIT frame to WAL and flush.
  // Readers still observe the prior consistent snapshot until atomic memory apply.
  action commitFlushWal = all {
    activeTx > 0,
    phase == "BUFFERING",
    val entry: CommittedTx = { txId: activeTx, mutations: writeBuffer }
    all {
      writerQueue' = writerQueue,
      activeTx' = activeTx,
      phase' = "WAL_FLUSHED",
      writeBuffer' = writeBuffer,
      walCommitted' = walCommitted.append(entry),
      memState' = memState,
      lastReadSnapshot' = lastReadSnapshot,
      rolledBackTxs' = rolledBackTxs,
      nextTxId' = nextTxId,
    }
  }

  // COMMIT phase 2: atomically apply the flushed transaction to in-memory state
  // and release the single-writer lock.
  action commitApplyMemory = all {
    activeTx > 0,
    phase == "WAL_FLUSHED",
    writerQueue' = writerQueue,
    activeTx' = 0,
    phase' = "IDLE",
    writeBuffer' = List(),
    walCommitted' = walCommitted,
    memState' = applyMutations(memState, writeBuffer),
    lastReadSnapshot' = lastReadSnapshot,
    rolledBackTxs' = rolledBackTxs,
    nextTxId' = nextTxId,
  }

  // ROLLBACK: discard the uncommitted write buffer and release the write lock.
  action rollbackTx = all {
    activeTx > 0,
    phase == "BUFFERING",
    writerQueue' = writerQueue,
    activeTx' = 0,
    phase' = "IDLE",
    writeBuffer' = List(),
    walCommitted' = walCommitted,
    memState' = memState,
    lastReadSnapshot' = lastReadSnapshot,
    rolledBackTxs' = rolledBackTxs.union(Set(activeTx)),
    nextTxId' = nextTxId,
  }

  // Concurrent reader takes a snapshot of the live in-memory database.
  action readerSnapshot = all {
    writerQueue' = writerQueue,
    activeTx' = activeTx,
    phase' = phase,
    writeBuffer' = writeBuffer,
    walCommitted' = walCommitted,
    memState' = memState,
    lastReadSnapshot' = memState,
    rolledBackTxs' = rolledBackTxs,
    nextTxId' = nextTxId,
  }

  // Crash at any point (IDLE, BUFFERING, or WAL_FLUSHED) and recover strictly
  // from the durable committed WAL.
  action crashAndRecover = all {
    val newlyRolledBack =
      if (activeTx > 0 and phase == "BUFFERING")
        rolledBackTxs.union(Set(activeTx))
      else
        rolledBackTxs
    val recoveredState = replayLog(walCommitted)
    all {
      writerQueue' = List(),
      activeTx' = 0,
      phase' = "IDLE",
      writeBuffer' = List(),
      walCommitted' = walCommitted,
      memState' = recoveredState,
      lastReadSnapshot' = recoveredState,
      rolledBackTxs' = newlyRolledBack,
      nextTxId' = nextTxId,
    }
  }

  action step = any {
    enqueueWriter,
    beginTx,
    bufferWrite,
    commitFlushWal,
    commitApplyMemory,
    rollbackTx,
    readerSnapshot,
    crashAndRecover,
  }

  // Core Invariant:
  // 1. Single-writer discipline: at most one active writer; idle state has empty buffer.
  // 2. Atomic visibility: memState NEVER exposes partial uncommitted writes—it is
  //    always equal to the replay of the entire committed WAL (or the prefix
  //    immediately before an in-flight WAL_FLUSHED apply).
  // 3. Every reader snapshot matches an exact prefix of committed transactions.
  // 4. Rolled-back transactions never appear in the committed WAL.
  val atomicVisibility: bool = {
    val n = walCommitted.length()
    val expectedMemState =
      if (phase == "WAL_FLUSHED")
        replayLog(walCommitted.slice(0, n - 1))
      else
        replayLog(walCommitted)
    val validSnapshotPrefixes =
      0.to(n).exists(k => lastReadSnapshot == replayLog(walCommitted.slice(0, k)))
    and {
      (activeTx == 0) implies (phase == "IDLE" and writeBuffer.length() == 0),
      (activeTx > 0) implies (phase != "IDLE" and not(queueContains(writerQueue, activeTx))),
      (phase == "WAL_FLUSHED") implies (n > 0 and walCommitted[n - 1].txId == activeTx),
      memState == expectedMemState,
      validSnapshotPrefixes,
      rolledBackTxs.intersect(logTxIds(walCommitted)).size() == 0,
    }
  }
}

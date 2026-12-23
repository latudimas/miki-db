// Miki DB — WAL Crash Recovery & Tail Truncation Formal Specification (ADR-0002)
//
// Models append-only binary WAL frames, explicit flush durability, power-loss
// partial/corrupted tail frames, CRC32 validation, and deterministic tail
// truncation on startup replay.

module wal {
  type Frame = {
    seq: int,
    txId: int,
    op: str,
    payload: int,
    crcValid: bool,
    complete: bool
  }

  pure val OPS: Set[str] = Set("INSERT", "UPDATE", "DELETE", "COMMIT", "SCHEMA")
  pure val PAYLOADS: Set[int] = Set(1, 2, 3)

  // Durable storage bytes represented as an append-only sequence of frames.
  var disk: List[Frame]

  // Unflushed frames buffered in memory / OS cache awaiting flush().
  var pending: List[Frame]

  // Ghost state: prefix of frames acknowledged as durable by flush() or
  // recovered as valid after a crash. Must ALWAYS remain an exact prefix of
  // the valid prefix of `disk`.
  var durablePrefix: List[Frame]

  // Ghost state: set of transaction IDs whose COMMIT frame was acknowledged
  // by flush().
  var committedTxs: Set[int]

  // Last successfully replayed valid prefix (updated on recover).
  var replayed: List[Frame]

  // Whether the engine is currently crashed and awaiting recovery replay.
  var crashed: bool

  // Monotonic counters for frame sequence numbers and transaction IDs.
  var nextSeq: int
  var nextTxId: int

  pure def isValidFrame(f: Frame): bool =
    f.complete and f.crcValid

  // Length of the longest contiguous prefix of valid (complete & CRC-valid) frames.
  pure def validPrefixLen(frames: List[Frame]): int =
    frames.foldl(
      { len: 0, stopped: false },
      (acc, f) =>
        if (acc.stopped)
          acc
        else if (isValidFrame(f))
          { len: acc.len + 1, stopped: false }
        else
          { len: acc.len, stopped: true }
    ).len

  pure def validPrefix(frames: List[Frame]): List[Frame] =
    frames.slice(0, validPrefixLen(frames))

  pure def isPrefix(prefix: List[Frame], full: List[Frame]): bool =
    prefix.length() <= full.length() and
    prefix.indices().forall(i => prefix[i] == full[i])

  pure def txIdsCommittedIn(frames: List[Frame]): Set[int] =
    frames.foldl(
      Set(),
      (acc, f) =>
        if (f.op == "COMMIT") acc.union(Set(f.txId)) else acc
    )

  action init = all {
    disk' = List(),
    pending' = List(),
    durablePrefix' = List(),
    committedTxs' = Set(),
    replayed' = List(),
    crashed' = false,
    nextSeq' = 1,
    nextTxId' = 1,
  }

  // Append a well-formed frame into the unflushed pending buffer.
  action appendFrame = all {
    not(crashed),
    pending.length() < 4,
    nondet op = oneOf(OPS)
    nondet payload = oneOf(PAYLOADS)
    val frame: Frame = {
      seq: nextSeq,
      txId: nextTxId,
      op: op,
      payload: payload,
      crcValid: true,
      complete: true,
    }
    all {
      disk' = disk,
      pending' = pending.append(frame),
      durablePrefix' = durablePrefix,
      committedTxs' = committedTxs,
      replayed' = replayed,
      crashed' = false,
      nextSeq' = nextSeq + 1,
      nextTxId' = if (op == "COMMIT") nextTxId + 1 else nextTxId,
    }
  }

  // Atomically flush all pending frames to durable OPFS storage.
  action flush = all {
    not(crashed),
    pending.length() > 0,
    val newDisk = disk.concat(pending)
    val newlyCommitted = txIdsCommittedIn(pending)
    all {
      disk' = newDisk,
      pending' = List(),
      durablePrefix' = newDisk,
      committedTxs' = committedTxs.union(newlyCommitted),
      replayed' = replayed,
      crashed' = false,
      nextSeq' = nextSeq,
      nextTxId' = nextTxId,
    }
  }

  // Clean power loss: unflushed pending frames vanish, already-flushed disk remains intact.
  action crashClean = all {
    not(crashed),
    disk' = disk,
    pending' = List(),
    durablePrefix' = durablePrefix,
    committedTxs' = committedTxs,
    replayed' = replayed,
    crashed' = true,
    nextSeq' = nextSeq,
    nextTxId' = nextTxId,
  }

  // Power loss mid-flush: a prefix of pending frames lands cleanly on disk,
  // followed by either a partial (truncated) frame or a CRC32-corrupted frame.
  action crashPartialWrite = all {
    not(crashed),
    pending.length() > 0,
    nondet k = oneOf(pending.indices())
    nondet corruptCrc = oneOf(Set(true, false))
    val intactHead = pending.slice(0, k)
    val victim = pending[k]
    val damagedTail: Frame =
      if (corruptCrc)
        { ...victim, crcValid: false }
      else
        { ...victim, complete: false }
    all {
      disk' = disk.concat(intactHead).append(damagedTail),
      pending' = List(),
      durablePrefix' = durablePrefix,
      committedTxs' = committedTxs,
      replayed' = replayed,
      crashed' = true,
      nextSeq' = nextSeq,
      nextTxId' = nextTxId,
    }
  }

  // Torn tail garbage: bytes after the valid prefix are corrupted or partial.
  action crashTrailingGarbage = all {
    not(crashed),
    nondet payload = oneOf(PAYLOADS)
    nondet corruptCrc = oneOf(Set(true, false))
    val badFrame: Frame = {
      seq: nextSeq,
      txId: nextTxId,
      op: "INSERT",
      payload: payload,
      crcValid: not(corruptCrc),
      complete: corruptCrc,
    }
    all {
      disk' = disk.append(badFrame),
      pending' = List(),
      durablePrefix' = durablePrefix,
      committedTxs' = committedTxs,
      replayed' = replayed,
      crashed' = true,
      nextSeq' = nextSeq + 1,
      nextTxId' = nextTxId,
    }
  }

  // Startup crash recovery: validate frames sequentially via magic/length/CRC32,
  // truncate the corrupted or partial tail, and replay the valid prefix.
  action recover = all {
    crashed,
    val recovered = validPrefix(disk)
    all {
      disk' = recovered,
      pending' = List(),
      durablePrefix' = recovered,
      committedTxs' = committedTxs.union(txIdsCommittedIn(recovered)),
      replayed' = recovered,
      crashed' = false,
      nextSeq' = nextSeq,
      nextTxId' = nextTxId,
    }
  }

  action step = any {
    appendFrame,
    flush,
    crashClean,
    crashPartialWrite,
    crashTrailingGarbage,
    recover,
  }

  // Core Invariant:
  // 1. Every previously flushed/durable frame is preserved unmodified at its
  //    exact position in the valid prefix of `disk`.
  // 2. Every committed transaction's COMMIT frame remains in the valid prefix.
  // 3. While running normally (not crashed), `disk` contains no corrupt or
  //    partial frames (tail truncation always succeeded on recovery).
  // 4. Every frame in the valid prefix is complete, CRC-valid, and has strictly
  //    increasing sequence numbers.
  val validPrefixPreserved: bool = {
    val vp = validPrefix(disk)
    and {
      isPrefix(durablePrefix, vp),
      committedTxs.subseteq(txIdsCommittedIn(vp)),
      not(crashed) implies (disk == vp),
      vp.indices().forall(i => isValidFrame(vp[i])),
      vp.indices().forall(i => (i == 0) or (vp[i - 1].seq < vp[i].seq)),
    }
  }
}

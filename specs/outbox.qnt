// Miki DB — Transactional Outbox & Tombstone Soft-Delete Specification
//
// Models atomic capture of syncable mutations into `_outbox` inside the same
// user transaction, tombstone soft-deletes for Cloudflare D1 sync, rollback and
// crash atomicity, and outbox acknowledgment after remote delivery.

module outbox {
  type Row = {
    value: int,
    deleted: bool,
    version: int
  }

  type Mutation = {
    txId: int,
    key: int,
    op: str,        // "UPSERT" | "DELETE"
    value: int,
    syncable: bool
  }

  type OutboxRecord = {
    seq: int,
    txId: int,
    key: int,
    op: str,        // "UPSERT" | "DELETE"
    value: int,
    tombstone: bool,
    acked: bool
  }

  pure val KEYS: Set[int] = Set(1, 2, 3)
  pure val VALUES: Set[int] = Set(100, 200, 300)

  // Live committed table state (uses tombstone `deleted = true` for soft-deletes).
  var db: int -> Row

  // Committed `_outbox` table persisted atomically with user mutations.
  var outboxTable: List[OutboxRecord]

  // Active transaction state (0 = no active transaction).
  var activeTx: int
  var pendingOps: List[Mutation]
  var pendingOutbox: List[OutboxRecord]

  // Ghost state: exact history of all committed syncable mutations.
  var committedSyncableOps: List[Mutation]

  // Ghost state: exact history of all committed mutations (syncable + local-only).
  var committedAllOps: List[Mutation]

  // Ghost state: transaction IDs that rolled back or crashed before commit.
  var abortedTxs: Set[int]

  // Monotonic generators for transaction IDs and outbox sequence numbers.
  var nextTxId: int
  var nextOutboxSeq: int

  pure def applyOp(table: int -> Row, mut: Mutation): int -> Row = {
    val prevVersion = if (table.keys().contains(mut.key)) table.get(mut.key).version else 0
    val prevValue = if (table.keys().contains(mut.key)) table.get(mut.key).value else 0
    if (mut.op == "UPSERT")
      table.put(mut.key, { value: mut.value, deleted: false, version: prevVersion + 1 })
    else
      // Soft-delete preserves a tombstone row with incremented version for D1 sync.
      table.put(mut.key, { value: prevValue, deleted: true, version: prevVersion + 1 })
  }

  pure def applyOps(table: int -> Row, ops: List[Mutation]): int -> Row =
    ops.foldl(table, (acc, mut) => applyOp(acc, mut))

  pure def outboxTxIds(records: List[OutboxRecord]): Set[int] =
    records.foldl(Set(), (acc, r) => acc.union(Set(r.txId)))

  action init = all {
    db' = Map(),
    outboxTable' = List(),
    activeTx' = 0,
    pendingOps' = List(),
    pendingOutbox' = List(),
    committedSyncableOps' = List(),
    committedAllOps' = List(),
    abortedTxs' = Set(),
    nextTxId' = 1,
    nextOutboxSeq' = 1,
  }

  // Start a new user transaction.
  action beginTx = all {
    activeTx == 0,
    db' = db,
    outboxTable' = outboxTable,
    activeTx' = nextTxId,
    pendingOps' = List(),
    pendingOutbox' = List(),
    committedSyncableOps' = committedSyncableOps,
    committedAllOps' = committedAllOps,
    abortedTxs' = abortedTxs,
    nextTxId' = nextTxId + 1,
    nextOutboxSeq' = nextOutboxSeq,
  }

  // Buffer an UPSERT (INSERT/UPDATE) inside the active transaction.
  // If syncable, also buffer a matching `_outbox` record in the same transaction.
  action bufferUpsert = all {
    activeTx > 0,
    pendingOps.length() < 4,
    nondet key = oneOf(KEYS)
    nondet value = oneOf(VALUES)
    nondet syncable = oneOf(Set(true, false))
    val mut: Mutation = {
      txId: activeTx,
      key: key,
      op: "UPSERT",
      value: value,
      syncable: syncable,
    }
    val nextSeqForTx = nextOutboxSeq + pendingOutbox.length()
    val rec: OutboxRecord = {
      seq: nextSeqForTx,
      txId: activeTx,
      key: key,
      op: "UPSERT",
      value: value,
      tombstone: false,
      acked: false,
    }
    all {
      db' = db,
      outboxTable' = outboxTable,
      activeTx' = activeTx,
      pendingOps' = pendingOps.append(mut),
      pendingOutbox' = if (syncable) pendingOutbox.append(rec) else pendingOutbox,
      committedSyncableOps' = committedSyncableOps,
      committedAllOps' = committedAllOps,
      abortedTxs' = abortedTxs,
      nextTxId' = nextTxId,
      nextOutboxSeq' = nextOutboxSeq,
    }
  }

  // Buffer a tombstone soft-DELETE for an existing (or pending) row.
  // If syncable, also buffer a matching tombstone `_outbox` record.
  action bufferSoftDelete = all {
    activeTx > 0,
    pendingOps.length() < 4,
    val effectiveTable = applyOps(db, pendingOps)
    val liveKeys = effectiveTable.keys().filter(k => not(effectiveTable.get(k).deleted))
    all {
      liveKeys.size() > 0,
      nondet key = oneOf(liveKeys)
      nondet syncable = oneOf(Set(true, false))
      val existingVal = effectiveTable.get(key).value
      val mut: Mutation = {
        txId: activeTx,
        key: key,
        op: "DELETE",
        value: existingVal,
        syncable: syncable,
      }
      val nextSeqForTx = nextOutboxSeq + pendingOutbox.length()
      val rec: OutboxRecord = {
        seq: nextSeqForTx,
        txId: activeTx,
        key: key,
        op: "DELETE",
        value: existingVal,
        tombstone: true,
        acked: false,
      }
      all {
        db' = db,
        outboxTable' = outboxTable,
        activeTx' = activeTx,
        pendingOps' = pendingOps.append(mut),
        pendingOutbox' = if (syncable) pendingOutbox.append(rec) else pendingOutbox,
        committedSyncableOps' = committedSyncableOps,
        committedAllOps' = committedAllOps,
        abortedTxs' = abortedTxs,
        nextTxId' = nextTxId,
        nextOutboxSeq' = nextOutboxSeq,
      }
    }
  }

  // Atomically commit both user mutations and their `_outbox` records together.
  action commitTx = all {
    activeTx > 0,
    val syncableBatch = pendingOps.select(m => m.syncable)
    all {
      db' = applyOps(db, pendingOps),
      outboxTable' = outboxTable.concat(pendingOutbox),
      activeTx' = 0,
      pendingOps' = List(),
      pendingOutbox' = List(),
      committedSyncableOps' = committedSyncableOps.concat(syncableBatch),
      committedAllOps' = committedAllOps.concat(pendingOps),
      abortedTxs' = abortedTxs,
      nextTxId' = nextTxId,
      nextOutboxSeq' = nextOutboxSeq + pendingOutbox.length(),
    }
  }

  // Roll back (or crash mid-transaction): discard both user mutations and pending outbox records.
  action abortTx = all {
    activeTx > 0,
    db' = db,
    outboxTable' = outboxTable,
    activeTx' = 0,
    pendingOps' = List(),
    pendingOutbox' = List(),
    committedSyncableOps' = committedSyncableOps,
    committedAllOps' = committedAllOps,
    abortedTxs' = abortedTxs.union(Set(activeTx)),
    nextTxId' = nextTxId,
    nextOutboxSeq' = nextOutboxSeq,
  }

  // Mark an unacknowledged outbox record as synced/acknowledged by Cloudflare D1.
  action ackOutbox = all {
    val unackedIndices = outboxTable.indices().filter(i => not(outboxTable[i].acked))
    all {
      unackedIndices.size() > 0,
      nondet idx = oneOf(unackedIndices)
      val updated = outboxTable.replaceAt(idx, { ...outboxTable[idx], acked: true })
      all {
        db' = db,
        outboxTable' = updated,
        activeTx' = activeTx,
        pendingOps' = pendingOps,
        pendingOutbox' = pendingOutbox,
        committedSyncableOps' = committedSyncableOps,
        committedAllOps' = committedAllOps,
        abortedTxs' = abortedTxs,
        nextTxId' = nextTxId,
        nextOutboxSeq' = nextOutboxSeq,
      }
    }
  }

  action step = any {
    beginTx,
    bufferUpsert,
    bufferSoftDelete,
    commitTx,
    abortTx,
    ackOutbox,
  }

  // Core Invariant:
  // 1. Exact 1-to-1 correspondence between committed syncable mutations and
  //    `_outbox` records (same order, txId, key, op, value, and tombstone flag).
  // 2. Outbox sequence numbers are strictly monotonic (unique per record).
  // 3. No aborted or uncommitted active transaction ever leaks into `_outbox`.
  // 4. Committed table state matches exact replay of committed ops, preserving
  //    tombstone soft-deletes.
  val outboxMatchesCommitted: bool = {
    val outboxTxs = outboxTxIds(outboxTable)
    and {
      outboxTable.length() == committedSyncableOps.length(),
      outboxTable.indices().forall(i => {
        val rec = outboxTable[i]
        val mut = committedSyncableOps[i]
        and {
          rec.txId == mut.txId,
          rec.key == mut.key,
          rec.op == mut.op,
          rec.value == mut.value,
          rec.tombstone == (mut.op == "DELETE"),
        }
      }),
      outboxTable.indices().forall(i =>
        (i == 0) or (outboxTable[i - 1].seq < outboxTable[i].seq)
      ),
      abortedTxs.intersect(outboxTxs).size() == 0,
      (activeTx > 0) implies not(outboxTxs.contains(activeTx)),
      db == applyOps(Map(), committedAllOps),
    }
  }
}

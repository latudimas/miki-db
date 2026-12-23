// Miki DB — In-Memory B+Tree Index Formal Specification (ADR-0006)
//
// Models an order-3 (2-3) B+Tree with linked leaf nodes (`nextLeaf`), leaf and
// internal splits on insert, sibling borrow/merge and root collapse on delete,
// and forward range scans over the linked leaf chain.
// Verifies structural balance, sortedness, leaf-chain integrity, and exact
// equivalence of B+Tree range scans against a linear set oracle.

module btree {
  type Node = {
    isLeaf: bool,
    keys: List[int],
    children: List[int],
    nextLeaf: int
  }

  type SplitResult = {
    nodes: int -> Node,
    nextId: int,
    didSplit: bool,
    promotedKey: int,
    rightId: int
  }

  type DeleteResult = {
    nodes: int -> Node,
    found: bool
  }

  pure val MAX_KEYS: int = 2
  pure val MIN_KEYS: int = 1
  pure val KEY_DOMAIN: Set[int] = 1.to(10)

  var nodes: int -> Node
  var rootId: int
  var nextId: int
  var oracle: Set[int]
  var lastRangeLo: int
  var lastRangeHi: int
  var lastRangeResult: List[int]

  pure def listInsertAt(xs: List[int], idx: int, v: int): List[int] =
    xs.slice(0, idx).append(v).concat(xs.slice(idx, xs.length()))

  pure def listRemoveAt(xs: List[int], idx: int): List[int] =
    xs.slice(0, idx).concat(xs.slice(idx + 1, xs.length()))

  pure def listContains(xs: List[int], v: int): bool =
    xs.indices().exists(i => xs[i] == v)

  pure def findInsertPos(ks: List[int], k: int): int =
    ks.foldl(0, (acc, x) => if (x < k) acc + 1 else acc)

  // Child index for routing search/insert in an internal node:
  // keys[i] is the smallest key in children[i + 1].
  pure def findChildIdx(ks: List[int], k: int): int =
    ks.foldl(0, (acc, x) => if (k >= x) acc + 1 else acc)

  pure def findKeyIdx(ks: List[int], k: int): int =
    ks.indices().fold(
      -1,
      (acc, i) => if (ks[i] == k) i else acc
    )

  pure def removeNode(m: int -> Node, id: int): int -> Node =
    m.keys().exclude(Set(id)).mapBy(k => m.get(k))

  // Leaf-level insert with optional split.
  pure def insertIntoLeaf(
    pool: int -> Node,
    nId: int,
    nid: int,
    k: int
  ): SplitResult = {
    val leaf = pool.get(nid)
    if (listContains(leaf.keys, k))
      { nodes: pool, nextId: nId, didSplit: false, promotedKey: 0, rightId: 0 }
    else {
      val pos = findInsertPos(leaf.keys, k)
      val updatedKeys = listInsertAt(leaf.keys, pos, k)
      if (updatedKeys.length() <= MAX_KEYS) {
        val updatedLeaf = { ...leaf, keys: updatedKeys }
        {
          nodes: pool.put(nid, updatedLeaf),
          nextId: nId,
          didSplit: false,
          promotedKey: 0,
          rightId: 0
        }
      } else {
        val mid = updatedKeys.length() / 2
        val leftKeys = updatedKeys.slice(0, mid)
        val rightKeys = updatedKeys.slice(mid, updatedKeys.length())
        val newRightId = nId
        val newRight: Node = {
          isLeaf: true,
          keys: rightKeys,
          children: List(),
          nextLeaf: leaf.nextLeaf
        }
        val newLeft: Node = {
          isLeaf: true,
          keys: leftKeys,
          children: List(),
          nextLeaf: newRightId
        }
        {
          nodes: pool.put(nid, newLeft).put(newRightId, newRight),
          nextId: nId + 1,
          didSplit: true,
          promotedKey: rightKeys[0],
          rightId: newRightId
        }
      }
    }
  }

  // Handle a child split inside an internal node, splitting this internal node if needed.
  pure def absorbChildSplit(
    pool: int -> Node,
    nId: int,
    nid: int,
    childIdx: int,
    promotedKey: int,
    rightChildId: int
  ): SplitResult = {
    val node = pool.get(nid)
    val newKeys = listInsertAt(node.keys, childIdx, promotedKey)
    val newChildren = listInsertAt(node.children, childIdx + 1, rightChildId)
    if (newKeys.length() <= MAX_KEYS) {
      {
        nodes: pool.put(nid, { ...node, keys: newKeys, children: newChildren }),
        nextId: nId,
        didSplit: false,
        promotedKey: 0,
        rightId: 0
      }
    } else {
      val mid = newKeys.length() / 2
      val upKey = newKeys[mid]
      val leftKeys = newKeys.slice(0, mid)
      val rightKeys = newKeys.slice(mid + 1, newKeys.length())
      val leftChildren = newChildren.slice(0, mid + 1)
      val rightChildren = newChildren.slice(mid + 1, newChildren.length())
      val newRightId = nId
      val newRight: Node = {
        isLeaf: false,
        keys: rightKeys,
        children: rightChildren,
        nextLeaf: 0
      }
      val newLeft: Node = {
        isLeaf: false,
        keys: leftKeys,
        children: leftChildren,
        nextLeaf: 0
      }
      {
        nodes: pool.put(nid, newLeft).put(newRightId, newRight),
        nextId: nId + 1,
        didSplit: true,
        promotedKey: upKey,
        rightId: newRightId
      }
    }
  }

  // Bounded-depth insert helpers (supports trees up to height 4, capacity > 27 keys).
  pure def insertAtLevel1(pool: int -> Node, nId: int, nid: int, k: int): SplitResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      insertIntoLeaf(pool, nId, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = insertIntoLeaf(pool, nId, node.children[cIdx], k)
      if (res.didSplit)
        absorbChildSplit(res.nodes, res.nextId, nid, cIdx, res.promotedKey, res.rightId)
      else
        res
    }
  }

  pure def insertAtLevel2(pool: int -> Node, nId: int, nid: int, k: int): SplitResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      insertIntoLeaf(pool, nId, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = insertAtLevel1(pool, nId, node.children[cIdx], k)
      if (res.didSplit)
        absorbChildSplit(res.nodes, res.nextId, nid, cIdx, res.promotedKey, res.rightId)
      else
        res
    }
  }

  pure def insertAtLevel3(pool: int -> Node, nId: int, nid: int, k: int): SplitResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      insertIntoLeaf(pool, nId, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = insertAtLevel2(pool, nId, node.children[cIdx], k)
      if (res.didSplit)
        absorbChildSplit(res.nodes, res.nextId, nid, cIdx, res.promotedKey, res.rightId)
      else
        res
    }
  }

  // Rebalance child `cIdx` of internal node `parentId` after a deletion caused underflow.
  pure def rebalanceChild(pool: int -> Node, parentId: int, cIdx: int): int -> Node = {
    val parent = pool.get(parentId)
    val childId = parent.children[cIdx]
    val child = pool.get(childId)
    if (child.keys.length() >= MIN_KEYS)
      pool
    else if (cIdx > 0 and pool.get(parent.children[cIdx - 1]).keys.length() > MIN_KEYS) {
      // Borrow from left sibling.
      val leftId = parent.children[cIdx - 1]
      val left = pool.get(leftId)
      if (child.isLeaf) {
        val borrowedKey = left.keys[left.keys.length() - 1]
        val newLeft = { ...left, keys: left.keys.slice(0, left.keys.length() - 1) }
        val newChild = { ...child, keys: listInsertAt(child.keys, 0, borrowedKey) }
        val newParent = { ...parent, keys: parent.keys.replaceAt(cIdx - 1, borrowedKey) }
        pool.put(leftId, newLeft).put(childId, newChild).put(parentId, newParent)
      } else {
        val sepKey = parent.keys[cIdx - 1]
        val movedUpKey = left.keys[left.keys.length() - 1]
        val movedChild = left.children[left.children.length() - 1]
        val newLeft = {
          ...left,
          keys: left.keys.slice(0, left.keys.length() - 1),
          children: left.children.slice(0, left.children.length() - 1)
        }
        val newChild = {
          ...child,
          keys: listInsertAt(child.keys, 0, sepKey),
          children: listInsertAt(child.children, 0, movedChild)
        }
        val newParent = { ...parent, keys: parent.keys.replaceAt(cIdx - 1, movedUpKey) }
        pool.put(leftId, newLeft).put(childId, newChild).put(parentId, newParent)
      }
    } else if (cIdx < parent.children.length() - 1 and pool.get(parent.children[cIdx + 1]).keys.length() > MIN_KEYS) {
      // Borrow from right sibling.
      val rightId = parent.children[cIdx + 1]
      val right = pool.get(rightId)
      if (child.isLeaf) {
        val borrowedKey = right.keys[0]
        val newRight = { ...right, keys: right.keys.slice(1, right.keys.length()) }
        val newChild = { ...child, keys: child.keys.append(borrowedKey) }
        val newParent = { ...parent, keys: parent.keys.replaceAt(cIdx, newRight.keys[0]) }
        pool.put(rightId, newRight).put(childId, newChild).put(parentId, newParent)
      } else {
        val sepKey = parent.keys[cIdx]
        val movedUpKey = right.keys[0]
        val movedChild = right.children[0]
        val newRight = {
          ...right,
          keys: right.keys.slice(1, right.keys.length()),
          children: right.children.slice(1, right.children.length())
        }
        val newChild = {
          ...child,
          keys: child.keys.append(sepKey),
          children: child.children.append(movedChild)
        }
        val newParent = { ...parent, keys: parent.keys.replaceAt(cIdx, movedUpKey) }
        pool.put(rightId, newRight).put(childId, newChild).put(parentId, newParent)
      }
    } else if (cIdx > 0) {
      // Merge child into left sibling.
      val leftId = parent.children[cIdx - 1]
      val left = pool.get(leftId)
      val merged =
        if (child.isLeaf)
          {
            isLeaf: true,
            keys: left.keys.concat(child.keys),
            children: List(),
            nextLeaf: child.nextLeaf
          }
        else
          {
            isLeaf: false,
            keys: left.keys.append(parent.keys[cIdx - 1]).concat(child.keys),
            children: left.children.concat(child.children),
            nextLeaf: 0
          }
      val newParent = {
        ...parent,
        keys: listRemoveAt(parent.keys, cIdx - 1),
        children: listRemoveAt(parent.children, cIdx)
      }
      removeNode(pool.put(leftId, merged).put(parentId, newParent), childId)
    } else {
      // Merge right sibling into child.
      val rightId = parent.children[cIdx + 1]
      val right = pool.get(rightId)
      val merged =
        if (child.isLeaf)
          {
            isLeaf: true,
            keys: child.keys.concat(right.keys),
            children: List(),
            nextLeaf: right.nextLeaf
          }
        else
          {
            isLeaf: false,
            keys: child.keys.append(parent.keys[cIdx]).concat(right.keys),
            children: child.children.concat(right.children),
            nextLeaf: 0
          }
      val newParent = {
        ...parent,
        keys: listRemoveAt(parent.keys, cIdx),
        children: listRemoveAt(parent.children, cIdx + 1)
      }
      removeNode(pool.put(childId, merged).put(parentId, newParent), rightId)
    }
  }

  pure def deleteFromLeaf(pool: int -> Node, nid: int, k: int): DeleteResult = {
    val leaf = pool.get(nid)
    val idx = findKeyIdx(leaf.keys, k)
    if (idx == -1)
      { nodes: pool, found: false }
    else
      { nodes: pool.put(nid, { ...leaf, keys: listRemoveAt(leaf.keys, idx) }), found: true }
  }

  pure def deleteAtLevel1(pool: int -> Node, nid: int, k: int): DeleteResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      deleteFromLeaf(pool, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = deleteFromLeaf(pool, node.children[cIdx], k)
      if (not(res.found))
        res
      else
        { nodes: rebalanceChild(res.nodes, nid, cIdx), found: true }
    }
  }

  pure def deleteAtLevel2(pool: int -> Node, nid: int, k: int): DeleteResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      deleteFromLeaf(pool, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = deleteAtLevel1(pool, node.children[cIdx], k)
      if (not(res.found))
        res
      else
        { nodes: rebalanceChild(res.nodes, nid, cIdx), found: true }
    }
  }

  pure def deleteAtLevel3(pool: int -> Node, nid: int, k: int): DeleteResult = {
    val node = pool.get(nid)
    if (node.isLeaf)
      deleteFromLeaf(pool, nid, k)
    else {
      val cIdx = findChildIdx(node.keys, k)
      val res = deleteAtLevel2(pool, node.children[cIdx], k)
      if (not(res.found))
        res
      else
        { nodes: rebalanceChild(res.nodes, nid, cIdx), found: true }
    }
  }

  // Locate leftmost leaf or the leaf where key `target` would reside.
  pure def descendToLeaf(pool: int -> Node, startId: int, target: int): int =
    range(0, 4).foldl(
      startId,
      (curr, _step) => {
        val node = pool.get(curr)
        if (node.isLeaf) curr else node.children[findChildIdx(node.keys, target)]
      }
    )

  pure def leftmostLeaf(pool: int -> Node, startId: int): int =
    range(0, 4).foldl(
      startId,
      (curr, _step) => {
        val node = pool.get(curr)
        if (node.isLeaf) curr else node.children[0]
      }
    )

  // Collect all keys by following `nextLeaf` pointers from leftmost leaf.
  pure def collectLeafChainKeys(pool: int -> Node, startRoot: int): List[int] = {
    val firstLeaf = leftmostLeaf(pool, startRoot)
    range(0, 16).foldl(
      { curr: firstLeaf, acc: List() },
      (st, _step) =>
        if (st.curr == 0)
          st
        else {
          val leaf = pool.get(st.curr)
          { curr: leaf.nextLeaf, acc: st.acc.concat(leaf.keys) }
        }
    ).acc
  }

  // Range scan [lo, hi] starting at descendToLeaf(lo) and walking nextLeaf pointers.
  pure def btreeRangeScan(pool: int -> Node, startRoot: int, lo: int, hi: int): List[int] = {
    val startLeaf = descendToLeaf(pool, startRoot, lo)
    range(0, 16).foldl(
      { curr: startLeaf, done: false, acc: List() },
      (st, _step) =>
        if (st.done or st.curr == 0)
          st
        else {
          val leaf = pool.get(st.curr)
          val matching = leaf.keys.select(k => k >= lo and k <= hi)
          val passedHi = leaf.keys.indices().exists(i => leaf.keys[i] > hi)
          {
            curr: leaf.nextLeaf,
            done: passedHi,
            acc: st.acc.concat(matching)
          }
        }
    ).acc
  }

  pure def oracleRangeScan(s: Set[int], lo: int, hi: int): List[int] =
    range(lo, hi + 1).select(k => s.contains(k))

  pure def isStrictlySorted(xs: List[int]): bool =
    xs.indices().forall(i => (i == 0) or (xs[i - 1] < xs[i]))

  pure def listToSet(xs: List[int]): Set[int] =
    xs.foldl(Set(), (acc, x) => acc.union(Set(x)))

  pure def subtreeLeafDepths(pool: int -> Node, nid: int, depth: int): Set[int] = {
    val n0 = pool.get(nid)
    if (n0.isLeaf) Set(depth)
    else n0.children.foldl(Set(), (acc1, c1) => {
      val n1 = pool.get(c1)
      if (n1.isLeaf) acc1.union(Set(depth + 1))
      else n1.children.foldl(acc1, (acc2, c2) => {
        val n2 = pool.get(c2)
        if (n2.isLeaf) acc2.union(Set(depth + 2))
        else n2.children.foldl(acc2, (acc3, c3) => {
          val n3 = pool.get(c3)
          if (n3.isLeaf) acc3.union(Set(depth + 3))
          else acc3.union(Set(depth + 4))
        })
      })
    })
  }

  action init = all {
    nodes' = Map(1 -> { isLeaf: true, keys: List(), children: List(), nextLeaf: 0 }),
    rootId' = 1,
    nextId' = 2,
    oracle' = Set(),
    lastRangeLo' = 1,
    lastRangeHi' = 10,
    lastRangeResult' = List(),
  }

  action insertKey = all {
    nondet k = oneOf(KEY_DOMAIN)
    val res = insertAtLevel3(nodes, nextId, rootId, k)
    if (res.didSplit) {
      val newRootId = res.nextId
      val newRoot: Node = {
        isLeaf: false,
        keys: [res.promotedKey],
        children: [rootId, res.rightId],
        nextLeaf: 0
      }
      all {
        nodes' = res.nodes.put(newRootId, newRoot),
        rootId' = newRootId,
        nextId' = res.nextId + 1,
        oracle' = oracle.union(Set(k)),
        lastRangeLo' = lastRangeLo,
        lastRangeHi' = lastRangeHi,
        lastRangeResult' = lastRangeResult,
      }
    } else {
      all {
        nodes' = res.nodes,
        rootId' = rootId,
        nextId' = res.nextId,
        oracle' = oracle.union(Set(k)),
        lastRangeLo' = lastRangeLo,
        lastRangeHi' = lastRangeHi,
        lastRangeResult' = lastRangeResult,
      }
    }
  }

  action deleteKey = all {
    oracle.size() > 0,
    nondet k = oneOf(oracle)
    val res = deleteAtLevel3(nodes, rootId, k)
    val rootAfter = res.nodes.get(rootId)
    if (not(rootAfter.isLeaf) and rootAfter.keys.length() == 0) {
      val newRootId = rootAfter.children[0]
      all {
        nodes' = removeNode(res.nodes, rootId),
        rootId' = newRootId,
        nextId' = nextId,
        oracle' = oracle.exclude(Set(k)),
        lastRangeLo' = lastRangeLo,
        lastRangeHi' = lastRangeHi,
        lastRangeResult' = lastRangeResult,
      }
    } else {
      all {
        nodes' = res.nodes,
        rootId' = rootId,
        nextId' = nextId,
        oracle' = oracle.exclude(Set(k)),
        lastRangeLo' = lastRangeLo,
        lastRangeHi' = lastRangeHi,
        lastRangeResult' = lastRangeResult,
      }
    }
  }

  action runRangeQuery = {
    nondet lo = oneOf(KEY_DOMAIN)
    nondet hi = oneOf(KEY_DOMAIN)
    all {
      lo <= hi,
      nodes' = nodes,
      rootId' = rootId,
      nextId' = nextId,
      oracle' = oracle,
      lastRangeLo' = lo,
      lastRangeHi' = hi,
      lastRangeResult' = btreeRangeScan(nodes, rootId, lo, hi),
    }
  }

  action step = any {
    insertKey,
    deleteKey,
    runRangeQuery,
  }

  // Core B+Tree Invariant:
  // 1. Every node has strictly sorted keys within [MIN_KEYS, MAX_KEYS] (except root).
  // 2. Every internal node has children.length() == keys.length() + 1.
  // 3. All leaves sit at the exact same depth (perfect height balance).
  // 4. Walking the linked leaf chain yields a strictly sorted list matching `oracle`.
  // 5. Every point lookup and range scan matches the linear `oracle` identically.
  val btreeInvariants: bool = {
    val chainKeys = collectLeafChainKeys(nodes, rootId)
    val depths = subtreeLeafDepths(nodes, rootId, 0)
    and {
      nodes.keys().contains(rootId),
      nodes.keys().forall(id => {
        val n = nodes.get(id)
        and {
          isStrictlySorted(n.keys),
          n.keys.length() <= MAX_KEYS,
          (id != rootId) implies (n.keys.length() >= MIN_KEYS),
          n.isLeaf implies (n.children.length() == 0),
          not(n.isLeaf) implies (n.children.length() == n.keys.length() + 1 and n.keys.length() >= 1),
        }
      }),
      depths.size() == 1,
      isStrictlySorted(chainKeys),
      listToSet(chainKeys) == oracle,
      chainKeys.length() == oracle.size(),
      KEY_DOMAIN.forall(k =>
        btreeRangeScan(nodes, rootId, k, k) == oracleRangeScan(oracle, k, k)
      ),
      btreeRangeScan(nodes, rootId, lastRangeLo, lastRangeHi) ==
        oracleRangeScan(oracle, lastRangeLo, lastRangeHi),
    }
  }
}

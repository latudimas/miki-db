export type KeyComparator<K> = (left: K, right: K) => number;

export interface BTreeEntry<K, V> {
  readonly key: K;
  readonly value: V;
}

export interface BTreeBound<K> {
  readonly key: K;
  readonly inclusive: boolean;
}

export interface BTreeRangeOptions<K> {
  readonly lower?: BTreeBound<K>;
  readonly upper?: BTreeBound<K>;
  readonly reverse?: boolean;
  readonly limit?: number;
}

interface LeafNode<K, V> {
  readonly isLeaf: true;
  keys: Array<K>;
  values: Array<V>;
  next: LeafNode<K, V> | null;
  prev: LeafNode<K, V> | null;
}

interface InternalNode<K, V> {
  readonly isLeaf: false;
  keys: Array<K>;
  children: Array<BTreeNode<K, V>>;
}

type BTreeNode<K, V> = LeafNode<K, V> | InternalNode<K, V>;

interface SplitOutcome<K, V> {
  readonly inserted: boolean;
  readonly promotedKey?: K;
  readonly rightNode?: BTreeNode<K, V>;
}

const DEFAULT_BTREE_ORDER = 32;

const binarySearchLowerBound = <K>(
  keys: ReadonlyArray<K>,
  target: K,
  compare: KeyComparator<K>,
): number => {
  let lo = 0;
  let hi = keys.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compare(keys[mid]!, target) < 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
};

const binarySearchChildIndex = <K>(
  keys: ReadonlyArray<K>,
  target: K,
  compare: KeyComparator<K>,
): number => {
  let lo = 0;
  let hi = keys.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compare(target, keys[mid]!) >= 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
};

export class BPlusTree<K, V> {
  private readonly compare: KeyComparator<K>;
  private readonly order: number;
  private readonly maxKeys: number;
  private readonly minKeys: number;
  private root: BTreeNode<K, V>;
  private entryCount: number;

  constructor(
    compare: KeyComparator<K>,
    order: number = DEFAULT_BTREE_ORDER,
    initialRoot?: BTreeNode<K, V>,
    initialCount?: number,
  ) {
    if (!Number.isInteger(order) || order < 3) {
      throw new RangeError(`BPlusTree order must be an integer >= 3, got ${order}`);
    }
    this.compare = compare;
    this.order = order;
    this.maxKeys = order - 1;
    this.minKeys = Math.floor(this.maxKeys / 2);
    this.root = initialRoot ?? {
      isLeaf: true,
      keys: [],
      values: [],
      next: null,
      prev: null,
    };
    this.entryCount = initialCount ?? 0;
  }

  size(): number {
    return this.entryCount;
  }

  height(): number {
    let h = 1;
    let current = this.root;
    while (!current.isLeaf) {
      h += 1;
      current = current.children[0]!;
    }
    return h;
  }

  get(key: K): V | undefined {
    const leaf = this.findLeaf(key);
    const idx = binarySearchLowerBound(leaf.keys, key, this.compare);
    if (idx < leaf.keys.length && this.compare(leaf.keys[idx]!, key) === 0) {
      return leaf.values[idx];
    }
    return undefined;
  }

  has(key: K): boolean {
    const leaf = this.findLeaf(key);
    const idx = binarySearchLowerBound(leaf.keys, key, this.compare);
    return idx < leaf.keys.length && this.compare(leaf.keys[idx]!, key) === 0;
  }

  insert(key: K, value: V): boolean {
    const outcome = this.insertRecursive(this.root, key, value);
    if (outcome.rightNode !== undefined && outcome.promotedKey !== undefined) {
      this.root = {
        isLeaf: false,
        keys: [outcome.promotedKey],
        children: [this.root, outcome.rightNode],
      };
    }
    if (outcome.inserted) {
      this.entryCount += 1;
    }
    return outcome.inserted;
  }

  delete(key: K): boolean {
    const removed = this.deleteRecursive(this.root, key);
    if (!removed) {
      return false;
    }
    this.entryCount -= 1;
    if (!this.root.isLeaf && this.root.keys.length === 0) {
      this.root = this.root.children[0]!;
    }
    return true;
  }

  *range(options: BTreeRangeOptions<K> = {}): IterableIterator<BTreeEntry<K, V>> {
    const limit = options.limit;
    if (limit !== undefined && limit <= 0) {
      return;
    }
    if (this.entryCount === 0) {
      return;
    }

    if (options.reverse === true) {
      yield* this.rangeReverse(options.lower, options.upper, limit);
    } else {
      yield* this.rangeForward(options.lower, options.upper, limit);
    }
  }

  clone(cloneKey?: (key: K) => K, cloneValue?: (value: V) => V): BPlusTree<K, V> {
    const clonedLeaves: Array<LeafNode<K, V>> = [];

    const cloneNode = (node: BTreeNode<K, V>): BTreeNode<K, V> => {
      if (node.isLeaf) {
        const clonedLeaf: LeafNode<K, V> = {
          isLeaf: true,
          keys: cloneKey ? node.keys.map(cloneKey) : node.keys.slice(),
          values: cloneValue ? node.values.map(cloneValue) : node.values.slice(),
          next: null,
          prev: null,
        };
        clonedLeaves.push(clonedLeaf);
        return clonedLeaf;
      }
      return {
        isLeaf: false,
        keys: cloneKey ? node.keys.map(cloneKey) : node.keys.slice(),
        children: node.children.map(cloneNode),
      };
    };

    const clonedRoot = cloneNode(this.root);
    for (let index = 0; index < clonedLeaves.length; index += 1) {
      const current = clonedLeaves[index]!;
      current.prev = index > 0 ? clonedLeaves[index - 1]! : null;
      current.next =
        index + 1 < clonedLeaves.length ? clonedLeaves[index + 1]! : null;
    }

    return new BPlusTree(this.compare, this.order, clonedRoot, this.entryCount);
  }

  verifyInvariants(): boolean {
    const leafDepths = new Set<number>();
    const leavesFromTree: Array<LeafNode<K, V>> = [];

    const checkNode = (
      node: BTreeNode<K, V>,
      depth: number,
      minBound: K | null,
      maxBound: K | null,
    ): boolean => {
      if (node.keys.length > this.maxKeys) {
        return false;
      }
      if (node !== this.root && node.keys.length < this.minKeys) {
        return false;
      }
      for (let i = 1; i < node.keys.length; i += 1) {
        if (this.compare(node.keys[i - 1]!, node.keys[i]!) >= 0) {
          return false;
        }
      }
      for (const k of node.keys) {
        if (minBound !== null && this.compare(k, minBound) < 0) {
          return false;
        }
        if (maxBound !== null && this.compare(k, maxBound) >= 0) {
          return false;
        }
      }

      if (node.isLeaf) {
        if (node.keys.length !== node.values.length) {
          return false;
        }
        leafDepths.add(depth);
        leavesFromTree.push(node);
        return true;
      }

      if (node.keys.length === 0 || node.children.length !== node.keys.length + 1) {
        return false;
      }

      for (let i = 0; i < node.children.length; i += 1) {
        const childMin = i === 0 ? minBound : node.keys[i - 1]!;
        const childMax = i === node.keys.length ? maxBound : node.keys[i]!;
        if (!checkNode(node.children[i]!, depth + 1, childMin, childMax)) {
          return false;
        }
      }
      return true;
    };

    if (!checkNode(this.root, 0, null, null)) {
      return false;
    }
    if (leafDepths.size !== 1) {
      return false;
    }

    let counted = 0;
    let prevKey: K | null = null;
    for (let i = 0; i < leavesFromTree.length; i += 1) {
      const leaf = leavesFromTree[i]!;
      const expectedPrev = i > 0 ? leavesFromTree[i - 1]! : null;
      const expectedNext =
        i + 1 < leavesFromTree.length ? leavesFromTree[i + 1]! : null;
      if (leaf.prev !== expectedPrev || leaf.next !== expectedNext) {
        return false;
      }
      for (const k of leaf.keys) {
        if (prevKey !== null && this.compare(prevKey, k) >= 0) {
          return false;
        }
        prevKey = k;
        counted += 1;
      }
    }

    return counted === this.entryCount;
  }

  private *rangeForward(
    lower: BTreeBound<K> | undefined,
    upper: BTreeBound<K> | undefined,
    limit: number | undefined,
  ): IterableIterator<BTreeEntry<K, V>> {
    let leaf: LeafNode<K, V> | null =
      lower !== undefined ? this.findLeaf(lower.key) : this.leftmostLeaf();
    let startIndex =
      lower !== undefined
        ? binarySearchLowerBound(leaf.keys, lower.key, this.compare)
        : 0;
    let yielded = 0;

    while (leaf !== null) {
      for (let i = startIndex; i < leaf.keys.length; i += 1) {
        const key = leaf.keys[i]!;
        if (lower !== undefined) {
          const cmpLower = this.compare(key, lower.key);
          if (cmpLower < 0 || (!lower.inclusive && cmpLower === 0)) {
            continue;
          }
        }
        if (upper !== undefined) {
          const cmpUpper = this.compare(key, upper.key);
          if (cmpUpper > 0 || (!upper.inclusive && cmpUpper === 0)) {
            return;
          }
        }
        yield { key, value: leaf.values[i]! };
        yielded += 1;
        if (limit !== undefined && yielded >= limit) {
          return;
        }
      }
      leaf = leaf.next;
      startIndex = 0;
    }
  }

  private *rangeReverse(
    lower: BTreeBound<K> | undefined,
    upper: BTreeBound<K> | undefined,
    limit: number | undefined,
  ): IterableIterator<BTreeEntry<K, V>> {
    let leaf: LeafNode<K, V> | null =
      upper !== undefined ? this.findLeaf(upper.key) : this.rightmostLeaf();
    let startIndex =
      upper !== undefined
        ? Math.min(
            binarySearchLowerBound(leaf.keys, upper.key, this.compare),
            leaf.keys.length - 1,
          )
        : leaf.keys.length - 1;
    let yielded = 0;

    while (leaf !== null) {
      for (let i = startIndex; i >= 0; i -= 1) {
        const key = leaf.keys[i]!;
        if (upper !== undefined) {
          const cmpUpper = this.compare(key, upper.key);
          if (cmpUpper > 0 || (!upper.inclusive && cmpUpper === 0)) {
            continue;
          }
        }
        if (lower !== undefined) {
          const cmpLower = this.compare(key, lower.key);
          if (cmpLower < 0 || (!lower.inclusive && cmpLower === 0)) {
            return;
          }
        }
        yield { key, value: leaf.values[i]! };
        yielded += 1;
        if (limit !== undefined && yielded >= limit) {
          return;
        }
      }
      leaf = leaf.prev;
      startIndex = leaf !== null ? leaf.keys.length - 1 : -1;
    }
  }

  private findLeaf(key: K): LeafNode<K, V> {
    let current = this.root;
    while (!current.isLeaf) {
      const childIndex = binarySearchChildIndex(current.keys, key, this.compare);
      current = current.children[childIndex]!;
    }
    return current;
  }

  private leftmostLeaf(): LeafNode<K, V> {
    let current = this.root;
    while (!current.isLeaf) {
      current = current.children[0]!;
    }
    return current;
  }

  private rightmostLeaf(): LeafNode<K, V> {
    let current = this.root;
    while (!current.isLeaf) {
      current = current.children[current.children.length - 1]!;
    }
    return current;
  }

  private insertRecursive(
    node: BTreeNode<K, V>,
    key: K,
    value: V,
  ): SplitOutcome<K, V> {
    if (node.isLeaf) {
      const idx = binarySearchLowerBound(node.keys, key, this.compare);
      if (idx < node.keys.length && this.compare(node.keys[idx]!, key) === 0) {
        node.values[idx] = value;
        return { inserted: false };
      }

      node.keys.splice(idx, 0, key);
      node.values.splice(idx, 0, value);

      if (node.keys.length <= this.maxKeys) {
        return { inserted: true };
      }

      const mid = Math.floor(node.keys.length / 2);
      const rightLeaf: LeafNode<K, V> = {
        isLeaf: true,
        keys: node.keys.splice(mid),
        values: node.values.splice(mid),
        next: node.next,
        prev: node,
      };
      if (node.next !== null) {
        node.next.prev = rightLeaf;
      }
      node.next = rightLeaf;

      return {
        inserted: true,
        promotedKey: rightLeaf.keys[0]!,
        rightNode: rightLeaf,
      };
    }

    const childIdx = binarySearchChildIndex(node.keys, key, this.compare);
    const childOutcome = this.insertRecursive(
      node.children[childIdx]!,
      key,
      value,
    );

    if (
      childOutcome.rightNode === undefined ||
      childOutcome.promotedKey === undefined
    ) {
      return childOutcome;
    }

    node.keys.splice(childIdx, 0, childOutcome.promotedKey);
    node.children.splice(childIdx + 1, 0, childOutcome.rightNode);

    if (node.keys.length <= this.maxKeys) {
      return { inserted: childOutcome.inserted };
    }

    const mid = Math.floor(node.keys.length / 2);
    const promotedKey = node.keys[mid]!;
    const rightKeys = node.keys.splice(mid + 1);
    node.keys.pop();
    const rightChildren = node.children.splice(mid + 1);

    const rightInternal: InternalNode<K, V> = {
      isLeaf: false,
      keys: rightKeys,
      children: rightChildren,
    };

    return {
      inserted: childOutcome.inserted,
      promotedKey,
      rightNode: rightInternal,
    };
  }

  private deleteRecursive(node: BTreeNode<K, V>, key: K): boolean {
    if (node.isLeaf) {
      const idx = binarySearchLowerBound(node.keys, key, this.compare);
      if (idx >= node.keys.length || this.compare(node.keys[idx]!, key) !== 0) {
        return false;
      }
      node.keys.splice(idx, 1);
      node.values.splice(idx, 1);
      return true;
    }

    const childIdx = binarySearchChildIndex(node.keys, key, this.compare);
    const child = node.children[childIdx]!;
    const removed = this.deleteRecursive(child, key);
    if (!removed) {
      return false;
    }

    if (child.keys.length < this.minKeys) {
      this.rebalanceChild(node, childIdx);
    }

    return true;
  }

  private rebalanceChild(parent: InternalNode<K, V>, childIdx: number): void {
    const child = parent.children[childIdx]!;

    if (childIdx > 0) {
      const leftSibling = parent.children[childIdx - 1]!;
      if (leftSibling.keys.length > this.minKeys) {
        this.borrowFromLeft(parent, childIdx, leftSibling, child);
        return;
      }
    }

    if (childIdx < parent.children.length - 1) {
      const rightSibling = parent.children[childIdx + 1]!;
      if (rightSibling.keys.length > this.minKeys) {
        this.borrowFromRight(parent, childIdx, child, rightSibling);
        return;
      }
    }

    if (childIdx > 0) {
      this.mergeChildren(parent, childIdx - 1);
    } else {
      this.mergeChildren(parent, childIdx);
    }
  }

  private borrowFromLeft(
    parent: InternalNode<K, V>,
    childIdx: number,
    left: BTreeNode<K, V>,
    child: BTreeNode<K, V>,
  ): void {
    if (left.isLeaf && child.isLeaf) {
      const borrowedKey = left.keys.pop()!;
      const borrowedValue = left.values.pop()!;
      child.keys.unshift(borrowedKey);
      child.values.unshift(borrowedValue);
      parent.keys[childIdx - 1] = borrowedKey;
      return;
    }

    const leftInternal = left as InternalNode<K, V>;
    const childInternal = child as InternalNode<K, V>;
    const separator = parent.keys[childIdx - 1]!;
    const movedUp = leftInternal.keys.pop()!;
    const movedChild = leftInternal.children.pop()!;

    childInternal.keys.unshift(separator);
    childInternal.children.unshift(movedChild);
    parent.keys[childIdx - 1] = movedUp;
  }

  private borrowFromRight(
    parent: InternalNode<K, V>,
    childIdx: number,
    child: BTreeNode<K, V>,
    right: BTreeNode<K, V>,
  ): void {
    if (child.isLeaf && right.isLeaf) {
      const borrowedKey = right.keys.shift()!;
      const borrowedValue = right.values.shift()!;
      child.keys.push(borrowedKey);
      child.values.push(borrowedValue);
      parent.keys[childIdx] = right.keys[0]!;
      return;
    }

    const childInternal = child as InternalNode<K, V>;
    const rightInternal = right as InternalNode<K, V>;
    const separator = parent.keys[childIdx]!;
    const movedUp = rightInternal.keys.shift()!;
    const movedChild = rightInternal.children.shift()!;

    childInternal.keys.push(separator);
    childInternal.children.push(movedChild);
    parent.keys[childIdx] = movedUp;
  }

  private mergeChildren(parent: InternalNode<K, V>, leftIdx: number): void {
    const left = parent.children[leftIdx]!;
    const right = parent.children[leftIdx + 1]!;

    if (left.isLeaf && right.isLeaf) {
      left.keys.push(...right.keys);
      left.values.push(...right.values);
      left.next = right.next;
      if (right.next !== null) {
        right.next.prev = left;
      }
      parent.keys.splice(leftIdx, 1);
      parent.children.splice(leftIdx + 1, 1);
      return;
    }

    const leftInternal = left as InternalNode<K, V>;
    const rightInternal = right as InternalNode<K, V>;
    const separator = parent.keys[leftIdx]!;
    leftInternal.keys.push(separator, ...rightInternal.keys);
    leftInternal.children.push(...rightInternal.children);
    parent.keys.splice(leftIdx, 1);
    parent.children.splice(leftIdx + 1, 1);
  }
}

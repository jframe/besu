/*
 * Copyright contributors to Besu.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto;

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Leaf nodes of the leafless trie prototype: told apart on write, rebuilt from the flat DB on read.
 */
public final class ProtoLeaves {
  public static final LongAdder REBUILT = new LongAdder();
  public static final LongAdder REBUILD_MISSES = new LongAdder();
  public static final LongAdder FROM_HINT = new LongAdder();

  // flat keys the current block touches: a leaf of one of them is built by a point read, not a
  // seek.
  // Byte order, as in the flat tables: Bytes.compareTo orders by numeric value.
  private static final Comparator<Bytes> BYTE_ORDER =
      (a, b) -> Arrays.compareUnsigned(a.toArrayUnsafe(), b.toArrayUnsafe());
  private static final ConcurrentSkipListSet<Bytes> ACCOUNT_HINTS =
      new ConcurrentSkipListSet<>(BYTE_ORDER);
  private static final ConcurrentSkipListSet<Bytes> SLOT_HINTS =
      new ConcurrentSkipListSet<>(BYTE_ORDER);
  private static final int MAX_HINTS = 2_000_000;
  private static final AtomicInteger HINT_COUNT = new AtomicInteger();
  // hinted keys tried per leaf: more than a few under one location means the location is shallow
  private static final int MAX_TRIES = 8;

  private ProtoLeaves() {}

  public static boolean isLeaf(final Bytes node) {
    try {
      final RLPInput in = RLP.input(node);
      if (in.enterList() != 2) {
        return false;
      }
      final Bytes path = in.readBytes();
      return !path.isEmpty() && (path.get(0) & 0x20) != 0;
    } catch (final RuntimeException e) {
      return false;
    }
  }

  /** A leaf's compact encoded path: the rest of its key below its location. */
  public static Bytes path(final Bytes leaf) {
    final RLPInput in = RLP.input(leaf);
    in.enterList();
    return in.readBytes();
  }

  /** Notes an account the block reads or writes. */
  public static void hint(final Bytes accountHash) {
    if (ProtoConfig.LEAFLESS) {
      addHint(accountHash);
    }
  }

  /** Notes a storage slot the block reads or writes. */
  public static void hint(final Bytes accountHash, final Bytes slotHash) {
    if (ProtoConfig.LEAFLESS) {
      addHint(accountHash, slotHash);
    }
  }

  static void addHint(final Bytes accountHash) {
    add(ACCOUNT_HINTS, accountHash.toArray());
  }

  static void addHint(final Bytes accountHash, final Bytes slotHash) {
    add(SLOT_HINTS, Bytes.concatenate(accountHash, slotHash).toArrayUnsafe());
  }

  private static void add(final ConcurrentSkipListSet<Bytes> hints, final byte[] flatKey) {
    // size() walks the set, so count instead; a block past the cap just seeks more
    if (hints.add(Bytes.wrap(flatKey)) && HINT_COUNT.incrementAndGet() > MAX_HINTS) {
      clearHints();
    }
  }

  /** Forgets the block's keys, once its tries are committed. */
  public static void clearHints() {
    ACCOUNT_HINTS.clear();
    SLOT_HINTS.clear();
    HINT_COUNT.set(0);
  }

  /**
   * The leaf at {@code key} built from a hinted flat key under its location with a point read, or
   * empty if no hinted key gives a leaf with {@code nodeHash}.
   */
  public static Optional<Bytes> fromHint(
      final SegmentedKeyValueStorage storage, final Bytes key, final Bytes32 nodeHash) {
    final boolean isStorage = TrieNodeKey.hasTriePrefix(key);
    final ConcurrentSkipListSet<Bytes> hints = isStorage ? SLOT_HINTS : ACCOUNT_HINTS;
    if (hints.isEmpty()) {
      return Optional.empty();
    }
    final int prefixSize = isStorage ? TrieNodeKey.TRIE_PREFIX_SIZE : 0;
    final Bytes location = TrieNodeKey.location(key);
    int tries = 0;
    for (final Bytes flatKey : hints.tailSet(seekKey(key, prefixSize, location))) {
      if (!flatKey.slice(0, prefixSize).equals(key.slice(0, prefixSize))) {
        return Optional.empty();
      }
      final Bytes path = CompactEncoding.bytesToPath(flatKey.slice(prefixSize));
      if (!path.slice(0, location.size()).equals(location)) {
        return Optional.empty();
      }
      if (++tries > MAX_TRIES) {
        return Optional.empty();
      }
      final Optional<byte[]> value =
          storage.get(
              isStorage ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE, flatKey.toArrayUnsafe());
      if (value.isEmpty()) {
        continue;
      }
      final Bytes leaf = leaf(path, location, Bytes.wrap(value.get()), isStorage);
      if (Hash.hash(leaf).getBytes().equals(nodeHash)) {
        FROM_HINT.increment();
        return Optional.of(leaf);
      }
    }
    return Optional.empty();
  }

  // the location's nibbles packed into bytes after the trie prefix: the first flat key under it
  private static Bytes seekKey(final Bytes key, final int prefixSize, final Bytes location) {
    final byte[] seek = new byte[prefixSize + (location.size() + 1) / 2];
    for (int i = 0; i < prefixSize; i++) {
      seek[i] = key.get(i);
    }
    for (int i = 0; i < location.size(); i++) {
      final int shift = (i % 2 == 0) ? 4 : 0;
      seek[prefixSize + i / 2] |= (byte) (location.get(i) << shift);
    }
    return Bytes.wrap(seek);
  }

  // a leaf holding the flat value of the key with nibble path {@code path}, at {@code location}
  private static Bytes leaf(
      final Bytes path, final Bytes location, final Bytes flatValue, final boolean isStorage) {
    final Bytes trieValue;
    if (isStorage) {
      final BytesValueRLPOutput v = new BytesValueRLPOutput();
      v.writeBytes(flatValue.trimLeadingZeros());
      trieValue = v.encoded();
    } else {
      trieValue = flatValue;
    }
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(CompactEncoding.encode(path.slice(location.size())));
    out.writeBytes(trieValue);
    out.endList();
    return out.encoded();
  }

  /** The leaf at {@code key}, built from the only flat entry under its location. */
  public static Optional<Bytes> rebuild(
      final SegmentedKeyValueStorage storage, final Bytes key, final Bytes32 nodeHash) {
    final boolean isStorage = TrieNodeKey.hasTriePrefix(key);
    final int prefixSize = isStorage ? TrieNodeKey.TRIE_PREFIX_SIZE : 0;
    final Bytes location = TrieNodeKey.location(key);
    Bytes from = seekKey(key, prefixSize, location);
    Optional<SegmentedKeyValueStorage.NearestKeyValue> nearest;
    Bytes flatKey;
    Bytes path;
    while (true) {
      nearest =
          storage.getNearestAfter(isStorage ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE, from);
      if (nearest.isEmpty()) {
        REBUILD_MISSES.increment();
        return Optional.empty();
      }
      flatKey = nearest.get().key();
      if (flatKey.size() != prefixSize + Bytes32.SIZE) {
        REBUILD_MISSES.increment();
        return Optional.empty();
      }
      for (int i = 0; i < prefixSize; i++) {
        if (flatKey.get(i) != key.get(i)) {
          REBUILD_MISSES.increment();
          return Optional.empty();
        }
      }
      path = CompactEncoding.bytesToPath(flatKey.slice(prefixSize));
      for (int i = 0; i < location.size(); i++) {
        if (path.get(i) != location.get(i)) {
          REBUILD_MISSES.increment();
          return Optional.empty();
        }
      }
      if (nearest.get().value().isPresent()) {
        break;
      }
      // a rolled state's layer marks entries it deleted: the leaf is the next live one
      from = Bytes.concatenate(flatKey, Bytes.of(0));
    }
    final Bytes leaf = leaf(path, location, Bytes.wrap(nearest.get().value().get()), isStorage);
    if (!Hash.hash(leaf).getBytes().equals(nodeHash)) {
      REBUILD_MISSES.increment();
      return Optional.empty();
    }
    REBUILT.increment();
    return Optional.of(leaf);
  }
}

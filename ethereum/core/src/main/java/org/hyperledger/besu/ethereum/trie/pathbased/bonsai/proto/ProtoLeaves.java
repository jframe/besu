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

import java.util.Optional;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Leaf nodes of the leafless trie prototype: told apart on write, rebuilt from the flat DB on read.
 */
public final class ProtoLeaves {
  public static final LongAdder REBUILT = new LongAdder();
  public static final LongAdder REBUILD_MISSES = new LongAdder();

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

  /** The leaf at {@code key}, built from the only flat entry under its location. */
  public static Optional<Bytes> rebuild(
      final SegmentedKeyValueStorage storage, final Bytes key, final Bytes32 nodeHash) {
    final boolean isStorage = TrieNodeKey.hasTriePrefix(key);
    final int prefixSize = isStorage ? TrieNodeKey.TRIE_PREFIX_SIZE : 0;
    final Bytes location = TrieNodeKey.location(key);
    final byte[] seek = new byte[prefixSize + (location.size() + 1) / 2];
    for (int i = 0; i < prefixSize; i++) {
      seek[i] = key.get(i);
    }
    for (int i = 0; i < location.size(); i++) {
      final int shift = (i % 2 == 0) ? 4 : 0;
      seek[prefixSize + i / 2] |= (byte) (location.get(i) << shift);
    }
    Bytes from = Bytes.wrap(seek);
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
    final Bytes flatValue = Bytes.wrap(nearest.get().value().get());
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
    final Bytes leaf = out.encoded();
    if (!Hash.hash(leaf).getBytes().equals(nodeHash)) {
      REBUILD_MISSES.increment();
      return Optional.empty();
    }
    REBUILT.increment();
    return Optional.of(leaf);
  }
}

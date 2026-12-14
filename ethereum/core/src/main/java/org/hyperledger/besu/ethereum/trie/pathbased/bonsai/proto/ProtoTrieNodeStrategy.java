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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeStrategy;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Prototype trie store: optionally leafless. Node history is written with the trie log. */
public class ProtoTrieNodeStrategy implements TrieNodeStrategy {
  private static final Logger LOG = LoggerFactory.getLogger(ProtoTrieNodeStrategy.class);

  private final TrieNodeStrategy base;
  // nodes the block's tries loaded, to find a branch or extension a leaf replaces
  private final Map<Bytes, Bytes> loaded = new ConcurrentHashMap<>();
  private volatile SegmentedKeyValueStorageTransaction blockTransaction;
  private volatile long block;

  private final LongAdder leavesSkipped = new LongAdder();
  private final LongAdder staleRemoved = new LongAdder();

  public ProtoTrieNodeStrategy(final TrieNodeStrategy base) {
    this.base = base;
  }

  @Override
  public NodeLoader wrapNodeLoader(
      final Hash stateRoot, final NodeLoader loader, final Function<Bytes, Bytes> keyOf) {
    return (location, hash) -> {
      final Optional<Bytes> node = loader.getNode(location, hash);
      if (ProtoConfig.LEAFLESS
          && !hash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH)
          && loaded.size() < 4_000_000) {
        node.ifPresent(n -> loaded.put(keyOf.apply(location), n));
      }
      return node;
    };
  }

  @Override
  public void onBlockPersist(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final BlockHeader blockHeader) {
    blockTransaction = transaction;
    block = blockHeader.getNumber();
    if (block % 1000 == 0) {
      LOG.info(
          "proto trie block={} leavesSkipped={} staleRemoved={} leavesRebuilt={} rebuildMisses={}"
              + " leavesFromHint={}",
          block,
          leavesSkipped.sum(),
          staleRemoved.sum(),
          ProtoLeaves.REBUILT.sum(),
          ProtoLeaves.REBUILD_MISSES.sum(),
          ProtoLeaves.FROM_HINT.sum());
    }
  }

  @Override
  public Optional<Bytes> getTrieNode(
      final SegmentedKeyValueStorage storage, final Bytes key, final Bytes32 nodeHash) {
    final Optional<Bytes> stored = base.getTrieNode(storage, key, nodeHash);
    if (!ProtoConfig.LEAFLESS
        || TrieNodeKey.location(key).isEmpty()
        || stored.filter(n -> Hash.hash(n).getBytes().equals(nodeHash)).isPresent()) {
      return stored;
    }
    return ProtoLeaves.fromHint(storage, key, nodeHash)
        .or(() -> ProtoLeaves.rebuild(storage, key, nodeHash))
        .or(() -> stored);
  }

  @Override
  public void putTrieNode(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key,
      final Bytes32 nodeHash,
      final Bytes node) {
    final Bytes prior = loaded.get(key);
    if (ProtoConfig.LEAFLESS && !TrieNodeKey.location(key).isEmpty() && ProtoLeaves.isLeaf(node)) {
      leavesSkipped.increment();
      // a branch or extension that became a leaf must not be left behind
      if (prior != null && !ProtoLeaves.isLeaf(prior)) {
        base.removeTrieNode(storage, transaction, key);
        staleRemoved.increment();
      }
    } else {
      base.putTrieNode(storage, transaction, key, nodeHash, node);
    }
  }

  @Override
  public void removeTrieNode(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key) {
    base.removeTrieNode(storage, transaction, key);
  }

  @Override
  public void onBeforeCommit(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction) {
    endBlock(transaction);
  }

  @Override
  public void onRollback(final SegmentedKeyValueStorageTransaction transaction) {
    endBlock(transaction);
  }

  private void endBlock(final SegmentedKeyValueStorageTransaction transaction) {
    if (transaction == blockTransaction) {
      blockTransaction = null;
      loaded.clear();
      ProtoLeaves.clearHints();
    }
  }
}

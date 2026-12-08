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

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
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

/** Prototype trie store: optionally leafless, optionally writing prior nodes as history. */
public class ProtoTrieNodeStrategy implements TrieNodeStrategy {
  private static final Logger LOG = LoggerFactory.getLogger(ProtoTrieNodeStrategy.class);
  private static final byte FULL = 0x00;
  private static final byte DIFF = 0x01;
  private static final byte ABSENT = 0x02;
  private static final int FULL_INTERVAL = 16;

  private final TrieNodeStrategy base;
  // nodes the block's tries loaded, which are the priors of the nodes it writes
  private final Map<Bytes, Bytes> loaded = new ConcurrentHashMap<>();
  private volatile SegmentedKeyValueStorageTransaction blockTransaction;
  private volatile long block;

  private final LongAdder fullCount = new LongAdder();
  private final LongAdder diffCount = new LongAdder();
  private final LongAdder absentCount = new LongAdder();
  private final LongAdder historyBytes = new LongAdder();
  private final LongAdder leavesSkipped = new LongAdder();
  private final LongAdder staleRemoved = new LongAdder();
  private final LongAdder priorReads = new LongAdder();

  public ProtoTrieNodeStrategy(final TrieNodeStrategy base) {
    this.base = base;
  }

  @Override
  public NodeLoader wrapNodeLoader(
      final Hash stateRoot, final NodeLoader loader, final Function<Bytes, Bytes> keyOf) {
    return (location, hash) -> {
      final Optional<Bytes> node = loader.getNode(location, hash);
      if (!hash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH) && loaded.size() < 4_000_000) {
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
          "proto trie block={} nodeHistory full={} diff={} absent={} bytes={} leavesSkipped={}"
              + " staleRemoved={} leavesRebuilt={} rebuildMisses={} priorReads={}",
          block,
          fullCount.sum(),
          diffCount.sum(),
          absentCount.sum(),
          historyBytes.sum(),
          leavesSkipped.sum(),
          staleRemoved.sum(),
          ProtoLeaves.REBUILT.sum(),
          ProtoLeaves.REBUILD_MISSES.sum(),
          priorReads.sum());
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
    return ProtoLeaves.rebuild(storage, key, nodeHash).or(() -> stored);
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
    capture(storage, transaction, key, prior, node);
  }

  @Override
  public void removeTrieNode(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key) {
    base.removeTrieNode(storage, transaction, key);
    capture(storage, transaction, key, loaded.get(key), null);
  }

  private void capture(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key,
      final Bytes loadedPrior,
      final Bytes node) {
    if (!ProtoConfig.NODE_HISTORY_ON || transaction != blockTransaction) {
      return;
    }
    final int depth = TrieNodeKey.location(key).size();
    if (ProtoConfig.NODE_HISTORY_DEPTH >= 0 && depth > ProtoConfig.NODE_HISTORY_DEPTH) {
      return;
    }
    // Bonsai leaves unreferenced nodes in place, and a node a block didn't load can still be
    // the one an older state referenced, so read what the location holds
    Bytes prior = loadedPrior;
    if (prior == null) {
      priorReads.increment();
      prior = base.getTrieNode(storage, key, Bytes32.ZERO).orElse(null);
    }
    if (prior != null && prior.equals(node)) {
      return;
    }
    // leaves have no history of their own in the leafless trie, value history covers them
    final boolean noPrior = prior == null || (ProtoConfig.LEAFLESS && ProtoLeaves.isLeaf(prior));
    final boolean noNode = node == null || (ProtoConfig.LEAFLESS && ProtoLeaves.isLeaf(node));
    if (noPrior && noNode) {
      return;
    }
    final Bytes value;
    if (noPrior) {
      value = Bytes.of(ABSENT);
      absentCount.increment();
    } else {
      Bytes patch = null;
      if (ProtoConfig.NODE_HISTORY_DIFF && !noNode && !isFullAnchor(key)) {
        patch = BinaryDiffCodec.encode(node, prior);
      }
      if (patch != null && patch.size() < prior.size()) {
        value = Bytes.concatenate(Bytes.of(DIFF), patch);
        diffCount.increment();
      } else {
        value = Bytes.concatenate(Bytes.of(FULL), prior);
        fullCount.increment();
      }
    }
    // 0x10 is never a nibble, so one node's versions sort together, apart from its children's
    final Bytes historyKey = Bytes.concatenate(key, Bytes.of(0x10), Bytes.ofUnsignedLong(block));
    historyBytes.add(historyKey.size() + value.size());
    transaction.put(PROTO_NODE_HISTORY, historyKey.toArrayUnsafe(), value.toArrayUnsafe());
  }

  // about one version in sixteen is stored whole, so a read never applies a long chain of diffs
  private boolean isFullAnchor(final Bytes key) {
    return Math.floorMod(key.hashCode() * 31 + (int) block * 0x9E3779B1, FULL_INTERVAL) == 0;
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
    }
  }
}

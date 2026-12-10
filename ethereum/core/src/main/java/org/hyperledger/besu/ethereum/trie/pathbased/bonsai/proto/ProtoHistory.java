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

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_ACCOUNT_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_STORAGE_HISTORY;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * History of the prototype, written once per executed block when its trie log is first saved, so
 * rolling the head state never writes any. Each entry holds the value or node a key had before the
 * block, keyed {@code key ‖ block ‖ blockHash[0..4)}; node keys put {@code 0x10} after the trie
 * key. A read skips entries whose block is not canonical, so forks and reorgs leave only garbage.
 */
public final class ProtoHistory {
  private static final Logger LOG = LoggerFactory.getLogger(ProtoHistory.class);
  public static final int TAG_BYTES = 4;
  public static final int SUFFIX_BYTES = 8 + TAG_BYTES;
  private static final byte FULL = 0x00;
  private static final byte DIFF = 0x01;
  private static final byte ABSENT = 0x02;
  public static final byte LEAF_KEY = 0x03;
  private static final int FULL_INTERVAL = 16;
  // 0x10 is never a nibble, so one node's versions sort together, apart from its children's
  public static final Bytes NODE_SEPARATOR = Bytes.of(0x10);

  private static final LongAdder BLOCKS = new LongAdder();
  private static final LongAdder FULL_COUNT = new LongAdder();
  private static final LongAdder DIFF_COUNT = new LongAdder();
  private static final LongAdder ABSENT_COUNT = new LongAdder();
  private static final LongAdder DROPPED_COUNT = new LongAdder();
  private static final LongAdder LEAF_KEY_COUNT = new LongAdder();
  private static final LongAdder NODE_BYTES = new LongAdder();

  /** Whether the block with this number and hash tag is on the canonical chain. */
  @FunctionalInterface
  public interface Canonical {
    boolean isCanonical(long block, Bytes tag);
  }

  private ProtoHistory() {}

  public static Bytes suffix(final BlockHeader header) {
    return Bytes.concatenate(
        Bytes.ofUnsignedLong(header.getNumber()),
        header.getBlockHash().getBytes().slice(0, TAG_BYTES));
  }

  private static final ExecutorService WRITERS =
      ProtoConfig.ASYNC_HISTORY_THREADS > 0
          ? new ThreadPoolExecutor(
              ProtoConfig.ASYNC_HISTORY_THREADS,
              ProtoConfig.ASYNC_HISTORY_THREADS,
              0L,
              TimeUnit.MILLISECONDS,
              // bounded, and the importer writes itself when it is full, so history keeps up
              new ArrayBlockingQueue<>(64),
              r -> {
                final Thread t = new Thread(r, "proto-history");
                t.setDaemon(true);
                return t;
              },
              new ThreadPoolExecutor.CallerRunsPolicy())
          : null;
  // blocks whose history is queued or being written, with a count for forks at the same height
  private static final TreeMap<Long, Integer> QUEUED = new TreeMap<>();

  /** Writes the block's history, on the writer pool if there is one. */
  public static void submit(
      final SegmentedKeyValueStorage db,
      final BlockHeader header,
      final TrieLog trieLog,
      final ProtoNodeCapture capture) {
    if (WRITERS == null) {
      write(db, header, trieLog, capture);
      return;
    }
    final long number = header.getNumber();
    synchronized (QUEUED) {
      QUEUED.merge(number, 1, Integer::sum);
    }
    WRITERS.execute(
        () -> {
          try {
            write(db, header, trieLog, capture);
          } catch (final RuntimeException e) {
            LOG.error("proto history write failed for block {}", number, e);
          } finally {
            synchronized (QUEUED) {
              QUEUED.computeIfPresent(number, (k, c) -> c == 1 ? null : c - 1);
              QUEUED.notifyAll();
            }
          }
        });
  }

  /**
   * Waits until the history of every block above {@code block} queued so far is written, so a read
   * at {@code block} doesn't miss an entry and answer with a newer value.
   */
  public static void awaitWrittenAbove(final long block) {
    if (WRITERS == null) {
      return;
    }
    synchronized (QUEUED) {
      // only what is queued now: later blocks keep arriving during an import
      final Set<Long> waitFor = new HashSet<>(QUEUED.tailMap(block, false).keySet());
      try {
        while (waitFor.stream().anyMatch(QUEUED::containsKey)) {
          QUEUED.wait();
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Waits for queued history writes, before the storage they write to closes. */
  public static void drain() {
    if (WRITERS == null) {
      return;
    }
    synchronized (QUEUED) {
      try {
        while (!QUEUED.isEmpty()) {
          QUEUED.wait();
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Writes the block's value and node history in its own transaction. */
  public static void write(
      final SegmentedKeyValueStorage db,
      final BlockHeader header,
      final TrieLog trieLog,
      final ProtoNodeCapture capture) {
    final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    final Bytes suffix = suffix(header);
    if (ProtoConfig.VALUE_HISTORY) {
      writeValues(tx, trieLog, suffix);
    }
    if (ProtoConfig.NODE_HISTORY_ON && capture != null) {
      writeNodes(tx, capture, header, suffix);
    }
    tx.commit();
    BLOCKS.increment();
    if (header.getNumber() % 1000 == 0) {
      LOG.info(
          "proto history block={} blocks={} nodes full={} diff={} absent={} dropped={} leafKeys={}"
              + " bytes={}"
              + " leavesRebuilt={} rebuildMisses={}",
          header.getNumber(),
          BLOCKS.sum(),
          FULL_COUNT.sum(),
          DIFF_COUNT.sum(),
          ABSENT_COUNT.sum(),
          DROPPED_COUNT.sum(),
          LEAF_KEY_COUNT.sum(),
          NODE_BYTES.sum(),
          ProtoLeaves.REBUILT.sum(),
          ProtoLeaves.REBUILD_MISSES.sum());
    }
  }

  private static void writeValues(
      final SegmentedKeyValueStorageTransaction tx, final TrieLog trieLog, final Bytes suffix) {
    for (final Map.Entry<Address, ? extends TrieLog.LogTuple<AccountValue>> change :
        trieLog.<TrieLog.LogTuple<AccountValue>>getAccountChanges().entrySet()) {
      final Bytes prior = encode(change.getValue().getPrior());
      if (prior.equals(encode(change.getValue().getUpdated()))) {
        continue;
      }
      tx.put(
          PROTO_ACCOUNT_HISTORY,
          Bytes.concatenate(change.getKey().addressHash().getBytes(), suffix).toArrayUnsafe(),
          prior.toArrayUnsafe());
    }
    for (final Map.Entry<
            Address, ? extends Map<StorageSlotKey, ? extends TrieLog.LogTuple<UInt256>>>
        account : trieLog.<TrieLog.LogTuple<UInt256>>getStorageChanges().entrySet()) {
      final Bytes accountHash = account.getKey().addressHash().getBytes();
      for (final var slot : account.getValue().entrySet()) {
        final TrieLog.LogTuple<UInt256> value = slot.getValue();
        if (value.isUnchanged()) {
          continue;
        }
        final UInt256 prior = value.getPrior();
        tx.put(
            PROTO_STORAGE_HISTORY,
            Bytes.concatenate(accountHash, slot.getKey().getSlotHash().getBytes(), suffix)
                .toArrayUnsafe(),
            prior == null || prior.isZero() ? new byte[0] : prior.toMinimalBytes().toArrayUnsafe());
      }
    }
  }

  // the flat DB's account encoding; empty for an account that does not exist
  private static Bytes encode(final AccountValue account) {
    if (account == null) {
      return Bytes.EMPTY;
    }
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeLongScalar(account.getNonce());
    out.writeUInt256Scalar(account.getBalance().toUInt256());
    out.writeBytes(account.getStorageRoot().getBytes());
    out.writeBytes(account.getCodeHash().getBytes());
    out.endList();
    return out.encoded();
  }

  private static void writeNodes(
      final SegmentedKeyValueStorageTransaction tx,
      final ProtoNodeCapture capture,
      final BlockHeader header,
      final Bytes suffix) {
    final Set<Bytes> keys = new HashSet<>(capture.written().keySet());
    keys.addAll(capture.loaded().keySet());
    for (final Bytes key : keys) {
      final int depth = TrieNodeKey.location(key).size();
      if (ProtoConfig.NODE_HISTORY_DEPTH >= 0 && depth > ProtoConfig.NODE_HISTORY_DEPTH) {
        continue;
      }
      final Bytes prior = capture.loaded().get(key);
      final Bytes node = capture.written().get(key);
      if (prior != null && prior.equals(node)) {
        continue;
      }
      // leaves below the root have no history in the leafless trie, value history covers them;
      // a root that is a leaf is stored like any root
      final boolean leafless = ProtoConfig.LEAFLESS && depth > 0;
      final boolean priorLeaf = leafless && prior != null && ProtoLeaves.isLeaf(prior);
      final boolean noPrior = prior == null || priorLeaf;
      final boolean noNode = node == null || (leafless && ProtoLeaves.isLeaf(node));
      final Bytes value;
      if (ProtoConfig.LEAF_KEYS && priorLeaf) {
        // a leaf replaced by a branch or by another key's leaf: keep its key, so a past read
        // rebuilds it from one value; a change of value alone is covered by value history
        final Bytes path = ProtoLeaves.path(prior);
        if (noNode && node != null && path.equals(ProtoLeaves.path(node))) {
          continue;
        }
        value = Bytes.concatenate(Bytes.of(LEAF_KEY), path);
        LEAF_KEY_COUNT.increment();
      } else if (noPrior && noNode) {
        continue;
      } else if (noPrior) {
        value = Bytes.of(ABSENT);
        ABSENT_COUNT.increment();
      } else {
        if (node == null) {
          DROPPED_COUNT.increment();
        }
        Bytes patch = null;
        if (ProtoConfig.NODE_HISTORY_DIFF && !noNode && !isFullAnchor(key, header.getNumber())) {
          patch = BinaryDiffCodec.encode(node, prior);
        }
        if (patch != null && patch.size() < prior.size()) {
          value = Bytes.concatenate(Bytes.of(DIFF), patch);
          DIFF_COUNT.increment();
        } else {
          value = Bytes.concatenate(Bytes.of(FULL), prior);
          FULL_COUNT.increment();
        }
      }
      final Bytes historyKey = Bytes.concatenate(key, NODE_SEPARATOR, suffix);
      NODE_BYTES.add(historyKey.size() + value.size());
      tx.put(PROTO_NODE_HISTORY, historyKey.toArrayUnsafe(), value.toArrayUnsafe());
    }
  }

  // about one version in sixteen is stored whole, so a read never applies a long chain of diffs
  private static boolean isFullAnchor(final Bytes key, final long block) {
    return Math.floorMod(key.hashCode() * 31 + (int) block * 0x9E3779B1, FULL_INTERVAL) == 0;
  }

  /** Whether a loaded node is worth tracking as a prior. */
  public static boolean isTracked(final Bytes node) {
    return !node.equals(MerkleTrie.EMPTY_TRIE_NODE);
  }

  /**
   * The first canonical entry for {@code prefix} after block {@code after}: the value the key had
   * at {@code after}, if a later canonical block changed it.
   */
  public static Optional<SegmentedKeyValueStorage.NearestKeyValue> canonicalAfter(
      final SegmentedKeyValueStorage db,
      final SegmentIdentifier segment,
      final Bytes prefix,
      final long after,
      final Canonical canonical) {
    Bytes seek =
        Bytes.concatenate(prefix, Bytes.ofUnsignedLong(after + 1), Bytes.wrap(new byte[TAG_BYTES]));
    while (true) {
      final Optional<SegmentedKeyValueStorage.NearestKeyValue> entry =
          db.getNearestAfter(segment, seek)
              .filter(
                  n ->
                      n.key().size() == prefix.size() + SUFFIX_BYTES
                          && n.key().slice(0, prefix.size()).equals(prefix));
      if (entry.isEmpty()) {
        return entry;
      }
      final Bytes key = entry.get().key();
      if (canonical.isCanonical(
          blockOf(key, prefix.size()), key.slice(prefix.size() + 8, TAG_BYTES))) {
        return entry;
      }
      // an entry of a block off the canonical chain: step past it
      seek = Bytes.concatenate(key, Bytes.of(0));
    }
  }

  public static long blockOf(final Bytes key, final int prefixSize) {
    return key.slice(prefixSize, 8).toLong();
  }
}

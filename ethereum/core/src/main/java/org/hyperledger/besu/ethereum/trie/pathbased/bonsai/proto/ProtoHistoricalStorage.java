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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_ACCOUNT_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_STORAGE_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.FlatDbCacheManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/** Read-only state at one past block, served from the prototype's history tables. */
public class ProtoHistoricalStorage extends BonsaiWorldStateKeyValueStorage {
  private final SnappedKeyValueStorage db;
  private final long block;
  private final long chainHead;
  // the newest sealed epoch this snapshot routes to the sealed range
  private final long sealedThrough;
  private final long accountsThrough;
  private final long storageThrough;
  private final ProtoHistory.Canonical canonical;

  /**
   * Reads everything through {@code snapshot}, which this storage closes, so the head and history
   * it sees stay those of one moment.
   */
  public ProtoHistoricalStorage(
      final BonsaiWorldStateKeyValueStorage head,
      final SnappedKeyValueStorage snapshot,
      final long block,
      final long chainHead,
      final ProtoHistory.Canonical canonical) {
    super(
        head.getFlatDbStrategyProvider(),
        snapshot,
        head.getTrieLogStorage(),
        FlatDbCacheManager.NO_OP_CACHE,
        0,
        head.getTrieNodeStrategy());
    this.db = snapshot;
    this.block = block;
    this.chainHead = chainHead;
    this.sealedThrough = ProtoEpochs.on() ? ProtoEpochs.sealedThrough(snapshot) : -1;
    this.accountsThrough =
        ProtoEpochs.valuesSealed()
            ? ProtoEpochs.sealedThrough(snapshot, ProtoEpochs.Table.ACCOUNTS)
            : -1;
    this.storageThrough =
        ProtoEpochs.valuesSealed()
            ? ProtoEpochs.sealedThrough(snapshot, ProtoEpochs.Table.STORAGE)
            : -1;
    this.canonical = canonical;
  }

  private Optional<Bytes> valueAt(final boolean storage, final Bytes key) {
    return valueAt(storage, key, canonical);
  }

  private Optional<Bytes> valueAt(
      final boolean storage, final Bytes key, final ProtoHistory.Canonical canonical) {
    // empty: no canonical change after the block, so the head value holds; else the raw value then
    final Optional<byte[]> prior =
        ProtoEpochs.valuesSealed()
            ? sealedValueAfter(storage, key, canonical)
            : ProtoHistory.canonicalAfter(
                    db,
                    storage ? PROTO_STORAGE_HISTORY : PROTO_ACCOUNT_HISTORY,
                    key,
                    block,
                    canonical)
                .map(n -> n.value().orElse(new byte[0]));
    if (prior.isPresent()) {
      return prior.get().length == 0 ? Optional.empty() : Optional.of(Bytes.wrap(prior.get()));
    }
    return Optional.<Bytes>empty()
        .or(
            () ->
                db.get(storage ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE, key.toArrayUnsafe())
                    .map(Bytes::wrap));
  }

  // the first canonical value history row after the block, over the epochs
  private Optional<byte[]> sealedValueAfter(
      final boolean storage, final Bytes key, final ProtoHistory.Canonical canonical) {
    final byte[][] value = new byte[1][];
    ProtoEpochs.walk(
        db,
        table(storage),
        key,
        block,
        storage ? storageThrough : accountsThrough,
        chainHead,
        (b, tag, v) -> {
          if (tag != null && !canonical.isCanonical(b, tag)) {
            return true;
          }
          value[0] = v;
          return false;
        });
    return Optional.ofNullable(value[0]);
  }

  private static ProtoEpochs.Table table(final boolean storage) {
    return storage ? ProtoEpochs.Table.STORAGE : ProtoEpochs.Table.ACCOUNTS;
  }

  @Override
  public Optional<Bytes> getAccount(final Hash accountHash) {
    return valueAt(false, accountHash.getBytes());
  }

  @Override
  public Optional<Bytes> getStorageValueByStorageSlotKey(
      final Supplier<Optional<Hash>> storageRootSupplier,
      final Hash accountHash,
      final StorageSlotKey storageSlotKey) {
    return valueAt(
        true, Bytes.concatenate(accountHash.getBytes(), storageSlotKey.getSlotHash().getBytes()));
  }

  @Override
  public List<Optional<Bytes>> getMultipleFlat(
      final SegmentIdentifier segmentIdentifier, final List<byte[]> keys) {
    final boolean storage = segmentIdentifier.equals(ACCOUNT_STORAGE_STORAGE);
    final List<Optional<Bytes>> values = new ArrayList<>(keys.size());
    for (final byte[] key : keys) {
      values.add(valueAt(storage, Bytes.wrap(key)));
    }
    return values;
  }

  private Optional<Bytes> nodeAt(final Bytes key, final long at) {
    if (ProtoEpochs.on()) {
      return nodeAtEpochs(key, at);
    }
    final Bytes prefix = Bytes.concatenate(key, ProtoHistory.NODE_SEPARATOR);
    final Optional<SegmentedKeyValueStorage.NearestKeyValue> entry =
        ProtoHistory.canonicalAfter(db, PROTO_NODE_HISTORY, prefix, at, canonical);
    if (entry.isEmpty()) {
      return db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
    }
    final Bytes value = Bytes.wrap(entry.get().value().orElseThrow());
    final Bytes body = value.slice(1);
    return switch (value.get(0)) {
      case 0 -> Optional.of(body);
      case 1 ->
          nodeAt(key, ProtoHistory.blockOf(entry.get().key(), prefix.size()))
              .map(newer -> BinaryDiffCodec.apply(newer, body));
      default -> Optional.empty();
    };
  }

  // the first canonical version after the block, as nodeAt, over the epochs
  private Optional<Bytes> nodeAtEpochs(final Bytes key, final long at) {
    final long[] found = {-1};
    final byte[][] value = new byte[1][];
    ProtoEpochs.walk(
        db,
        key,
        at,
        sealedThrough,
        chainHead,
        (b, tag, v) -> {
          if (tag != null && !canonical.isCanonical(b, tag)) {
            return true;
          }
          found[0] = b;
          value[0] = v;
          return false;
        });
    if (value[0] == null) {
      return db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
    }
    final Bytes body = Bytes.wrap(value[0], 1, value[0].length - 1);
    return switch (value[0][0]) {
      case 0 -> Optional.of(body);
      case 1 -> nodeAtEpochs(key, found[0]).map(newer -> BinaryDiffCodec.apply(newer, body));
      default -> Optional.empty();
    };
  }

  // The key's versions after the block, read in one bounded pass with no canonical checks: a hash
  // mismatch sends the caller to check the versions it walked.
  private Optional<Bytes> nodeAtFast(
      final Bytes key,
      final Optional<Bytes> headNode,
      final List<Bytes> walked,
      final Bytes[] leafPath) {
    final Deque<Bytes> patches = new ArrayDeque<>();
    final Bytes[] newest = new Bytes[1];
    final boolean[] absent = new boolean[1];
    if (ProtoEpochs.on()) {
      ProtoEpochs.walk(
          db,
          key,
          block,
          sealedThrough,
          chainHead,
          (b, tag, v) -> {
            // sealed rows are canonical, so only live ones are checked on a miss
            if (tag != null) {
              walked.add(Bytes.concatenate(Bytes.ofUnsignedLong(b), tag));
            }
            return visitVersion(v, newest, patches, absent, leafPath);
          });
      return applyPatches(newest, patches, absent, leafPath, headNode);
    }
    final Bytes prefix = Bytes.concatenate(key, ProtoHistory.NODE_SEPARATOR);
    final int keySize = prefix.size() + ProtoHistory.SUFFIX_BYTES;
    final byte[] from = Bytes.concatenate(prefix, Bytes.ofUnsignedLong(block + 1)).toArrayUnsafe();
    final byte[] to =
        Bytes.concatenate(prefix, Bytes.repeat((byte) 0xff, ProtoHistory.SUFFIX_BYTES + 1))
            .toArrayUnsafe();
    db.visitFrom(
        PROTO_NODE_HISTORY,
        from,
        to,
        (k, v) -> {
          // past the key's versions: a storage trie node whose account hash starts with the prefix
          if (k.length != keySize) {
            return false;
          }
          walked.add(Bytes.wrap(k, prefix.size(), ProtoHistory.SUFFIX_BYTES));
          return visitVersion(v, newest, patches, absent, leafPath);
        });
    return applyPatches(newest, patches, absent, leafPath, headNode);
  }

  // takes one version; true while only diffs were seen, so the walk goes on to an older base
  private static boolean visitVersion(
      final byte[] v,
      final Bytes[] newest,
      final Deque<Bytes> patches,
      final boolean[] absent,
      final Bytes[] leafPath) {
    switch (v[0]) {
      case 0 -> newest[0] = Bytes.wrap(v, 1, v.length - 1);
      case 1 -> patches.push(Bytes.wrap(v, 1, v.length - 1));
      case ProtoHistory.LEAF_KEY -> leafPath[0] = Bytes.wrap(v, 1, v.length - 1);
      default -> absent[0] = true;
    }
    return v[0] == 1;
  }

  private static Optional<Bytes> applyPatches(
      final Bytes[] newest,
      final Deque<Bytes> patches,
      final boolean[] absent,
      final Bytes[] leafPath,
      final Optional<Bytes> headNode) {
    if (absent[0] || leafPath[0] != null) {
      return Optional.empty();
    }
    Optional<Bytes> node = newest[0] != null ? Optional.of(newest[0]) : headNode;
    try {
      while (!patches.isEmpty() && node.isPresent()) {
        final Bytes patch = patches.pop();
        node = node.map(n -> BinaryDiffCodec.apply(n, patch));
      }
    } catch (final IllegalArgumentException e) {
      // a diff from a reorged-out fork doesn't fit its base: a miss, so the caller walks canonical
      return Optional.empty();
    }
    return node;
  }

  // each walked version is block(8) ‖ tag(4)
  private boolean allCanonical(final List<Bytes> walked) {
    for (final Bytes k : walked) {
      if (!canonical.isCanonical(k.slice(0, 8).toLong(), k.slice(8, ProtoHistory.TAG_BYTES))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public Optional<Bytes> getTrieNode(final Bytes key, final Bytes32 nodeHash) {
    if (nodeHash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH)) {
      return Optional.of(MerkleTrie.EMPTY_TRIE_NODE);
    }
    // a head node with the right hash is the node at the block: no history read
    final Optional<Bytes> head = db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
    if (head.filter(n -> Hash.hash(n).getBytes().equals(nodeHash)).isPresent()) {
      return head;
    }
    final List<Bytes> walked = new ArrayList<>();
    final Bytes[] leafPath = new Bytes[1];
    Optional<Bytes> node =
        nodeAtFast(key, head, walked, leafPath)
            .filter(n -> Hash.hash(n).getBytes().equals(nodeHash));
    if (leafPath[0] != null) {
      node = leafFromKey(key, leafPath[0], nodeHash);
    }
    // a miss over canonical versions only is a leaf; otherwise a reorg left versions to skip
    if (node.isEmpty() && !allCanonical(walked)) {
      node = nodeAt(key, block).filter(n -> Hash.hash(n).getBytes().equals(nodeHash));
    }
    if (node.isPresent() || !ProtoConfig.LEAFLESS || TrieNodeKey.location(key).isEmpty()) {
      return node;
    }
    return rebuildLeaf(key, nodeHash);
  }

  @Override
  public Optional<Bytes> getTrieNodeFromCacheOrStorage(final Bytes key, final Bytes32 nodeHash) {
    return getTrieNode(key, nodeHash);
  }

  @Override
  public Optional<Bytes> getTrieNodeUnsafe(final Bytes key) {
    return nodeAt(key, block);
  }

  // the leaf a history entry named: its key's value at the block, checked against the hash
  private Optional<Bytes> leafFromKey(final Bytes key, final Bytes path, final Bytes32 nodeHash) {
    final boolean storage = TrieNodeKey.hasTriePrefix(key);
    final Bytes prefix = storage ? TrieNodeKey.triePrefix(key) : Bytes.EMPTY;
    final Bytes location = TrieNodeKey.location(key);
    // a leaf's decoded path ends with the terminator, which pathToBytes expects
    final Bytes nibbles = Bytes.concatenate(location, CompactEncoding.decode(path));
    if (nibbles.size() != 65 || nibbles.get(64) != CompactEncoding.LEAF_TERMINATOR) {
      return Optional.empty();
    }
    final Bytes full = Bytes.concatenate(prefix, CompactEncoding.pathToBytes(nibbles));
    return leafFor(storage, full, prefix, location, nodeHash, (b, t) -> true);
  }

  // the leaf under a location is the only key there with a value at the block
  private Optional<Bytes> rebuildLeaf(final Bytes key, final Bytes32 nodeHash) {
    final boolean storage = TrieNodeKey.hasTriePrefix(key);
    final Bytes prefix = storage ? TrieNodeKey.triePrefix(key) : Bytes.EMPTY;
    final Bytes location = TrieNodeKey.location(key);
    final byte[] seek = new byte[prefix.size() + (location.size() + 1) / 2];
    for (int i = 0; i < prefix.size(); i++) {
      seek[i] = prefix.get(i);
    }
    for (int i = 0; i < location.size(); i++) {
      seek[prefix.size() + i / 2] |= (byte) (location.get(i) << (i % 2 == 0 ? 4 : 0));
    }
    // the leaf's hash proves a value right, so the first pass skips canonical checks
    return scanLeaf(storage, prefix, location, seek, nodeHash, (b, t) -> true)
        .or(() -> scanLeaf(storage, prefix, location, seek, nodeHash, canonical));
  }

  private Optional<Bytes> scanLeaf(
      final boolean storage,
      final Bytes prefix,
      final Bytes location,
      final byte[] seek,
      final Bytes32 nodeHash,
      final ProtoHistory.Canonical canonical) {
    final Set<Bytes> tried = new LinkedHashSet<>();
    final SegmentIdentifier flat = storage ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE;
    Optional<Bytes> leaf =
        scanKeys(
            from -> firstKeyFrom(flat, from),
            1,
            storage,
            prefix,
            location,
            seek,
            nodeHash,
            canonical,
            tried);
    if (leaf.isPresent()) {
      return leaf;
    }
    if (!ProtoEpochs.valuesSealed()) {
      final SegmentIdentifier history = storage ? PROTO_STORAGE_HISTORY : PROTO_ACCOUNT_HISTORY;
      return scanKeys(
          from -> firstKeyFrom(history, from),
          ProtoHistory.SUFFIX_BYTES + 1,
          storage,
          prefix,
          location,
          seek,
          nodeHash,
          canonical,
          tried);
    }
    // a key that existed at the block and is gone since has a row in an epoch after it
    final ProtoEpochs.Table table = table(storage);
    final long through = storage ? storageThrough : accountsThrough;
    final int last = ProtoEpochs.epoch(table, Math.max(chainHead, block + 1));
    for (int e = ProtoEpochs.epoch(table, block + 1); e <= last && leaf.isEmpty(); e++) {
      final int epoch = e;
      final boolean live = e > through;
      leaf =
          scanKeys(
              from -> ProtoEpochs.firstKeyInEpoch(db, table, epoch, live, from),
              (live ? 8 : 4) + 1,
              storage,
              prefix,
              location,
              seek,
              nodeHash,
              canonical,
              tried);
    }
    return leaf;
  }

  // one seek per distinct key: a hot key's many history rows can't hide the keys after it
  private Optional<Bytes> scanKeys(
      final Function<Bytes, Optional<Bytes>> firstKey,
      final int suffixBytes,
      final boolean storage,
      final Bytes prefix,
      final Bytes location,
      final byte[] seek,
      final Bytes32 nodeHash,
      final ProtoHistory.Canonical canonical,
      final Set<Bytes> tried) {
    Bytes from = Bytes.wrap(seek);
    while (true) {
      final Optional<Bytes> next = firstKey.apply(from);
      if (next.isEmpty() || !underLocation(next.get(), prefix, location)) {
        return Optional.empty();
      }
      final Bytes full = next.get().slice(0, prefix.size() + 32);
      // past every row of this key: full ‖ its suffix
      from = Bytes.concatenate(full, Bytes.repeat((byte) 0xff, suffixBytes));
      if (!tried.add(full)) {
        continue;
      }
      final Optional<Bytes> leaf = leafFor(storage, full, prefix, location, nodeHash, canonical);
      if (leaf.isPresent()) {
        return leaf;
      }
    }
  }

  private Optional<Bytes> firstKeyFrom(final SegmentIdentifier segment, final Bytes from) {
    try (var stream = db.streamFromKey(segment, from.toArrayUnsafe())) {
      return stream.findFirst().map(p -> Bytes.wrap(p.getKey()));
    }
  }

  private boolean underLocation(final Bytes k, final Bytes prefix, final Bytes location) {
    return k.size() >= prefix.size() + 32
        && k.slice(0, prefix.size()).equals(prefix)
        && CompactEncoding.bytesToPath(k.slice(prefix.size(), 32))
            .slice(0, location.size())
            .equals(location);
  }

  private Optional<Bytes> leafFor(
      final boolean storage,
      final Bytes full,
      final Bytes prefix,
      final Bytes location,
      final Bytes32 nodeHash,
      final ProtoHistory.Canonical canonical) {
    final Optional<Bytes> value = valueAt(storage, full, canonical);
    if (value.isEmpty()) {
      return Optional.empty();
    }
    final Bytes path = CompactEncoding.bytesToPath(full.slice(prefix.size()));
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(CompactEncoding.encode(path.slice(location.size())));
    if (storage) {
      final BytesValueRLPOutput v = new BytesValueRLPOutput();
      v.writeBytes(value.get().trimLeadingZeros());
      out.writeBytes(v.encoded());
    } else {
      out.writeBytes(value.get());
    }
    out.endList();
    final Bytes leaf = out.encoded();
    return Hash.hash(leaf).getBytes().equals(nodeHash) ? Optional.of(leaf) : Optional.empty();
  }

  /**
   * A block can be run on a past state, for a fork off it. The world state is frozen, so nothing it
   * writes is kept: the updater writes to memory that is dropped.
   */
  @Override
  public Updater updater() {
    return new Updater(
        new org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage()
            .startTransaction(),
        new org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage().startTransaction(),
        getFlatDbStrategy(),
        db,
        getTrieNodeStrategy());
  }

  @Override
  public synchronized void close() {
    // the trie log storage is the head's; only the snapshot is ours
    if (ProtoEpochs.on()) {
      ProtoEpochs.closed(db);
    }
    try {
      db.close();
    } catch (final java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }
}

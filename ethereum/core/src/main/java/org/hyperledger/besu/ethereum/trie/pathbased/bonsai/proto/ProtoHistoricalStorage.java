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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/** Read-only state at one past block, served from the prototype's history tables. */
public class ProtoHistoricalStorage extends BonsaiWorldStateKeyValueStorage {
  private final SegmentedKeyValueStorage db;
  private final long block;
  private final ProtoHistory.Canonical canonical;

  public ProtoHistoricalStorage(
      final BonsaiWorldStateKeyValueStorage head,
      final long block,
      final ProtoHistory.Canonical canonical) {
    super(
        head.getFlatDbStrategyProvider(),
        head.getComposedWorldStateStorage(),
        head.getTrieLogStorage(),
        FlatDbCacheManager.NO_OP_CACHE,
        0,
        head.getTrieNodeStrategy());
    this.db = head.getComposedWorldStateStorage();
    this.block = block;
    this.canonical = canonical;
  }

  // empty: no canonical change after the block, so the head value holds; else the raw value then
  private Optional<byte[]> history(final SegmentIdentifier segment, final Bytes key) {
    return ProtoHistory.canonicalAfter(db, segment, key, block, canonical)
        .map(n -> n.value().orElse(new byte[0]));
  }

  private Optional<Bytes> valueAt(final boolean storage, final Bytes key) {
    final Optional<byte[]> prior =
        history(storage ? PROTO_STORAGE_HISTORY : PROTO_ACCOUNT_HISTORY, key);
    if (prior.isPresent()) {
      return prior.get().length == 0 ? Optional.empty() : Optional.of(Bytes.wrap(prior.get()));
    }
    return Optional.<Bytes>empty()
        .or(
            () ->
                db.get(storage ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE, key.toArrayUnsafe())
                    .map(Bytes::wrap));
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

  @Override
  public Optional<Bytes> getTrieNode(final Bytes key, final Bytes32 nodeHash) {
    if (nodeHash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH)) {
      return Optional.of(MerkleTrie.EMPTY_TRIE_NODE);
    }
    final Optional<Bytes> node =
        nodeAt(key, block).filter(n -> Hash.hash(n).getBytes().equals(nodeHash));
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
    final Set<Bytes> tried = new LinkedHashSet<>();
    for (final SegmentIdentifier segment :
        storage
            ? List.of(ACCOUNT_STORAGE_STORAGE, PROTO_STORAGE_HISTORY)
            : List.of(ACCOUNT_INFO_STATE, PROTO_ACCOUNT_HISTORY)) {
      // one seek per distinct key: a hot key's many history entries can't hide the keys after it
      Bytes from = Bytes.wrap(seek);
      while (true) {
        final Optional<Bytes> next = firstKeyFrom(segment, from);
        if (next.isEmpty() || !underLocation(next.get(), prefix, location)) {
          break;
        }
        final Bytes full = next.get().slice(0, prefix.size() + 32);
        // past every entry of this key: its history keys are full ‖ 12 byte suffix
        from = Bytes.concatenate(full, Bytes.repeat((byte) 0xff, ProtoHistory.SUFFIX_BYTES + 1));
        if (!tried.add(full)) {
          continue;
        }
        final Optional<Bytes> leaf = leafFor(storage, full, prefix, location, nodeHash);
        if (leaf.isPresent()) {
          return leaf;
        }
      }
    }
    return Optional.empty();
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
      final Bytes32 nodeHash) {
    final Optional<Bytes> value = valueAt(storage, full);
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
  public void close() {
    // shares the head's storage
  }
}

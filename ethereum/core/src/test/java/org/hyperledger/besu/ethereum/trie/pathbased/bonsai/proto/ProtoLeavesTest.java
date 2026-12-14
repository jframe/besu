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

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.LayeredKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProtoLeavesTest {

  private static final Bytes32 DELETED = Bytes32.fromHexString("0xd7" + "11".repeat(31));
  private static final Bytes32 LIVE = Bytes32.fromHexString("0xdb" + "22".repeat(31));
  private static final Bytes VALUE = Bytes.fromHexString("0xc4830102038080");
  private static final Bytes LOCATION = Bytes.of(0x0d);

  private static final Bytes32 ACCOUNT = Bytes32.fromHexString("0x5a" + "33".repeat(31));
  private static final Bytes32 OTHER_ACCOUNT = Bytes32.fromHexString("0x5b" + "33".repeat(31));
  // slots under storage location 0d, the second one only being inserted by the block
  private static final Bytes32 SLOT = Bytes32.fromHexString("0xd3" + "44".repeat(31));
  private static final Bytes32 NEW_SLOT = Bytes32.fromHexString("0xd9" + "55".repeat(31));
  private static final Bytes SLOT_VALUE =
      Bytes.fromHexString("0x00000000000000000000000000000000000000000000000000000000000004d2");

  @AfterEach
  void clearHints() {
    ProtoLeaves.clearHints();
  }

  @Test
  void buildsAccountLeafFromHint() {
    final SegmentedInMemoryKeyValueStorage flat = accountFlat();
    ProtoLeaves.addHint(LIVE);

    final Bytes leaf = leafAt(LIVE);
    assertThat(ProtoLeaves.fromHint(flat, LOCATION, Bytes32.wrap(Hash.hash(leaf).getBytes())))
        .contains(leaf);
  }

  @Test
  void leafOfAnUnhintedKeyIsNotBuiltFromHints() {
    final SegmentedInMemoryKeyValueStorage flat = accountFlat();
    // a key the block inserts under the same location is no help for the leaf already there
    ProtoLeaves.addHint(Bytes32.fromHexString("0xd0" + "99".repeat(31)));
    ProtoLeaves.addHint(Bytes32.fromHexString("0xe0" + "99".repeat(31)));

    final Bytes32 hash = Bytes32.wrap(Hash.hash(leafAt(LIVE)).getBytes());
    assertThat(ProtoLeaves.fromHint(flat, LOCATION, hash)).isEmpty();
    assertThat(ProtoLeaves.rebuild(flat, LOCATION, hash)).contains(leafAt(LIVE));
  }

  @Test
  void buildsStorageLeafFromHintLikeTheSeek() {
    final SegmentedInMemoryKeyValueStorage flat =
        new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_STORAGE_STORAGE));
    final SegmentedKeyValueStorageTransaction tx = flat.startTransaction();
    tx.put(
        ACCOUNT_STORAGE_STORAGE,
        Bytes.concatenate(ACCOUNT, SLOT).toArrayUnsafe(),
        SLOT_VALUE.toArrayUnsafe());
    // the same slot of another account, which must not be taken for this one's
    tx.put(
        ACCOUNT_STORAGE_STORAGE,
        Bytes.concatenate(OTHER_ACCOUNT, SLOT).toArrayUnsafe(),
        Bytes.fromHexString("0x01").toArrayUnsafe());
    tx.commit();
    final Bytes key = TrieNodeKey.of(Hash.wrap(ACCOUNT), LOCATION);
    final Bytes seekLeaf = ProtoLeaves.rebuild(flat, key, slotLeafHash(SLOT_VALUE)).orElseThrow();

    ProtoLeaves.addHint(OTHER_ACCOUNT, SLOT);
    assertThat(ProtoLeaves.fromHint(flat, key, slotLeafHash(SLOT_VALUE))).isEmpty();
    ProtoLeaves.addHint(ACCOUNT, NEW_SLOT);
    ProtoLeaves.addHint(ACCOUNT, SLOT);
    assertThat(ProtoLeaves.fromHint(flat, key, slotLeafHash(SLOT_VALUE))).contains(seekLeaf);
  }

  @Test
  void clearedHintsBuildNothing() {
    final SegmentedInMemoryKeyValueStorage flat = accountFlat();
    ProtoLeaves.addHint(LIVE);
    ProtoLeaves.clearHints();

    assertThat(
            ProtoLeaves.fromHint(flat, LOCATION, Bytes32.wrap(Hash.hash(leafAt(LIVE)).getBytes())))
        .isEmpty();
  }

  private static SegmentedInMemoryKeyValueStorage accountFlat() {
    final SegmentedInMemoryKeyValueStorage flat =
        new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_INFO_STATE));
    final SegmentedKeyValueStorageTransaction tx = flat.startTransaction();
    tx.put(ACCOUNT_INFO_STATE, LIVE.toArrayUnsafe(), VALUE.toArrayUnsafe());
    tx.commit();
    return flat;
  }

  private static Bytes32 slotLeafHash(final Bytes flatValue) {
    final BytesValueRLPOutput v = new BytesValueRLPOutput();
    v.writeBytes(flatValue.trimLeadingZeros());
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(
        CompactEncoding.encode(CompactEncoding.bytesToPath(SLOT).slice(LOCATION.size())));
    out.writeBytes(v.encoded());
    out.endList();
    return Bytes32.wrap(Hash.hash(out.encoded()).getBytes());
  }

  @Test
  void rebuildsLeafPastAnEntryTheLayerDeleted() {
    final SegmentedInMemoryKeyValueStorage parent =
        new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_INFO_STATE));
    final SegmentedKeyValueStorageTransaction parentTx = parent.startTransaction();
    parentTx.put(ACCOUNT_INFO_STATE, DELETED.toArrayUnsafe(), VALUE.toArrayUnsafe());
    parentTx.put(ACCOUNT_INFO_STATE, LIVE.toArrayUnsafe(), VALUE.toArrayUnsafe());
    parentTx.commit();
    // a state rolled back to before DELETED existed
    final LayeredKeyValueStorage rolled = new LayeredKeyValueStorage(parent);
    final SegmentedKeyValueStorageTransaction tx = rolled.startTransaction();
    tx.remove(ACCOUNT_INFO_STATE, DELETED.toArrayUnsafe());
    tx.commit();

    final Bytes leaf = leafAt(LIVE);
    assertThat(ProtoLeaves.rebuild(rolled, LOCATION, Bytes32.wrap(Hash.hash(leaf).getBytes())))
        .contains(leaf);
  }

  private static Bytes leafAt(final Bytes32 accountHash) {
    final Bytes path = CompactEncoding.bytesToPath(accountHash);
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(CompactEncoding.encode(path.slice(LOCATION.size())));
    out.writeBytes(VALUE);
    out.endList();
    return out.encoded();
  }
}

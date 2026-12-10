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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.LayeredKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class ProtoLeavesTest {

  private static final Bytes32 DELETED = Bytes32.fromHexString("0xd7" + "11".repeat(31));
  private static final Bytes32 LIVE = Bytes32.fromHexString("0xdb" + "22".repeat(31));
  private static final Bytes VALUE = Bytes.fromHexString("0xc4830102038080");
  private static final Bytes LOCATION = Bytes.of(0x0d);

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

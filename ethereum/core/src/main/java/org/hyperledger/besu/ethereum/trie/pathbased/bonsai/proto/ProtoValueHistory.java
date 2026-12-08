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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_STORAGE_HISTORY;

import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.PathBasedWorldStateUpdateAccumulator;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * Value history of the prototype: for each key a block changed, the value it had before the block,
 * under {@code key || block}. The value at block N is the entry of the first change after N, or the
 * head value if there is none.
 */
public final class ProtoValueHistory {
  private ProtoValueHistory() {}

  public static void write(
      final SegmentedKeyValueStorageTransaction transaction,
      final PathBasedWorldStateUpdateAccumulator<?> accumulator,
      final long block) {
    final Bytes blockSuffix = Bytes.ofUnsignedLong(block);
    accumulator
        .getAccountsToUpdate()
        .forEach(
            (address, value) -> {
              final BonsaiAccount prior = (BonsaiAccount) value.getPrior();
              final BonsaiAccount updated = (BonsaiAccount) value.getUpdated();
              if (BonsaiAccount.trieValueEquals(prior, updated)) {
                return;
              }
              transaction.put(
                  PROTO_ACCOUNT_HISTORY,
                  Bytes.concatenate(address.addressHash().getBytes(), blockSuffix).toArrayUnsafe(),
                  prior == null ? new byte[0] : prior.serializeAccount().toArrayUnsafe());
            });
    accumulator
        .getStorageToUpdate()
        .forEach(
            (address, slots) -> {
              final Bytes accountHash = address.addressHash().getBytes();
              for (final var slot : slots.entrySet()) {
                final StorageSlotKey slotKey = slot.getKey();
                final BonsaiValue<UInt256> value = slot.getValue();
                if (value.isUnchanged()) {
                  continue;
                }
                final UInt256 prior = value.getPrior();
                transaction.put(
                    PROTO_STORAGE_HISTORY,
                    Bytes.concatenate(accountHash, slotKey.getSlotHash().getBytes(), blockSuffix)
                        .toArrayUnsafe(),
                    prior == null ? new byte[0] : prior.toMinimalBytes().toArrayUnsafe());
              }
            });
  }

  /** The value {@code key} had at the end of {@code block}, if a later block changed it. */
  public static Optional<Bytes> priorAt(
      final SegmentedKeyValueStorage storage,
      final boolean isStorage,
      final Bytes key,
      final long block) {
    return storage
        .getNearestAfter(
            isStorage ? PROTO_STORAGE_HISTORY : PROTO_ACCOUNT_HISTORY,
            Bytes.concatenate(key, Bytes.ofUnsignedLong(block + 1)))
        .filter(n -> n.key().size() == key.size() + 8 && n.key().slice(0, key.size()).equals(key))
        .flatMap(n -> n.value().map(Bytes::wrap));
  }
}

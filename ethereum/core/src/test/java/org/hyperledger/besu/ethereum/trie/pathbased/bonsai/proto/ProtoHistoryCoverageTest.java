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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_ACCOUNT_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

/**
 * A failed history write must raise the lowest readable block above it. Coverage is checked once
 * per JVM, so this runs only where nothing else has written history: with the prototype off.
 */
class ProtoHistoryCoverageTest {

  @Test
  void failedWriteRaisesTheLowestReadableBlock() {
    assumeTrue(
        !ProtoConfig.VALUE_HISTORY
            && !ProtoConfig.NODE_HISTORY_ON
            && ProtoConfig.ASYNC_HISTORY_THREADS == 0,
        "history is written by other tests in this JVM");
    final SegmentedInMemoryKeyValueStorage db =
        spy(
            new SegmentedInMemoryKeyValueStorage(
                List.of(PROTO_ACCOUNT_HISTORY, PROTO_NODE_HISTORY)));
    final AtomicBoolean failNext = new AtomicBoolean();
    doAnswer(
            inv -> {
              if (failNext.getAndSet(false)) {
                final SegmentedKeyValueStorageTransaction tx =
                    mock(SegmentedKeyValueStorageTransaction.class);
                doThrow(new StorageException("disk")).when(tx).commit();
                return tx;
              }
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();

    // the first block after startup on an empty database starts coverage
    ProtoHistory.submit(db, new BlockHeaderTestFixture().number(5).buildHeader(), null, null);
    assertThat(ProtoHistory.lowestReadable(db)).isEqualTo(4);
    ProtoHistory.submit(db, new BlockHeaderTestFixture().number(6).buildHeader(), null, null);
    assertThat(ProtoHistory.lowestReadable(db)).isEqualTo(4);

    failNext.set(true);
    assertThatThrownBy(
            () ->
                ProtoHistory.submit(
                    db, new BlockHeaderTestFixture().number(7).buildHeader(), null, null))
        .isInstanceOf(StorageException.class);
    // a read at block 7 needs no history of block 7, one at 6 does
    assertThat(ProtoHistory.lowestReadable(db)).isEqualTo(7);

    ProtoHistory.submit(db, new BlockHeaderTestFixture().number(8).buildHeader(), null, null);
    assertThat(ProtoHistory.lowestReadable(db)).isEqualTo(7);
  }
}

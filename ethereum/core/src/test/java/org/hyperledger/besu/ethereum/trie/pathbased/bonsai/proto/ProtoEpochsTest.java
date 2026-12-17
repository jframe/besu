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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_ACCOUNT_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_STORAGE_HISTORY;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoEpochs.Table;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBMetricsFactory;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfigurationBuilder;
import org.hyperledger.besu.plugin.services.storage.rocksdb.segmented.OptimisticRocksDBColumnarKeyValueStorage;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.BooleanSupplier;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Sealed epochs of node and value history. The prototype's settings are read once per JVM, so this
 * only runs when it is the first to load them: run it on its own with {@code --tests
 * ProtoEpochsTest}.
 */
class ProtoEpochsTest {

  static {
    System.setProperty("besu.proto.nodeHistory", "diff");
    System.setProperty("besu.proto.sealedEpochs", "10");
    System.setProperty("besu.proto.valueHistory", "true");
    System.setProperty("besu.proto.sealedValues", "true");
    // value epoch 0 is blocks 0 to 19, two node epochs
    System.setProperty("besu.proto.valueEpochGroup", "2");
  }

  private static final Bytes NODE = Bytes.of(1, 2, 3);
  private static final Bytes OTHER = Bytes.of(1, 2);
  private static final Bytes TAG = Bytes.of(0xaa, 0xaa, 0xaa, 0xaa);
  private static final Bytes FORK = Bytes.of(0xbb, 0xbb, 0xbb, 0xbb);
  private static final Bytes ACCOUNT = Bytes.repeat((byte) 0x11, 32);
  private static final Bytes ACCOUNT_NEXT = Bytes.repeat((byte) 0x12, 32);
  private static final Bytes SLOT = Bytes.concatenate(ACCOUNT, Bytes.repeat((byte) 0x33, 32));

  @TempDir Path tempDir;
  // RocksDB, for its bytewise key order and the prefix options sealed epochs open it with
  private SegmentedKeyValueStorage db;

  @BeforeEach
  void open() {
    db =
        new OptimisticRocksDBColumnarKeyValueStorage(
            new RocksDBConfigurationBuilder().databaseDir(tempDir.resolve("database")).build(),
            List.of(
                KeyValueSegmentIdentifier.DEFAULT,
                PROTO_ACCOUNT_HISTORY,
                PROTO_STORAGE_HISTORY,
                PROTO_NODE_HISTORY),
            List.of(),
            new NoOpMetricsSystem(),
            RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
  }

  @AfterEach
  void close() throws IOException {
    db.close();
  }

  @Test
  void boundsMapBlocksToTheEpochThatHoldsThem() {
    final ProtoEpochs.Bounds b = new ProtoEpochs.Bounds(new long[] {0}).open(100).open(250);
    assertThat(b.epoch(0)).isZero();
    assertThat(b.epoch(99)).isZero();
    assertThat(b.epoch(100)).isEqualTo(1);
    assertThat(b.epoch(249)).isEqualTo(1);
    assertThat(b.epoch(250)).isEqualTo(2);
    assertThat(b.epoch(1_000_000)).isEqualTo(2);
    assertThat(b.end(0)).isEqualTo(99);
    assertThat(b.end(1)).isEqualTo(249);
    assertThat(b.end(2)).isEqualTo(-1);
    assertThat(ProtoEpochs.Bounds.decode(b.encode()).starts()).containsExactly(0, 100, 250);
  }

  @Test
  void spansGroupShortEpochsUntilTheyCoverTheSpanLength() {
    final long[] starts = {0, 40, 90, 100, 160, 300, 310};
    assertThat(ProtoEpochs.Bounds.spansOf(starts, 100)).containsExactly(0, 0, 0, 1, 1, 2, 2);
    assertThat(ProtoEpochs.Bounds.spansOf(new long[] {0, 100, 200}, 100)).containsExactly(0, 1, 2);
  }

  @Test
  void sealKeepsCanonicalRowsAndReadsWalkBothRanges() throws InterruptedException {
    assumeTrue(ProtoEpochs.on() && ProtoConfig.NODE_HISTORY_ON);
    ProtoEpochs.install(db, (block, tag) -> tag.equals(TAG), OptionalLong::empty);
    put(NODE, 3, TAG, 3);
    put(NODE, 15, TAG, 15);
    put(NODE, 16, FORK, 99);
    put(NODE, 27, TAG, 27);
    put(OTHER, 4, TAG, 4);

    // epoch 1 ends at block 19, so a head 512 blocks on seals epochs 0 and 1 but not 2
    sealThroughEpoch1();
    assertThat(ProtoEpochs.sealedThrough(db)).isEqualTo(1);

    assertThat(walk(NODE, 0, 1)).containsExactly("3 sealed 3", "15 sealed 15", "27 live 27");
    assertThat(walk(NODE, 15, 1)).containsExactly("27 live 27");
    assertThat(walk(OTHER, 0, 1)).containsExactly("4 sealed 4");
    // the sealed epochs' live rows are gone, fork included, and epoch 2's are kept
    assertThat(walk(NODE, 0, -1)).containsExactly("27 live 27");
  }

  @Test
  void valueHistorySealsWithTheLastNodeEpochOfItsGroup() throws InterruptedException {
    assumeTrue(ProtoEpochs.valuesSealed());
    ProtoEpochs.install(db, (block, tag) -> tag.equals(TAG), OptionalLong::empty);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 3, TAG, 3);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 12, FORK, 99);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 15, TAG, 15);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 27, TAG, 27);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT_NEXT, 5, TAG, 5);
    putValue(PROTO_STORAGE_HISTORY, SLOT, 8, TAG, 8);
    putValue(PROTO_STORAGE_HISTORY, SLOT, 21, TAG, 21);

    // node epoch 0 alone leaves value epoch 0 live
    ProtoEpochs.afterWrite(9 + 512);
    for (int i = 0; i < 200 && ProtoEpochs.sealedThrough(db) < 0; i++) {
      Thread.sleep(10);
    }
    Thread.sleep(200);
    assertThat(ProtoEpochs.sealedThrough(db, Table.ACCOUNTS)).isEqualTo(-1);

    sealThroughEpoch1();
    assertThat(ProtoEpochs.sealedThrough(db, Table.ACCOUNTS)).isZero();
    assertThat(ProtoEpochs.sealedThrough(db, Table.STORAGE)).isZero();

    assertThat(walk(Table.ACCOUNTS, ACCOUNT, 0, 0))
        .containsExactly("3 sealed 3", "15 sealed 15", "27 live 27");
    assertThat(walk(Table.ACCOUNTS, ACCOUNT, 3, 0)).containsExactly("15 sealed 15", "27 live 27");
    assertThat(walk(Table.ACCOUNTS, ACCOUNT_NEXT, 0, 0)).containsExactly("5 sealed 5");
    assertThat(walk(Table.STORAGE, SLOT, 0, 0)).containsExactly("8 sealed 8", "21 live 21");
    // the fork row was dropped by the seal, and value epoch 1 is still live
    assertThat(walk(Table.ACCOUNTS, ACCOUNT, 0, -1)).containsExactly("27 live 27");
  }

  @Test
  void firstKeyInEpochReadsKeysInOrderWithoutTheEpoch() {
    assumeTrue(ProtoEpochs.valuesSealed());
    ProtoEpochs.install(db, (block, tag) -> true, OptionalLong::empty);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT_NEXT, 5, TAG, 5);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 3, TAG, 3);
    putValue(PROTO_ACCOUNT_HISTORY, ACCOUNT, 23, TAG, 23);

    final Bytes first =
        ProtoEpochs.firstKeyInEpoch(db, Table.ACCOUNTS, 0, true, Bytes.of(0x11)).orElseThrow();
    assertThat(first.slice(0, 32)).isEqualTo(ACCOUNT);
    assertThat(first.slice(32, 4).toLong()).isEqualTo(3);
    // past every row of the first account: the next account in the same epoch, not epoch 1's row
    final Bytes next =
        ProtoEpochs.firstKeyInEpoch(
                db,
                Table.ACCOUNTS,
                0,
                true,
                Bytes.concatenate(ACCOUNT, Bytes.repeat((byte) 0xff, 9)))
            .orElseThrow();
    assertThat(next.slice(0, 32)).isEqualTo(ACCOUNT_NEXT);
    assertThat(
            ProtoEpochs.firstKeyInEpoch(
                db,
                Table.ACCOUNTS,
                0,
                true,
                Bytes.concatenate(ACCOUNT_NEXT, Bytes.repeat((byte) 0xff, 9))))
        .isEmpty();
  }

  @Test
  void restartMovesEachTablesMarkerOnItsOwn() {
    assumeTrue(ProtoEpochs.valuesSealed());
    ProtoEpochs.install(db, (block, tag) -> true, OptionalLong::empty);
    // epoch 0's node rows were sealed and their marker moved, then the account ingest went in and
    // the node stopped before the account marker moved; storage had nothing to seal
    final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    tx.put(
        PROTO_ACCOUNT_HISTORY,
        "proto-sealed-through".getBytes(UTF_8),
        Bytes.ofUnsignedLong(0).toArray());
    final Bytes live = ProtoEpochs.liveValueKey(ACCOUNT, 3, TAG);
    final byte[] sealed = live.slice(0, live.size() - 4).toArray();
    sealed[0] &= 0x7f;
    tx.put(PROTO_ACCOUNT_HISTORY, sealed, new byte[] {0, 3});
    tx.commit();

    ProtoEpochs.install(db, (block, tag) -> true, OptionalLong::empty);

    assertThat(ProtoEpochs.sealedThrough(db, Table.NODES)).isZero();
    assertThat(ProtoEpochs.sealedThrough(db, Table.ACCOUNTS)).isZero();
    assertThat(ProtoEpochs.sealedThrough(db, Table.STORAGE)).isEqualTo(-1);
    assertThat(walk(Table.ACCOUNTS, ACCOUNT, 0, 0)).containsExactly("3 sealed 3");
  }

  @Test
  void firstRowOfANodeInEachSpanIsStoredWhole() {
    assumeTrue(ProtoEpochs.on());
    final Bytes a = Bytes.of(1, 2);
    final Bytes b = Bytes.of(1, 3);
    assertThat(ProtoEpochs.firstInSpan(a, 100)).isTrue();
    assertThat(ProtoEpochs.firstInSpan(a, 101)).isFalse();
    assertThat(ProtoEpochs.firstInSpan(b, 102)).isTrue();
    // with fixed epochs a span is an epoch: the next starts afresh, a late write is stored whole
    assertThat(ProtoEpochs.firstInSpan(a, 110)).isTrue();
    assertThat(ProtoEpochs.firstInSpan(a, 105)).isTrue();
    assertThat(ProtoEpochs.firstInSpan(a, 111)).isFalse();
  }

  @Test
  void restartFinishesASealACrashInterrupted() {
    assumeTrue(ProtoEpochs.on() && ProtoConfig.NODE_HISTORY_ON);
    ProtoEpochs.install(db, (block, tag) -> true, OptionalLong::empty);
    put(NODE, 3, TAG, 3);
    // the sealed copy of epoch 0 went in, then the node stopped before the marker moved
    final Bytes live = ProtoEpochs.liveKey(NODE, 3, TAG);
    final byte[] sealed = live.slice(0, live.size() - 4).toArray();
    sealed[0] &= 0x7f;
    final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    tx.put(PROTO_NODE_HISTORY, sealed, new byte[] {0, 3});
    tx.commit();

    ProtoEpochs.install(db, (block, tag) -> true, OptionalLong::empty);

    assertThat(ProtoEpochs.sealedThrough(db)).isZero();
    assertThat(walk(NODE, 0, 0)).containsExactly("3 sealed 3");
    assertThat(walk(NODE, 0, -1)).isEmpty();
  }

  // seals node epochs 0 and 1, and so value epoch 0, and waits until their live rows are deleted
  private void sealThroughEpoch1() throws InterruptedException {
    ProtoEpochs.afterWrite(19 + 512);
    final BooleanSupplier done =
        () ->
            !ProtoEpochs.valuesSealed()
                ? ProtoEpochs.sealedThrough(db) >= 1
                : ProtoEpochs.sealedThrough(db, Table.STORAGE) >= 0;
    for (int i = 0; i < 200 && !done.getAsBoolean(); i++) {
      Thread.sleep(10);
    }
    // the live rows go after the last marker moves
    Thread.sleep(200);
  }

  private void putValue(
      final SegmentIdentifier segment,
      final Bytes key,
      final long block,
      final Bytes tag,
      final int value) {
    final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    tx.put(
        segment,
        ProtoEpochs.liveValueKey(key, block, tag).toArrayUnsafe(),
        new byte[] {0, (byte) value});
    tx.commit();
  }

  private List<String> walk(
      final Table table, final Bytes key, final long after, final long through) {
    final List<String> rows = new ArrayList<>();
    ProtoEpochs.walk(
        db,
        table,
        key,
        after,
        through,
        40,
        (block, tag, value) -> {
          rows.add(block + (tag == null ? " sealed " : " live ") + value[1]);
          return true;
        });
    return rows;
  }

  private void put(final Bytes node, final long block, final Bytes tag, final int value) {
    final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    tx.put(
        PROTO_NODE_HISTORY,
        ProtoEpochs.liveKey(node, block, tag).toArrayUnsafe(),
        new byte[] {0, (byte) value});
    tx.commit();
  }

  private List<String> walk(final Bytes node, final long after, final long through) {
    final List<String> rows = new ArrayList<>();
    ProtoEpochs.walk(
        db,
        node,
        after,
        through,
        40,
        (block, tag, value) -> {
          rows.add(block + (tag == null ? " sealed " : " live ") + value[1]);
          return true;
        });
    return rows;
  }
}

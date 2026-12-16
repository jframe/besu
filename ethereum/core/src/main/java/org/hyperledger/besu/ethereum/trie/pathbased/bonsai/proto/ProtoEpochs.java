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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_ACCOUNT_HISTORY;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.PROTO_NODE_HISTORY;

import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SortedWriter;

import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Node history in sealed epochs, all in {@code PROTO_NODE_HISTORY}. Keys are {@code e(2) ‖ hash4 ‖
 * nodeKey ‖ 0x10 ‖ blockInEpoch(4)}, plus the block hash tag on live rows, whose epoch has the top
 * bit set so they sort after every sealed row. Once an epoch is final it is copied, canonical rows
 * only and without the tag, into the sealed range as one sorted file that lands at the bottom
 * level, and its live rows are deleted. With {@code besu.proto.epochBytes} an epoch also ends once
 * that many history bytes were written in it, so the live range stays small as blocks get heavier;
 * the epochs' first blocks are then stored.
 */
public final class ProtoEpochs {
  private static final Logger LOG = LoggerFactory.getLogger(ProtoEpochs.class);
  public static final long BLOCKS = ProtoConfig.SEALED_EPOCH_BLOCKS;
  private static final long EPOCH_BYTES = Long.getLong("besu.proto.epochBytes", 0L);
  private static final int LIVE = 0x8000;
  // Bonsai's layer limit, the deepest roll back we do
  private static final long SEAL_DISTANCE = 512;
  private static final byte[] SEALED_THROUGH =
      Bytes.wrap("proto-sealed-through".getBytes(UTF_8)).toArrayUnsafe();
  private static final byte[] EPOCH_BLOCKS =
      Bytes.wrap("proto-epoch-blocks".getBytes(UTF_8)).toArrayUnsafe();
  private static final byte[] EPOCH_STARTS =
      Bytes.wrap("proto-epoch-starts".getBytes(UTF_8)).toArrayUnsafe();
  private static final byte[] COVERAGE_LOW =
      Bytes.wrap("proto-coverage-low".getBytes(UTF_8)).toArrayUnsafe();

  /** A history row: its block, its tag (null when sealed), and its value. */
  @FunctionalInterface
  public interface RowVisitor {
    boolean visit(long block, Bytes tag, byte[] value);
  }

  private static volatile SegmentedKeyValueStorage storage;
  private static volatile ProtoHistory.Canonical canonical;
  private static volatile Supplier<OptionalLong> finalized;
  // the newest sealed epoch, or -1
  private static volatile long sealedThrough = -1;
  private static final AtomicBoolean SEALING = new AtomicBoolean();
  private static final ExecutorService SEALER =
      Executors.newSingleThreadExecutor(
          r -> {
            final Thread t = new Thread(r, "proto-sealer");
            t.setDaemon(true);
            return t;
          });
  // open history snapshots by how many seal markers had moved when they were taken
  private static final IdentityHashMap<SnappedKeyValueStorage, Long> SNAPSHOTS =
      new IdentityHashMap<>();
  private static long markerMoves;
  // byte-sized epochs only: their first blocks, and the bytes written since the newest one opened
  private static volatile Bounds bounds = new Bounds(new long[] {0});
  private static final AtomicLong OPEN_BYTES = new AtomicLong();

  /**
   * The first block of each epoch so far, ascending; the last epoch is still open. A span is a run
   * of epochs at least {@link #BLOCKS} long, so short epochs don't each add a full copy per node.
   */
  record Bounds(long[] starts, int[] spans) {
    Bounds(final long[] starts) {
      this(starts, spansOf(starts, BLOCKS));
    }

    static int[] spansOf(final long[] starts, final long spanBlocks) {
      final int[] spans = new int[starts.length];
      long spanStart = starts[0];
      for (int i = 1; i < starts.length; i++) {
        final boolean opens = starts[i] - spanStart >= spanBlocks;
        spans[i] = spans[i - 1] + (opens ? 1 : 0);
        if (opens) {
          spanStart = starts[i];
        }
      }
      return spans;
    }

    int span(final int e) {
      return spans[e];
    }

    int epoch(final long block) {
      final int at = Arrays.binarySearch(starts, block);
      return at >= 0 ? at : -at - 2;
    }

    long start(final int e) {
      return starts[e];
    }

    /** The epoch's last block, or -1 while it is still open. */
    long end(final int e) {
      return e + 1 < starts.length ? starts[e + 1] - 1 : -1;
    }

    long newest() {
      return starts[starts.length - 1];
    }

    Bounds open(final long block) {
      final long[] next = Arrays.copyOf(starts, starts.length + 1);
      next[starts.length] = block;
      return new Bounds(next);
    }

    byte[] encode() {
      final byte[] out = new byte[starts.length * 8];
      for (int i = 0; i < starts.length; i++) {
        System.arraycopy(Bytes.ofUnsignedLong(starts[i]).toArrayUnsafe(), 0, out, i * 8, 8);
      }
      return out;
    }

    static Bounds decode(final byte[] in) {
      final long[] starts = new long[in.length / 8];
      for (int i = 0; i < starts.length; i++) {
        starts[i] = Bytes.wrap(in, i * 8, 8).toLong();
      }
      return new Bounds(starts);
    }
  }

  private ProtoEpochs() {}

  public static boolean on() {
    return BLOCKS > 0;
  }

  /**
   * Checks the database matches the epoch length, repairs a seal a crash interrupted, and lets the
   * sealer run with the chain's canonical check.
   */
  public static synchronized void install(
      final SegmentedKeyValueStorage db,
      final ProtoHistory.Canonical isCanonical,
      final Supplier<OptionalLong> finalizedBlock) {
    if (!on() || !ProtoConfig.NODE_HISTORY_ON) {
      return;
    }
    final Optional<Long> stored =
        db.get(PROTO_ACCOUNT_HISTORY, EPOCH_BLOCKS).map(v -> Bytes.wrap(v).toLong());
    if (stored.isEmpty()) {
      if (db.get(PROTO_ACCOUNT_HISTORY, COVERAGE_LOW).isPresent()) {
        throw new IllegalStateException(
            "proto history was written without sealed epochs, resync to turn them on");
      }
      putLong(db, EPOCH_BLOCKS, BLOCKS);
    } else if (stored.get() != BLOCKS) {
      throw new IllegalStateException(
          "proto history uses epochs of " + stored.get() + " blocks, not " + BLOCKS);
    }
    final Optional<byte[]> starts = db.get(PROTO_ACCOUNT_HISTORY, EPOCH_STARTS);
    if (EPOCH_BYTES > 0) {
      if (starts.isPresent()) {
        bounds = Bounds.decode(starts.get());
      } else if (stored.isPresent()) {
        throw new IllegalStateException(
            "proto history uses epochs of fixed length, resync to size them by bytes");
      } else {
        putBytes(db, EPOCH_STARTS, bounds.encode());
      }
    } else if (starts.isPresent()) {
      throw new IllegalStateException(
          "proto history uses epochs sized by bytes, set besu.proto.epochBytes");
    }
    long through =
        db.get(PROTO_ACCOUNT_HISTORY, SEALED_THROUGH).map(v -> Bytes.wrap(v).toLong()).orElse(-1L);
    // a crash after the ingest, before the marker moved: the sealed rows are already in
    if (through + 1 < LIVE - 1
        && hasAny(db, epochKey((int) through + 1), epochKey((int) through + 2))) {
      through++;
      putLong(db, SEALED_THROUGH, through);
      LOG.info("proto epoch {} was sealed before a crash, marker moved", through);
    }
    if (through >= 0) {
      // a crash before the live rows went, or fork rows written into a sealed epoch later
      db.deleteRange(PROTO_NODE_HISTORY, epochKey(LIVE), epochKey(LIVE | (int) (through + 1)));
    }
    sealedThrough = through;
    storage = db;
    canonical = isCanonical;
    finalized = finalizedBlock;
    LOG.info(
        "proto sealed epochs of at most {} blocks and {} bytes, sealed through epoch {}",
        BLOCKS,
        EPOCH_BYTES > 0 ? EPOCH_BYTES : "any",
        through);
  }

  // nodes already written in the newest span, so their first row there can be stored whole
  private static final long FIRST_NODES = Long.getLong("besu.proto.epochFirstNodes", 64_000_000L);

  private record Written(int span, BloomFilter<byte[]> nodes) {}

  private static final AtomicReference<Written> WRITTEN =
      new AtomicReference<>(new Written(-1, null));

  /**
   * Whether this is the node's first row in the block's span, so it should be stored whole: a read
   * walking forward then stops by the next span the node changed in. A wrong "no" from the bloom
   * only stores a diff, so reads stay correct.
   */
  public static boolean firstInSpan(final Bytes nodeKey, final long block) {
    final int s = span(epoch(block));
    Written w = WRITTEN.get();
    if (w.span() < s) {
      final Written next =
          new Written(s, BloomFilter.create(Funnels.byteArrayFunnel(), FIRST_NODES, 0.01));
      w = WRITTEN.compareAndSet(w, next) ? next : WRITTEN.get();
    }
    // a late write to an older span: storing it whole is always correct
    if (w.span() != s) {
      return true;
    }
    return w.nodes().put(nodeKey.toArrayUnsafe());
  }

  public static int epoch(final long block) {
    final long e = EPOCH_BYTES > 0 ? bounds.epoch(block) : block / BLOCKS;
    if (e >= LIVE - 1) {
      throw new IllegalStateException("block " + block + " is past the last epoch");
    }
    return (int) e;
  }

  static int span(final int e) {
    return EPOCH_BYTES > 0 ? bounds.span(e) : e;
  }

  static long start(final int e) {
    return EPOCH_BYTES > 0 ? bounds.start(e) : e * BLOCKS;
  }

  /** The epoch's last block, or -1 while it may still grow. */
  static long end(final int e) {
    return EPOCH_BYTES > 0 ? bounds.end(e) : (e + 1) * BLOCKS - 1;
  }

  /**
   * Before a block's history is queued, in block order: opens a new epoch at the block once the
   * newest one has its bytes or its blocks. Stored first, so no row lands in an epoch a restart
   * wouldn't know.
   */
  public static synchronized void beforeSubmit(
      final SegmentedKeyValueStorage db, final long block) {
    if (EPOCH_BYTES <= 0) {
      return;
    }
    final Bounds b = bounds;
    final long newest = b.newest();
    if (block <= newest
        || (OPEN_BYTES.get() < EPOCH_BYTES && block - newest < BLOCKS)
        || b.starts().length >= LIVE - 1) {
      return;
    }
    final Bounds next = b.open(block);
    putBytes(db, EPOCH_STARTS, next.encode());
    bounds = next;
    LOG.info(
        "proto epoch {} opens at block {}, the last one took {} bytes",
        next.starts().length - 1,
        block,
        OPEN_BYTES.getAndSet(0));
  }

  /** History bytes written, counted toward the newest epoch; a restart starts the count again. */
  public static void wrote(final long bytes) {
    if (EPOCH_BYTES > 0) {
      OPEN_BYTES.addAndGet(bytes);
    }
  }

  private static byte[] epochKey(final int e) {
    return new byte[] {(byte) (e >>> 8), (byte) e};
  }

  // FNV-1a: fixed for the life of the data, so the bloom prefix never changes meaning
  static int hash4(final Bytes nodeKey) {
    int h = 0x811c9dc5;
    for (int i = 0; i < nodeKey.size(); i++) {
      h ^= nodeKey.get(i) & 0xff;
      h *= 0x01000193;
    }
    return h;
  }

  /** {@code e ‖ hash4 ‖ nodeKey ‖ 0x10}, with the live bit on the epoch when {@code live}. */
  static Bytes prefix(final int e, final boolean live, final Bytes nodeKey) {
    final int h = hash4(nodeKey);
    final int ep = live ? e | LIVE : e;
    return Bytes.concatenate(
        Bytes.of(
            (byte) (ep >>> 8),
            (byte) ep,
            (byte) (h >>> 24),
            (byte) (h >>> 16),
            (byte) (h >>> 8),
            (byte) h),
        nodeKey,
        ProtoHistory.NODE_SEPARATOR);
  }

  public static Bytes liveKey(final Bytes nodeKey, final long block, final Bytes tag) {
    final int e = epoch(block);
    return Bytes.concatenate(prefix(e, true, nodeKey), Bytes.ofUnsignedInt(block - start(e)), tag);
  }

  public static long sealedThrough(final SegmentedKeyValueStorage db) {
    return db.get(PROTO_ACCOUNT_HISTORY, SEALED_THROUGH)
        .map(v -> Bytes.wrap(v).toLong())
        .orElse(-1L);
  }

  /**
   * Visits the node's history rows after block {@code after}, oldest first, epoch by epoch up to
   * the epoch of {@code head}, while the visitor returns true. Epochs up to {@code through} are
   * read from the sealed range, later ones from the live range.
   */
  public static void walk(
      final SegmentedKeyValueStorage db,
      final Bytes nodeKey,
      final long after,
      final long through,
      final long head,
      final RowVisitor visitor) {
    final int first = epoch(after + 1);
    final int last = epoch(Math.max(head, after + 1));
    final boolean[] stop = new boolean[1];
    for (int e = first; e <= last && !stop[0]; e++) {
      final boolean live = e > through;
      final Bytes prefix = prefix(e, live, nodeKey);
      final int keySize = prefix.size() + (live ? 8 : 4);
      final long base = start(e);
      final long from = e == first ? after + 1 - base : 0;
      final byte[] start = Bytes.concatenate(prefix, Bytes.ofUnsignedInt(from)).toArrayUnsafe();
      final byte[] end = Bytes.concatenate(prefix, Bytes.repeat((byte) 0xff, 9)).toArrayUnsafe();
      final int at = prefix.size();
      db.visitFrom(
          PROTO_NODE_HISTORY,
          start,
          end,
          (k, v) -> {
            // another node's key that shares this one's prefix bytes
            if (k.length != keySize) {
              return true;
            }
            final long block =
                base
                    + (((k[at] & 0xffL) << 24)
                        | ((k[at + 1] & 0xffL) << 16)
                        | ((k[at + 2] & 0xffL) << 8)
                        | (k[at + 3] & 0xffL));
            final Bytes tag = live ? Bytes.wrap(k, at + 4, 4) : null;
            if (!visitor.visit(block, tag, v)) {
              stop[0] = true;
              return false;
            }
            return true;
          });
    }
  }

  /** Registers a history snapshot taken now, so a file drop waits for it to close. */
  public static void opened(final SnappedKeyValueStorage snapshot) {
    synchronized (SNAPSHOTS) {
      SNAPSHOTS.put(snapshot, markerMoves);
    }
  }

  public static void closed(final SnappedKeyValueStorage snapshot) {
    synchronized (SNAPSHOTS) {
      SNAPSHOTS.remove(snapshot);
      SNAPSHOTS.notifyAll();
    }
  }

  /** After a block's history is written: seals the next epoch in the background once it's final. */
  public static void afterWrite(final long head) {
    if (storage == null || !ready(head) || !SEALING.compareAndSet(false, true)) {
      return;
    }
    SEALER.execute(
        () -> {
          try {
            while (ready(head)) {
              seal(storage, (int) (sealedThrough + 1));
            }
          } catch (final RuntimeException e) {
            LOG.error("proto seal of epoch {} failed", sealedThrough + 1, e);
          } finally {
            SEALING.set(false);
          }
        });
  }

  private static boolean ready(final long head) {
    final int next = (int) (sealedThrough + 1);
    final long end = end(next);
    if (end < 0 || head < end + SEAL_DISTANCE) {
      return false;
    }
    final OptionalLong fin = finalized.get();
    if (fin.isPresent() && fin.getAsLong() < end) {
      return false;
    }
    return !ProtoHistory.anyQueued(start(next), end);
  }

  private static void seal(final SegmentedKeyValueStorage db, final int e) {
    final long started = System.nanoTime();
    final long base = start(e);
    final byte[] from = epochKey(LIVE | e);
    final byte[] to = epochKey(LIVE | (e + 1));
    final long[] kept = new long[2];
    final long[] dropped = new long[1];
    final SortedWriter writer = db.startSortedWriter(PROTO_NODE_HISTORY);
    try {
      db.visitFrom(
          PROTO_NODE_HISTORY,
          from,
          to,
          (k, v) -> {
            final int at = k.length - 8;
            final long block =
                base
                    + (((k[at] & 0xffL) << 24)
                        | ((k[at + 1] & 0xffL) << 16)
                        | ((k[at + 2] & 0xffL) << 8)
                        | (k[at + 3] & 0xffL));
            if (!canonical.isCanonical(block, Bytes.wrap(k, at + 4, 4))) {
              dropped[0]++;
              return true;
            }
            // without the tag and the live bit: sealed rows are canonical and sort first
            final byte[] sealed = Arrays.copyOf(k, k.length - 4);
            sealed[0] &= 0x7f;
            writer.put(sealed, v);
            kept[0]++;
            kept[1] += sealed.length + v.length;
            return true;
          });
      writer.commit();
    } catch (final RuntimeException ex) {
      writer.rollback();
      throw ex;
    }
    final long ingested = System.nanoTime();
    putLong(db, SEALED_THROUGH, e);
    final long generation;
    synchronized (SNAPSHOTS) {
      generation = ++markerMoves;
    }
    sealedThrough = e;
    // a range delete is a write, so open snapshots still see the rows
    db.deleteRange(PROTO_NODE_HISTORY, from, to);
    awaitSnapshotsBefore(generation);
    // dropping files is not seen by snapshots, so it waits for those taken before the marker moved
    db.deleteFilesInRange(PROTO_NODE_HISTORY, from, to);
    LOG.info(
        "proto sealed epoch {} (blocks {} to {}): rows kept={} dropped={} bytes={} ingest {} ms,"
            + " total {} ms",
        e,
        base,
        end(e),
        kept[0],
        dropped[0],
        kept[1],
        TimeUnit.NANOSECONDS.toMillis(ingested - started),
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
  }

  private static void awaitSnapshotsBefore(final long generation) {
    synchronized (SNAPSHOTS) {
      try {
        while (SNAPSHOTS.values().stream().anyMatch(g -> g < generation)) {
          SNAPSHOTS.wait(1000);
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static boolean hasAny(
      final SegmentedKeyValueStorage db, final byte[] from, final byte[] to) {
    final boolean[] found = new boolean[1];
    db.visitFrom(
        PROTO_NODE_HISTORY,
        from,
        to,
        (k, v) -> {
          found[0] = true;
          return false;
        });
    return found[0];
  }

  private static void putBytes(
      final SegmentedKeyValueStorage db, final byte[] key, final byte[] value) {
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(PROTO_ACCOUNT_HISTORY, key, value);
    tx.commit();
  }

  private static void putLong(
      final SegmentedKeyValueStorage db, final byte[] key, final long value) {
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(PROTO_ACCOUNT_HISTORY, key, Bytes.ofUnsignedLong(value).toArrayUnsafe());
    tx.commit();
  }
}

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

/**
 * Throwaway switches for the unified Bonsai storage format prototypes, set as system properties.
 */
public final class ProtoConfig {
  /** Write prior account and slot values keyed by key and block. */
  public static final boolean VALUE_HISTORY = Boolean.getBoolean("besu.proto.valueHistory");

  /** off, full or diff: write prior trie nodes keyed by node key and block. */
  public static final String NODE_HISTORY = System.getProperty("besu.proto.nodeHistory", "off");

  /** Deepest trie location with node history, or -1 for every depth. */
  public static final int NODE_HISTORY_DEPTH =
      Integer.getInteger("besu.proto.nodeHistoryDepth", -1);

  /** Keep leaves out of the trie store and rebuild them from the flat DB. */
  public static final boolean LEAFLESS = Boolean.getBoolean("besu.proto.leafless");

  /** With the leafless trie, keep which key a leaf held when another node replaces it. */
  public static final boolean LEAF_KEYS = LEAFLESS && Boolean.getBoolean("besu.proto.leafKeys");

  /** Store only the changed keys in a trie log. */
  public static final boolean SLIM_TRIE_LOG = Boolean.getBoolean("besu.proto.slimTrieLog");

  /** Serve queries below head from the history tables. */
  public static final boolean HISTORY_READS =
      VALUE_HISTORY && !Boolean.getBoolean("besu.proto.noHistoryReads");

  /** Serve a block whose state Bonsai still caches in memory from that cache, not history. */
  public static final boolean CACHED_LAYERS =
      !"false".equals(System.getProperty("besu.proto.cachedLayers"));

  /** Threads writing history off the import thread, or 0 to write it inline. */
  public static final int ASYNC_HISTORY_THREADS = Integer.getInteger("besu.proto.asyncHistory", 0);

  /** Blocks per sealed epoch of node history, or 0 for the unsealed layout. */
  public static final long SEALED_EPOCH_BLOCKS = Long.getLong("besu.proto.sealedEpochs", 0L);

  public static final boolean NODE_HISTORY_ON = !"off".equals(NODE_HISTORY);
  public static final boolean NODE_HISTORY_DIFF = "diff".equals(NODE_HISTORY);

  /** Seal account and storage value history too, in groups of node history epochs. */
  public static final boolean SEALED_VALUES =
      VALUE_HISTORY
          && NODE_HISTORY_ON
          && SEALED_EPOCH_BLOCKS > 0
          && Boolean.getBoolean("besu.proto.sealedValues");

  /** Node history epochs per value history epoch, so deep value reads visit few epochs. */
  public static final int VALUE_EPOCH_GROUP =
      Math.max(1, Integer.getInteger("besu.proto.valueEpochGroup", 16));

  public static final boolean TRIE_STRATEGY = LEAFLESS || NODE_HISTORY_ON;

  private ProtoConfig() {}
}

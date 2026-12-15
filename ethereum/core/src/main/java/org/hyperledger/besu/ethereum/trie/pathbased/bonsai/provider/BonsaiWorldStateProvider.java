/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.MissingCodeException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.PathBasedWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache.BonsaiWorldStateCacheManager;
import org.hyperledger.besu.ethereum.worldstate.ExtraStorageConfiguration;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.plugin.ServiceManager;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.Optional;

import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

public class BonsaiWorldStateProvider extends PathBasedWorldStateProvider {

  private static final Logger LOG = LoggerFactory.getLogger(BonsaiWorldStateProvider.class);

  private final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader;
  private final Optional<Long> amsterdamMilestone;
  private BonsaiCodeCache protoCodeCache;
  private volatile CodeFetcher codeFetcher = codeHash -> Optional.empty();

  public BonsaiWorldStateProvider(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final Blockchain blockchain,
      final ExtraStorageConfiguration extraStorageConfiguration,
      final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader,
      final ServiceManager pluginContext,
      final EvmConfiguration evmConfiguration,
      final BonsaiCodeCache codeCache) {
    this(
        worldStateKeyValueStorage,
        blockchain,
        extraStorageConfiguration,
        bonsaiCachedMerkleTrieLoader,
        pluginContext,
        evmConfiguration,
        codeCache,
        Optional.empty());
  }

  public BonsaiWorldStateProvider(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final Blockchain blockchain,
      final ExtraStorageConfiguration extraStorageConfiguration,
      final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader,
      final ServiceManager pluginContext,
      final EvmConfiguration evmConfiguration,
      final BonsaiCodeCache codeCache,
      final Optional<Long> amsterdamMilestone) {
    super(worldStateKeyValueStorage, blockchain, extraStorageConfiguration, pluginContext);
    this.bonsaiCachedMerkleTrieLoader = bonsaiCachedMerkleTrieLoader;
    this.amsterdamMilestone = amsterdamMilestone;
    this.protoCodeCache = codeCache;
    this.evmConfiguration = evmConfiguration;
    org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoEpochs.install(
        worldStateKeyValueStorage.getComposedWorldStateStorage(),
        this::isCanonical,
        () ->
            blockchain
                .getFinalized()
                .flatMap(blockchain::getBlockHeader)
                .map(h -> java.util.OptionalLong.of(h.getNumber()))
                .orElse(java.util.OptionalLong.empty()));
    provideWorldStateCacheManager(
        new BonsaiWorldStateCacheManager(
            this, worldStateKeyValueStorage, evmConfiguration, worldStateConfig, codeCache));
    initializeHeadWorldState(
        new BonsaiWorldState(
            this, worldStateKeyValueStorage, evmConfiguration, worldStateConfig, codeCache));
  }

  @VisibleForTesting
  BonsaiWorldStateProvider(
      final BonsaiWorldStateCacheManager bonsaiWorldStateCacheManager,
      final ExtraStorageConfiguration extraStorageConfiguration,
      final TrieLogManager trieLogManager,
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final Blockchain blockchain,
      final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader,
      final EvmConfiguration evmConfiguration,
      final BonsaiCodeCache codeCache) {
    super(worldStateKeyValueStorage, blockchain, extraStorageConfiguration, trieLogManager);
    this.bonsaiCachedMerkleTrieLoader = bonsaiCachedMerkleTrieLoader;
    this.amsterdamMilestone = Optional.empty();
    this.evmConfiguration = evmConfiguration;
    provideWorldStateCacheManager(bonsaiWorldStateCacheManager);
    initializeHeadWorldState(
        new BonsaiWorldState(
            this, worldStateKeyValueStorage, evmConfiguration, worldStateConfig, codeCache));
  }

  public BonsaiCachedMerkleTrieLoader getCachedMerkleTrieLoader() {
    return bonsaiCachedMerkleTrieLoader;
  }

  private void initializeHeadWorldState(final BonsaiWorldState headWorldState) {
    blockchain
        .getBlockHeader(headWorldState.getWorldStateBlockHash())
        .map(BlockHeader.class::cast)
        .or(() -> rollBackUnstoredBlock(headWorldState))
        .ifPresentOrElse(
            header -> loadHeadWorldState(header, headWorldState),
            () -> this.headWorldState = headWorldState);
  }

  /**
   * Rolls the world state back to its parent when it is at a block that was never stored, as a node
   * stopped between persisting the world state at a block and storing the block leaves it.
   *
   * @return the parent, if the world state is now at it
   */
  private Optional<BlockHeader> rollBackUnstoredBlock(final BonsaiWorldState headWorldState) {
    final Hash unstoredBlockHash = headWorldState.getWorldStateBlockHash();
    // a failure must not stop Besu from starting, debug_resyncWorldState needs it running
    try {
      // without a trie log, as during snap sync, there is nothing to roll back
      if (worldStateKeyValueStorage.getTrieLog(unstoredBlockHash).isEmpty()) {
        return Optional.empty();
      }
      // the state root check in persist is what rejects a parent that is not canonical, and it is
      // skipped without the trie
      if (headWorldState.isTrieDisabled()) {
        warnUnstoredBlockNotRolledBack(unstoredBlockHash, null);
        return Optional.empty();
      }
      // only the block number is known, a parent that is not canonical is left to block import,
      // which rolls back to it when it imports the block again
      final Optional<BlockHeader> parent =
          worldStateKeyValueStorage
              .getWorldStateBlockNumber()
              .flatMap(number -> blockchain.getBlockHeader(number - 1))
              .map(BlockHeader.class::cast);
      if (parent.isEmpty()
          || rollFullWorldStateToBlockHash(headWorldState, parent.get().getBlockHash(), Level.WARN)
              .isEmpty()) {
        warnUnstoredBlockNotRolledBack(unstoredBlockHash, null);
        return Optional.empty();
      }
      LOG.info(
          "Rolled the world state back from block {}, which was not stored, to its parent {} ({})",
          unstoredBlockHash,
          parent.get().getNumber(),
          parent.get().getBlockHash());
      return parent;
    } catch (final MerkleTrieException | MissingCodeException e) {
      // the rolling has already logged it with its stack trace
      warnUnstoredBlockNotRolledBack(unstoredBlockHash, null);
      return Optional.empty();
    } catch (final RuntimeException e) {
      warnUnstoredBlockNotRolledBack(unstoredBlockHash, e);
      return Optional.empty();
    }
  }

  private static void warnUnstoredBlockNotRolledBack(
      final Hash unstoredBlockHash, final RuntimeException cause) {
    LOG.atWarn()
        .setMessage(
            "Unable to roll the world state back from block {}, which was not stored, to its parent. If block import does not resume, call debug_resyncWorldState to repair the world state")
        .addArgument(unstoredBlockHash)
        .setCause(cause)
        .log();
  }

  @Override
  protected void loadHeadWorldState(
      final BlockHeader blockHeader, final PathBasedWorldState headWorldState) {
    super.loadHeadWorldState(blockHeader, headWorldState);
    prepareWorldStateForBlock(blockHeader, headWorldState);
  }

  @Override
  public void prepareWorldStateForBlock(
      final BlockHeader blockHeader, final MutableWorldState worldState) {
    if (isAmsterdamActive(blockHeader)) {
      if (worldState instanceof BonsaiWorldState bonsaiWorldState) {
        bonsaiWorldState.disableCacheMerkleTrieLoader();
      }
    }
  }

  public void setCodeFetcher(final CodeFetcher codeFetcher) {
    this.codeFetcher = codeFetcher;
  }

  @Override
  public boolean healMissingCode(final Address address, final Hash codeHash) {
    // the block already failed as a local fault, a failed heal must not change that
    try {
      // checked before asking the peers for a code that could not be stored
      if (wouldReplaceHeadCode(address, codeHash)) {
        LOG.warn(
            "Not healing the code {} of account {}, the head has another one", codeHash, address);
        return false;
      }
      // only the code of the stored hash is written, so a peer cannot change what is executed
      final Optional<Bytes> code =
          codeFetcher.fetch(codeHash).filter(fetched -> Hash.hash(fetched).equals(codeHash));
      if (code.isEmpty()) {
        LOG.warn("Unable to heal the missing code {} of account {}", codeHash, address);
        return false;
      }
      return withHeadWorldStateLock(() -> storeHeadAccountCode(address, codeHash, code.get()));
    } catch (final RuntimeException e) {
      LOG.warn("Unable to heal the missing code {} of account {}", codeHash, address, e);
      return false;
    }
  }

  // a code stored by its hash replaces nothing, but stored by account it replaces the head one
  private boolean wouldReplaceHeadCode(final Address address, final Hash codeHash) {
    if (getWorldStateKeyValueStorage().getFlatDbStrategy().isCodeByCodeHash()) {
      return false;
    }
    final Account headAccount = getWorldState().get(address);
    return headAccount == null || !headAccount.getCodeHash().equals(codeHash);
  }

  private boolean storeHeadAccountCode(
      final Address address, final Hash codeHash, final Bytes code) {
    // checked again, the head may have moved during the fetch
    if (wouldReplaceHeadCode(address, codeHash)) {
      LOG.warn(
          "Not healing the code {} of account {}, the head moved to another one",
          codeHash,
          address);
      return false;
    }
    final BonsaiWorldStateKeyValueStorage.Updater updater =
        getWorldStateKeyValueStorage().updater();
    updater.putCode(address.addressHash(), codeHash, code);
    updater.commit();
    // the cached world states are snapshots taken before the code was stored
    worldStateCacheManager.reset();
    LOG.info("Healed the missing code {} of account {}", codeHash, address);
    return true;
  }

  private boolean isAmsterdamActive(final BlockHeader blockHeader) {
    return amsterdamMilestone
        .map(milestone -> Long.compareUnsigned(blockHeader.getTimestamp(), milestone) >= 0)
        .orElse(false);
  }

  @Override
  public java.util.Optional<org.hyperledger.besu.plugin.services.worldstate.MutableWorldState>
      getWorldState(
          final org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams queryParams) {
    final org.hyperledger.besu.plugin.data.BlockHeader header = queryParams.getBlockHeader();
    if (org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoConfig.HISTORY_READS
        && protoCodeCache != null
        && !queryParams.shouldWorldStateUpdateHead()
        && header != null
        && header.getNumber() < blockchain.getChainHeadHeader().getNumber()
        // a recent block's state still cached in memory is cheaper than history
        && !(org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoConfig.CACHED_LAYERS
            && worldStateCacheManager.contains(header.getBlockHash())
            // the cache keeps one block more than Bonsai serves
            && blockchain.getChainHeadHeader().getNumber() - header.getNumber()
                < trieLogManager.getMaxLayersToLoad())
        // history holds canonical blocks only, read against a head state at the chain head
        && blockchain
            .getBlockHashByNumber(header.getNumber())
            .filter(h -> h.equals(header.getBlockHash()))
            .isPresent()
        && worldStateKeyValueStorage
            .getWorldStateBlockHash()
            .filter(h -> h.equals(blockchain.getChainHeadHash()))
            .isPresent()) {
      final java.util.Optional<
              org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistoricalStorage>
          storage = openHistory(header.getNumber());
      if (storage.isEmpty()) {
        // no consistent view of history: no answer rather than a wrong one
        return java.util.Optional.empty();
      }
      final BonsaiWorldState ws =
          new BonsaiWorldState(
              storage.get(),
              org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload
                  .NoOpBonsaiCachedMerkleTrieLoader.INSTANCE,
              worldStateCacheManager,
              trieLogManager,
              evmConfiguration,
              org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig
                  .newBuilder(worldStateConfig)
                  .build(),
              protoCodeCache);
      ws.resetWorldStateTo(header);
      // frozen like any non-head state Bonsai hands out, so a block run on it keeps only its trie
      // log
      return java.util.Optional.of(ws.freezeInPlace());
    }
    return super.getWorldState(queryParams);
  }

  /**
   * A view of the state at {@code block} on a snapshot that holds the head and the history of every
   * block after {@code block} up to that head, so a block landing mid read can't leak into it.
   * Empty when history below the block is not kept, or is still being written.
   */
  private java.util.Optional<
          org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistoricalStorage>
      openHistory(final long block) {
    // a reorg moves the head through several states, so retry for a while rather than a few times
    final long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
    for (int attempt = 0; System.nanoTime() < deadline; attempt++) {
      if (attempt > 0) {
        java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
      }
      final Hash headHash = blockchain.getChainHeadHash();
      final long headNumber = blockchain.getChainHeadHeader().getNumber();
      org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistory.awaitWrittenAbove(
          block);
      final java.util.Optional<org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage>
          snapshot =
              org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistory.snapshotFor(
                  (org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage)
                      worldStateKeyValueStorage.getComposedWorldStateStorage(),
                  block,
                  headNumber);
      if (snapshot.isEmpty()) {
        continue;
      }
      final var storage =
          new org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistoricalStorage(
              worldStateKeyValueStorage, snapshot.get(), block, headNumber, this::isCanonical);
      if (storage.getWorldStateBlockHash().filter(headHash::equals).isEmpty()) {
        // the head moved after it was read: look again
        storage.close();
        continue;
      }
      if (block
          < org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistory.lowestReadable(
              snapshot.get())) {
        storage.close();
        LOG.debug("No history kept for block {}", block);
        return java.util.Optional.empty();
      }
      return java.util.Optional.of(storage);
    }
    LOG.debug("History above block {} is still being written", block);
    return java.util.Optional.empty();
  }

  private boolean isCanonical(final long number, final Bytes tag) {
    return blockchain
        .getBlockHashByNumber(number)
        .filter(
            h ->
                h.getBytes()
                    .slice(
                        0,
                        org.hyperledger.besu.ethereum.trie.pathbased.bonsai.proto.ProtoHistory
                            .TAG_BYTES)
                    .equals(tag))
        .isPresent();
  }
}

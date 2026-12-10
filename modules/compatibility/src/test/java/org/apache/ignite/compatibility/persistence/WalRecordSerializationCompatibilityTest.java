/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.compatibility.persistence;

import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.encryption.AbstractEncryptionTest;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.KeyCacheObjectImpl;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.StandaloneGridKernalContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.apache.ignite.transactions.TransactionState;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;
import static org.apache.ignite.internal.processors.cache.persistence.wal.reader.StandaloneGridKernalContext.closeAllComponents;
import static org.apache.ignite.internal.processors.cache.persistence.wal.reader.StandaloneGridKernalContext.startAllComponents;

/** Checks that the current version reads WAL records of a released version (the old node) with the same fields. */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Cache name. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Name of the cache that is never encrypted. */
    private static final String PLAIN_CACHE_NAME = "wal-record-compatibility-plain-cache";

    /** Consistent id, the storage folder name. */
    static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** First dedicated WAL segment containing sample records. */
    private static final long SAMPLES_FIRST_SEGMENT = 1L;

    /** Last dedicated WAL segment containing sample records. */
    private static final long SAMPLES_LAST_SEGMENT = 2L;

    /** Cache key. */
    private static final Integer KEY = 1;

    /** Cache value. */
    private static final String VAL = "wal-record-compatibility-value";

    /** Result files of the old node. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** Old node version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Old node versions. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** Sample records of each writable class and enum constant, logged to WAL by the old node and read without starting a node. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveLines(file, logSampleRecords((IgniteEx)node)));

        stopAllGrids();

        verifySampleRecords(nodeFileTree(CONSISTENT_ID), Files.readAllLines(Paths.get(file)), log);
    }

    /** A record in a WAL segment of the old node. Recovery from the WAL of the old node: {@link PersistenceBasicCompatibilityTest}. */
    @Test
    public void testOldSegmentReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveResult(file, () -> logTxRecord((IgniteEx)node)));

        stopAllGrids();

        LoggedRecord logged = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        WALRecord rec = readWalAt(logged, null);

        assertSameFields(WalSampleRecordsFactory.fields(txRecord()), WalSampleRecordsFactory.fields(rec));
    }

    /** Records of an encrypted cache: read with the keys, not readable without them. */
    @Test
    public void testOldEncryptedRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        IgniteInClosure<IgniteConfiguration> encrypted = cfg -> {
            KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

            encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
            encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

            persistent(cfg);

            cfg.setEncryptionSpi(encSpi);
        };

        startGrid(1, oldVer, encrypted, node -> saveResult(file, () -> logEncryptedRecords((IgniteEx)node)));

        stopAllGrids();

        LoggedRecord[] logged = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encrypted.apply(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        for (LoggedRecord rec : logged) {
            assertSameFields(rec.fields(), WalSampleRecordsFactory.fields(readWalAt(rec, cur.context().cache().context())));

            assertFalse("Record is readable without the encryption keys",
                fieldsDiff(rec.fields(), WalSampleRecordsFactory.fields(readWalAt(rec, null))).isEmpty());
        }
    }

    /**
     * Logs every sample record into dedicated WAL segments {@link #SAMPLES_FIRST_SEGMENT}..{@link #SAMPLES_LAST_SEGMENT}
     * with a segment rollover in between.
     *
     * @return Logged sample names in WAL order.
     */
    static List<String> logSampleRecords(IgniteEx node) {
        try {
            node.cluster().state(ClusterState.ACTIVE);

            node.getOrCreateCache(CACHE_NAME);

            Map<String, WALRecord> samples = WalSampleRecordsFactory.samples(dataEntries(node, CACHE_NAME));

            assertFalse("No sample WAL records to log", samples.isEmpty());

            GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

            WALPointer firstPtr = null;
            WALPointer lastPtr = null;

            cctx.database().checkpointReadLock();

            try {
                int idx = 0;
                int lastIdx = samples.size() - 1;
                int switchAt = samples.size() / 2;

                for (WALRecord rec : samples.values()) {
                    // Isolate samples in two dedicated segments with a rollover halfway through.
                    RolloverType rollover = idx == 0
                        ? RolloverType.NEXT_SEGMENT
                        : (idx == switchAt || idx == lastIdx ? RolloverType.CURRENT_SEGMENT : RolloverType.NONE);

                    WALPointer ptr = cctx.wal().log(rec, rollover);

                    if (idx == 0)
                        firstPtr = ptr;

                    lastPtr = ptr;
                    idx++;
                }
            }
            finally {
                cctx.database().checkpointReadUnlock();
            }

            assertEquals("Unexpected start segment for sample records", SAMPLES_FIRST_SEGMENT, firstPtr.index());
            assertEquals("Unexpected end segment for sample records", SAMPLES_LAST_SEGMENT, lastPtr.index());

            cctx.wal().flush(lastPtr, true);

            return new ArrayList<>(samples.keySet());
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /**
     * Reads the dedicated WAL segments written in {@link #logSampleRecords} via {@link IgniteWalIteratorFactory}
     * without starting an Ignite node, and verifies every logged sample record.
     *
     * @return Verified record types.
     */
    static Set<RecordType> verifySampleRecords(NodeFileTree ft, List<String> loggedNames, IgniteLogger log) throws Exception {
        assertFalse("No sample WAL records were logged", loggedNames.isEmpty());

        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .log(log)
            .fileTree(ft)
            .filesOrDirs(ft.walArchive(), ft.wal())
            .from(new WALPointer(SAMPLES_FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(SAMPLES_LAST_SEGMENT, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);

        List<WALRecord> replayed = new ArrayList<>();

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                replayed.add(tup.get2());
        }

        assertEquals("Replayed sample count differs from logged sample count", loggedNames.size(), replayed.size());

        StandaloneGridKernalContext ctx = new StandaloneGridKernalContext(log, ft);

        startAllComponents(ctx);

        try {
            CacheObjectContext coCtx = new CacheObjectContext(ctx, null, null, false, false, false, true);

            Map<String, WALRecord> expectedSamples = WalSampleRecordsFactory.samples(dataEntries(CU.cacheId(CACHE_NAME), coCtx));

            Set<RecordType> covered = EnumSet.of(RecordType.HEADER_RECORD, RecordType.SWITCH_SEGMENT_RECORD);
            List<String> diffs = new ArrayList<>();

            for (int i = 0; i < loggedNames.size(); i++) {
                String name = loggedNames.get(i);
                WALRecord expected = expectedSamples.get(name);

                assertNotNull("Unknown sample record in WAL: " + name, expected);

                covered.add(expected.type());

                Map<String, String> expFields = WalSampleRecordsFactory.fields(expected);

                // RecordDataV2Serializer reads CDC_DATA_RECORD into DataRecord (type DATA_RECORD_V2).
                if (expected.type() == RecordType.CDC_DATA_RECORD)
                    expFields.put(WalSampleRecordsFactory.TYPE, RecordType.DATA_RECORD_V2.name());

                List<String> diff = fieldsDiff(expFields, WalSampleRecordsFactory.fields(replayed.get(i)));

                if (!diff.isEmpty())
                    diffs.add(name + ": " + diff);
            }

            assertTrue("Fields of replayed WAL records differ:\n" + String.join("\n", diffs), diffs.isEmpty());

            return covered;
        }
        finally {
            closeAllComponents(ctx);
        }
    }

    /** @return Position of the logged {@link #txRecord()}. */
    private static LoggedRecord logTxRecord(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        return logToWal(node, txRecord());
    }

    /** @return Transaction record with known fields. */
    private static TxRecord txRecord() {
        return new TxRecord(TransactionState.PREPARED, new GridCacheVersion(2, 3L, 4, 5), new GridCacheVersion(6, 7L, 8, 9),
            Map.of((short)1, List.of((short)2, (short)3)), 1_000L);
    }

    /** @return Positions of the records logged for an encrypted cache. */
    private static LoggedRecord[] logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(CACHE_NAME).setEncryptionEnabled(true));
        node.getOrCreateCache(PLAIN_CACHE_NAME);

        List<DataEntry> entries = new ArrayList<>(dataEntries(node, CACHE_NAME));

        entries.addAll(dataEntries(node, PLAIN_CACHE_NAME));

        LoggedRecord[] res = {
            logToWal(node, new PartitionMetaStateRecord(CU.cacheId(CACHE_NAME), 1, OWNING, 0)),
            logToWal(node, new DataRecord(entries, 1_000L))
        };

        // After a checkpoint these records are not applied on the next start.
        node.context().cache().context().database().waitForCheckpoint("WAL compatibility test");

        return res;
    }

    /** @return Position of the logged record and its fields as the node reads them. */
    private static LoggedRecord logToWal(IgniteEx node, WALRecord rec) throws Exception {
        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer ptr = cctx.wal().log(rec);

        cctx.wal().flush(ptr, true);

        return new LoggedRecord(ptr.index(), ptr.fileOffset(), WalSampleRecordsFactory.fields(cctx.wal().read(ptr)));
    }

    /** Saves text lines to the file. */
    private static void saveLines(String file, List<String> lines) {
        try {
            Files.write(Paths.get(file), lines);
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** Saves the result of the action to the file. */
    private static void saveResult(String file, Callable<? extends Serializable> action) {
        try {
            Files.write(Paths.get(file), U.toBytes(action.call()));
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** @return Record that the standard WAL reader reads at the position. */
    private WALRecord readWalAt(LoggedRecord logged, @Nullable GridCacheSharedContext<?, ?> cctx) throws IgniteCheckedException {
        IteratorParametersBuilder params = new IteratorParametersBuilder().sharedContext(cctx)
            .filesOrDirs(nodeFileTree(CONSISTENT_ID).wal()).from(new WALPointer(logged.idx(), logged.off(), 0));

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            return it.next().get2();
        }
    }

    /** Each expected field must have the same value; other fields are allowed. */
    private static void assertSameFields(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = fieldsDiff(expected, actual);

        if (!diff.isEmpty())
            fail("Fields of the WAL record differ [type=" + expected.get(WalSampleRecordsFactory.TYPE) + "]: " + diff);
    }

    /** @return Expected fields that are absent from the actual ones or have another value there. */
    private static List<String> fieldsDiff(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = new ArrayList<>();

        expected.forEach((path, val) -> {
            if (!val.equals(actual.get(path)))
                diff.add(path + " [expected=" + val + ", actual=" + actual.getOrDefault(path, "no such field") + ']');
        });

        return diff;
    }

    /** @return Entries of a data record for each WAL-supported {@link GridCacheOperation}. */
    private static List<DataEntry> dataEntries(IgniteEx node, String cacheName) throws IgniteCheckedException {
        int cacheId = CU.cacheId(cacheName);

        return dataEntries(cacheId, node.context().cache().context().cacheContext(cacheId).cacheObjectContext());
    }

    /** @return Entries of a data record for each WAL-supported {@link GridCacheOperation}. */
    private static List<DataEntry> dataEntries(int cacheId, CacheObjectContext coCtx) throws IgniteCheckedException {
        // Caches serialized bytes for valueBytes(null) in WalSampleRecordsFactory.
        KeyCacheObject key = new KeyCacheObjectImpl(KEY, null, 1);
        key.valueBytes(coCtx);

        CacheObject val = new CacheObjectImpl(VAL, null);
        val.valueBytes(coCtx);

        return List.of(
            new DataEntry(cacheId, key, val, GridCacheOperation.READ, new GridCacheVersion(1, 2L, 3, 4),
                new GridCacheVersion(5, 6L, 7, 8), 0, 1, 4, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, val, GridCacheOperation.CREATE, new GridCacheVersion(2, 3L, 4, 5),
                new GridCacheVersion(6, 7L, 8, 9), 1_000L, 1, 5, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(3, 4L, 5, 6),
                new GridCacheVersion(7, 8L, 9, 10), Long.MAX_VALUE, 1, 6, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, null, GridCacheOperation.DELETE, null,
                new GridCacheVersionEx(10, 11, 12L, new GridCacheVersion(13, 14L, 15, 16)), 0, 1, 7,
                (byte)(DataEntry.PRELOAD_FLAG | DataEntry.FROM_STORE_FLAG)));
    }

    /** Makes the node persistent. */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** Position of a logged record and its fields. */
    private record LoggedRecord(long idx, int off, Map<String, String> fields) implements Serializable {}
}

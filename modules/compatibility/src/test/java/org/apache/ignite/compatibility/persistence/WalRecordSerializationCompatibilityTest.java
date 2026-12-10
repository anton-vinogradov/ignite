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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.encryption.AbstractEncryptionTest;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.CdcDataRecord;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.ExchangeRecord;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.ClusterSnapshotRecord;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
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

/** Checks that the current version reads WAL records of a released version (the old node) with the same fields. */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Cache name. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Name of the cache that is never encrypted. */
    private static final String PLAIN_CACHE_NAME = "wal-record-compatibility-plain-cache";

    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Prefix of the WAL marker record logged before the sample records. */
    private static final String SAMPLES_BEGIN = "wal-record-compatibility-begin:";

    /** Name of the WAL marker record logged after the sample records. */
    private static final String SAMPLES_END = "wal-record-compatibility-end";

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

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        persistent(cfg);

        return cfg;
    }

    /** Sample records of each writable class and enum constant, logged to WAL by the old node and replayed by the current one. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        startGrid(1, oldVer, cfg -> persistent(cfg), node -> logSampleRecords((IgniteEx)node));

        stopAllGrids();

        verifySampleRecords(startGrid(0));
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

    /** Logs every sample record into the WAL of the node across a segment rollover. */
    static void logSampleRecords(IgniteEx node) {
        try {
            node.cluster().state(ClusterState.ACTIVE);

            node.getOrCreateCache(CACHE_NAME);

            Map<String, WALRecord> samples = sampleRecords(node);

            assertFalse("No sample WAL records to log", samples.isEmpty());

            GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

            WALPointer endPtr;

            cctx.database().checkpointReadLock();

            try {
                cctx.wal().log(new ClusterSnapshotRecord(SAMPLES_BEGIN + String.join(",", samples.keySet())));

                int idx = 0;
                int switchAt = samples.size() / 2;

                for (WALRecord rec : samples.values()) {
                    // Writes SWITCH_SEGMENT_RECORD to the current segment and HEADER_RECORD to the next one.
                    RolloverType rollover = idx++ == switchAt ? RolloverType.CURRENT_SEGMENT : RolloverType.NONE;

                    cctx.wal().log(rec, rollover);
                }

                endPtr = cctx.wal().log(new ClusterSnapshotRecord(SAMPLES_END));
            }
            finally {
                cctx.database().checkpointReadUnlock();
            }

            cctx.wal().flush(endPtr, true);

            // After a checkpoint these synthetic records are not applied to pages on the next start.
            cctx.database().waitForCheckpoint("WAL compatibility test");
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** @return Record types verified by replaying the WAL written in {@link #logSampleRecords}. */
    static Set<RecordType> verifySampleRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(CACHE_NAME);

        Map<String, WALRecord> expectedSamples = sampleRecords(node);

        List<String> loggedNames = null;
        List<WALRecord> replayed = new ArrayList<>();
        long startSeg = -1;
        long endSeg = -1;
        boolean endFound = false;

        try (WALIterator it = node.context().cache().context().wal().replay(new WALPointer(0, 0, 0))) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it) {
                WALRecord rec = tup.get2();

                if (rec instanceof ClusterSnapshotRecord csr && csr.clusterSnapshotName().startsWith(SAMPLES_BEGIN)) {
                    assertNull("Duplicate sample start marker in WAL", loggedNames);

                    String list = csr.clusterSnapshotName().substring(SAMPLES_BEGIN.length());

                    loggedNames = list.isEmpty() ? List.of() : List.of(list.split(","));
                    startSeg = tup.get1().index();

                    continue;
                }

                if (loggedNames != null) {
                    if (rec instanceof ClusterSnapshotRecord csr && csr.clusterSnapshotName().equals(SAMPLES_END)) {
                        endSeg = tup.get1().index();
                        endFound = true;

                        break;
                    }

                    replayed.add(rec);
                }
            }
        }

        assertNotNull("Sample start marker was not found in WAL", loggedNames);
        assertTrue("Sample end marker was not found in WAL", endFound);
        assertFalse("No sample WAL records were logged", loggedNames.isEmpty());
        assertTrue("WAL segment rollover was not traversed", endSeg > startSeg);
        assertEquals("Replayed sample count differs from logged sample count",
            loggedNames.size(), replayed.size());

        Set<RecordType> covered = EnumSet.of(RecordType.HEADER_RECORD, RecordType.SWITCH_SEGMENT_RECORD);
        List<String> diffs = new ArrayList<>();

        for (int i = 0; i < loggedNames.size(); i++) {
            String name = loggedNames.get(i);
            WALRecord expected = expectedSamples.get(name);

            assertNotNull("Unknown sample record in WAL: " + name, expected);

            covered.add(expected.type());

            Map<String, String> expFields = WalSampleRecordsFactory.fields(expected);

            // RecordDataV2Serializer reads CDC_DATA_RECORD into DataRecord (type DATA_RECORD_V2).
            if (expected instanceof CdcDataRecord)
                expFields.put(WalSampleRecordsFactory.TYPE, RecordType.DATA_RECORD_V2.name());

            List<String> diff = fieldsDiff(expFields, WalSampleRecordsFactory.fields(replayed.get(i)));

            if (!diff.isEmpty())
                diffs.add(name + ": " + diff);
        }

        assertTrue("Fields of replayed WAL records differ:\n" + String.join("\n", diffs), diffs.isEmpty());

        return covered;
    }

    /** @return Sample record for each writable record class and each ordinal-serialized enum constant. */
    private static Map<String, WALRecord> sampleRecords(IgniteEx node) throws Exception {
        List<DataEntry> entries = dataEntries(node, CACHE_NAME);

        Map<String, WALRecord> res = new LinkedHashMap<>();

        for (Map.Entry<RecordType, Class<?>> e : WalSampleRecordsFactory.recordClasses().entrySet()) {
            RecordType type = e.getKey();

            // Written and read by the WAL manager itself when opening and rolling over segments.
            if (type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD)
                continue;

            res.put(type.name(), WalSampleRecordsFactory.create(e.getValue(), entries));
        }

        int cacheId = CU.cacheId(CACHE_NAME);

        for (GridDhtPartitionState state : GridDhtPartitionState.values())
            res.put("GridDhtPartitionState." + state.name(), new PartitionMetaStateRecord(cacheId, 1, state, 0));

        for (TransactionState state : TransactionState.values())
            res.put("TransactionState." + state.name(), txRecord(state));

        for (ExchangeRecord.Type type : ExchangeRecord.Type.values())
            res.put("ExchangeRecord.Type." + type.name(), new ExchangeRecord((short)1, type, 1_000L));

        DataEntry base = entries.get(0);

        // DataEntry allows only READ, CREATE, UPDATE and DELETE in WAL.
        for (GridCacheOperation op : List.of(
            GridCacheOperation.READ, GridCacheOperation.CREATE, GridCacheOperation.UPDATE, GridCacheOperation.DELETE)) {
            CacheObject val = op == GridCacheOperation.DELETE ? null : base.value();

            res.put("GridCacheOperation." + op.name(), new DataRecord(new DataEntry(base.cacheId(), base.key(), val, op,
                base.nearXidVersion(), base.writeVersion(), 0, 1, 5, DataEntry.PRIMARY_FLAG), 1_000L));
        }

        return res;
    }

    /** @return Position of the logged {@link #txRecord()}. */
    private static LoggedRecord logTxRecord(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        return logToWal(node, txRecord());
    }

    /** @return Transaction record with known fields. */
    private static TxRecord txRecord() {
        return txRecord(TransactionState.PREPARED);
    }

    /** @return Transaction record in {@code state} with known fields. */
    private static TxRecord txRecord(TransactionState state) {
        return new TxRecord(state, new GridCacheVersion(2, 3L, 4, 5), new GridCacheVersion(6, 7L, 8, 9),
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

    /** @return Entries of a data record: an update and a removal. */
    private static List<DataEntry> dataEntries(IgniteEx node, String cacheName) throws IgniteCheckedException {
        int cacheId = CU.cacheId(cacheName);

        CacheObjectContext coCtx = node.context().cache().context().cacheContext(cacheId).cacheObjectContext();

        IgniteCacheObjectProcessor co = node.context().cacheObjects();

        // Caches serialized bytes for valueBytes(null) in WalSampleRecordsFactory.
        KeyCacheObject key = co.toCacheKeyObject(coCtx, null, KEY, false);
        key.valueBytes(coCtx);

        CacheObject val = co.toCacheObject(coCtx, VAL, false);
        val.valueBytes(coCtx);

        return List.of(
            new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(2, 3L, 4, 5),
                new GridCacheVersion(6, 7L, 8, 9), Long.MAX_VALUE, 1, 5, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, null, GridCacheOperation.DELETE, null,
                new GridCacheVersionEx(10, 11, 12L, new GridCacheVersion(13, 14L, 15, 16)), 0, 1, 6,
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

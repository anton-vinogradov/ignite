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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
import org.apache.ignite.internal.pagemem.wal.record.EncryptedRecord;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.UnwrapDataEntry;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordDataV1Serializer.EncryptedDataEntry;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;

/**
 * Checks that the current version reads WAL records of a released version (the old node) with the same fields.
 * Full node recovery from the WAL of the old node is covered by {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Cache name. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Name of the cache that is never encrypted. */
    private static final String PLAIN_CACHE_NAME = "wal-record-compatibility-plain-cache";

    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** First dedicated WAL segment containing sample records. */
    private static final long SAMPLES_FIRST_SEGMENT = 1L;

    /** Last dedicated WAL segment containing sample records. */
    private static final long SAMPLES_LAST_SEGMENT = 2L;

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

    /**
     * Sample records generated and self-checked on the old node, then read from its WAL by the current version
     * without starting a node.
     */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveResult(file, () -> logSampleRecords((IgniteEx)node)));

        stopAllGrids();

        Map<String, Map<String, String>> expected = loadResult(file);

        verifySampleSegments("current version", nodeFileTree(CONSISTENT_ID), expected, log);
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

        EncryptedRecords logged = loadResult(file);

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encrypted.apply(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        verifyEncryptedRecords("current version", nodeFileTree(CONSISTENT_ID), logged, cur.context().cache().context(), log);
    }

    /**
     * Generates random sample records, captures their expected fields before logging, writes them into dedicated
     * WAL segments {@link #SAMPLES_FIRST_SEGMENT}..{@link #SAMPLES_LAST_SEGMENT}, and verifies that {@code node}
     * itself reads them back identically.
     *
     * @return Expected field values by sample name in WAL order.
     */
    static LinkedHashMap<String, Map<String, String>> logSampleRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(CACHE_NAME);

        Map<String, WALRecord> samples = WalSampleRecordsFactory.samples(node, CACHE_NAME);

        assertFalse("No sample WAL records to log", samples.isEmpty());

        LinkedHashMap<String, Map<String, String>> expected = new LinkedHashMap<>();

        for (Map.Entry<String, WALRecord> e : samples.entrySet())
            expected.put(e.getKey(), WalSampleRecordsFactory.expectedFields(e.getValue()));

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer firstPtr = null;
        WALPointer lastPtr = null;

        cctx.database().checkpointReadLock();

        try {
            int idx = 0;
            int lastIdx = samples.size() - 1;
            int switchAt = samples.size() / 2;

            for (WALRecord rec : samples.values()) {
                // The samples get two segments of their own. The rollover halfway makes the reader cross a segment
                // boundary: a switch segment record and the header of the next segment.
                RolloverType rollover = RolloverType.NONE;

                if (idx == 0)
                    rollover = RolloverType.NEXT_SEGMENT;
                else if (idx == switchAt || idx == lastIdx)
                    rollover = RolloverType.CURRENT_SEGMENT;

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

        verifySampleSegments("writer node " + node.version(), node.context().pdsFolderResolver().fileTree(), expected, node.log());

        return expected;
    }

    /**
     * Reads dedicated WAL segments {@link #SAMPLES_FIRST_SEGMENT}..{@link #SAMPLES_LAST_SEGMENT} via
     * {@link IgniteWalIteratorFactory} without starting an Ignite node, and verifies that every record matches
     * {@code expected}.
     */
    private static void verifySampleSegments(
        String reader,
        NodeFileTree ft,
        Map<String, Map<String, String>> expected,
        IgniteLogger log
    ) throws Exception {
        assertFalse("No sample WAL records were logged", expected.isEmpty());

        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .log(log)
            .fileTree(ft)
            .filesOrDirs(ft.wal())
            .from(new WALPointer(SAMPLES_FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(SAMPLES_LAST_SEGMENT, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);

        List<WALRecord> records = new ArrayList<>();

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                records.add(tup.get2());
        }
        catch (Exception e) {
            String next = expected.keySet().stream().skip(records.size()).findFirst().orElse(null);

            throw new IgniteCheckedException("Failed to read the WAL by " + reader + " [recordsRead=" + records.size() +
                ", nextSample=" + next + ']', e);
        }

        if (expected.size() != records.size()) {
            fail("Sample count read by " + reader + " differs from logged sample count [expected=" + expected.size() +
                ", actual=" + records.size() + ", samples=" + expected.keySet() +
                ", readTypes=" + records.stream().map(WALRecord::type).toList() + ']');
        }

        List<String> diffs = new ArrayList<>();
        int idx = 0;

        for (Map.Entry<String, Map<String, String>> e : expected.entrySet()) {
            List<String> diff = fieldsDiff(e.getValue(), WalSampleRecordsFactory.fields(records.get(idx++)));

            if (!diff.isEmpty())
                diffs.add(e.getKey() + ": " + diff);
        }

        if (!diffs.isEmpty())
            fail("Fields of WAL records read by " + reader + " differ:\n" + String.join("\n", diffs));
    }

    /**
     * Generates records for an encrypted cache (including a mixed {@link DataRecord} with both encrypted and plain
     * entries), captures expected fields for reading with and without keys before logging, writes them to the WAL,
     * and verifies both read modes on {@code node} itself.
     *
     * @return Positions and expected field maps of the logged encrypted records.
     */
    private static EncryptedRecords logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(CACHE_NAME).setEncryptionEnabled(true));
        node.getOrCreateCache(PLAIN_CACHE_NAME);

        int encCacheId = CU.cacheId(CACHE_NAME);

        List<DataEntry> encEntries = WalSampleRecordsFactory.dataEntries(node, CACHE_NAME);
        List<DataEntry> plainEntries = WalSampleRecordsFactory.dataEntries(node, PLAIN_CACHE_NAME);

        List<DataEntry> entries = new ArrayList<>(encEntries);
        entries.addAll(plainEntries);

        List<DataEntry> withoutKeysEntries = new ArrayList<>(entries.size());

        // Without keys, the reader replaces each encrypted entry with an empty EncryptedDataEntry placeholder.
        for (int i = 0; i < encEntries.size(); i++) {
            withoutKeysEntries.add(
                new DataEntry(0, null, null, GridCacheOperation.READ, null, null, 0, 0, 0, DataEntry.EMPTY_FLAGS));
        }

        withoutKeysEntries.addAll(plainEntries);

        EncryptedRecords res = new EncryptedRecords(
            logToWal(
                node,
                new PartitionMetaStateRecord(encCacheId, 1, OWNING, 0),
                new EncryptedRecord(encCacheId, RecordType.PART_META_UPDATE_STATE)
            ),
            logToWal(
                node,
                new DataRecord(entries, 1_000L),
                new DataRecord(withoutKeysEntries, 1_000L)
            )
        );

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        // After a checkpoint these records are not applied on the next start.
        cctx.database().waitForCheckpoint("WAL compatibility test");

        verifyEncryptedRecords(
            "writer node " + node.version(),
            node.context().pdsFolderResolver().fileTree(),
            res,
            cctx,
            node.log()
        );

        return res;
    }

    /** Captures expected fields before logging, writes and flushes {@code rec} to the WAL. */
    private static LoggedRecord logToWal(IgniteEx node, WALRecord rec, WALRecord withoutKeysRec) throws Exception {
        Map<String, String> withKeys = WalSampleRecordsFactory.expectedFields(rec);
        Map<String, String> withoutKeys = WalSampleRecordsFactory.fields(withoutKeysRec);

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer ptr = cctx.wal().log(rec);

        cctx.wal().flush(ptr, true);

        return new LoggedRecord(ptr.index(), ptr.fileOffset(), withKeys, withoutKeys);
    }

    /** Verifies reading both logged encrypted records with encryption keys ({@code cctx}) and without them. */
    private static void verifyEncryptedRecords(
        String reader,
        NodeFileTree ft,
        EncryptedRecords logged,
        GridCacheSharedContext<?, ?> cctx,
        IgniteLogger log
    ) throws Exception {
        LoggedRecord partState = logged.partState();
        LoggedRecord data = logged.data();

        assertEquals("PART_META_UPDATE_STATE", partState.withKeys().get(WalSampleRecordsFactory.TYPE));
        assertEquals("ENCRYPTED_RECORD", partState.withoutKeys().get(WalSampleRecordsFactory.TYPE));

        assertEquals("DATA_RECORD_V2", data.withKeys().get(WalSampleRecordsFactory.TYPE));
        assertEquals("DATA_RECORD_V2", data.withoutKeys().get(WalSampleRecordsFactory.TYPE));

        assertSameFields(reader + " with keys", partState.withKeys(),
            WalSampleRecordsFactory.fields(readWalAt(ft, partState, cctx, log)));

        WALRecord partWithoutKeys = readWalAt(ft, partState, null, log);

        assertTrue("Expected EncryptedRecord without keys", partWithoutKeys instanceof EncryptedRecord);
        assertSameFields(reader + " without keys", partState.withoutKeys(),
            WalSampleRecordsFactory.fields(partWithoutKeys));

        assertSameFields(reader + " with keys", data.withKeys(),
            WalSampleRecordsFactory.fields(readWalAt(ft, data, cctx, log)));

        WALRecord dataRecWithoutKeys = readWalAt(ft, data, null, log);

        assertSameFields(reader + " without keys", data.withoutKeys(),
            WalSampleRecordsFactory.fields(dataRecWithoutKeys));

        List<DataEntry> entries = ((DataRecord)dataRecWithoutKeys).writeEntries();
        List<GridCacheOperation> expOps = WalSampleRecordsFactory.WAL_DATA_OPS;
        int opsCnt = expOps.size();

        assertEquals("Unexpected mixed DataRecord size", 2 * opsCnt, entries.size());

        for (int i = 0; i < opsCnt; i++) {
            GridCacheOperation op = expOps.get(i);
            boolean expNullVal = op == GridCacheOperation.DELETE;

            assertTrue("Expected EncryptedDataEntry marker at index " + i,
                entries.get(i) instanceof EncryptedDataEntry);
            assertEquals("Unexpected operation for encrypted entry",
                op.name(), data.withKeys().get("writeEntries[" + i + "].op"));
            assertFalse("Encrypted entry must have a non-null key when decrypted with keys",
                "null".equals(data.withKeys().get("writeEntries[" + i + "].unwrappedKey()")));
            assertEquals("Unexpected nullability of encrypted unwrappedValue() for " + op,
                expNullVal, "null".equals(data.withKeys().get("writeEntries[" + i + "].unwrappedValue()")));

            int plainIdx = opsCnt + i;

            assertTrue("Expected UnwrapDataEntry for plain entry at index " + plainIdx,
                entries.get(plainIdx) instanceof UnwrapDataEntry);
            assertEquals("Unexpected operation for plain entry",
                op.name(), data.withoutKeys().get("writeEntries[" + plainIdx + "].op"));
            assertFalse("Plain entry must have a non-null key without keys",
                "null".equals(data.withoutKeys().get("writeEntries[" + plainIdx + "].unwrappedKey()")));
            assertEquals("Unexpected nullability of plain unwrappedValue() for " + op,
                expNullVal, "null".equals(data.withoutKeys().get("writeEntries[" + plainIdx + "].unwrappedValue()")));
        }
    }

    /** Saves the result or failure of the action to the file so remote JVM assertions surface directly in JUnit. */
    private static void saveResult(String file, Callable<? extends Serializable> action) {
        Serializable res;

        try {
            res = action.call();
        }
        catch (Throwable t) {
            res = t;
        }

        try {
            Files.write(Paths.get(file), U.toBytes(res));
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** @return Result saved by {@link #saveResult}, rethrowing any failure from the old node. */
    private static <T> T loadResult(String file) throws Exception {
        Object res = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        if (res instanceof Error err)
            throw err;

        if (res instanceof Exception ex)
            throw ex;

        return (T)res;
    }

    /** @return Record that the standard WAL reader reads at the exact logged position. */
    private static WALRecord readWalAt(
        NodeFileTree ft,
        LoggedRecord logged,
        @Nullable GridCacheSharedContext<?, ?> cctx,
        IgniteLogger log
    ) throws IgniteCheckedException {
        WALPointer expPtr = new WALPointer(logged.idx(), logged.off(), 0);

        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .log(log)
            .sharedContext(cctx)
            .filesOrDirs(ft.wal())
            .from(expPtr);

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            assertTrue("No WAL record at " + expPtr, it.hasNext());

            IgniteBiTuple<WALPointer, WALRecord> tup = it.next();
            WALPointer ptr = tup.get1();

            assertEquals("Unexpected WAL segment index", logged.idx(), ptr.index());
            assertEquals("Unexpected WAL file offset", logged.off(), ptr.fileOffset());

            return tup.get2();
        }
    }

    /** Each expected field must have the same value; other fields are allowed. */
    private static void assertSameFields(String reader, Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = fieldsDiff(expected, actual);

        if (!diff.isEmpty()) {
            fail("Fields of the WAL record read by " + reader + " differ [type=" +
                expected.get(WalSampleRecordsFactory.TYPE) + "]: " + diff);
        }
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

    /** Makes the node persistent. */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** Logged encrypted cache records covering {@code ENCRYPTED_RECORD_V2} and {@code ENCRYPTED_DATA_RECORD_V3}. */
    private record EncryptedRecords(LoggedRecord partState, LoggedRecord data) implements Serializable {}

    /** Position of a logged encrypted record and its expected fields when read with and without encryption keys. */
    private record LoggedRecord(
        long idx,
        int off,
        Map<String, String> withKeys,
        Map<String, String> withoutKeys
    ) implements Serializable {}
}

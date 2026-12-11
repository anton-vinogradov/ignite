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
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.fieldsAfterWalRoundTrip;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.recordFields;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;

/**
 * Checks that the current version reads WAL records of a released version (the old node) with the same fields.
 * Full node recovery from the WAL of the old node is covered by {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Encrypted cache name. */
    private static final String ENCRYPTED_CACHE_NAME = "wal-record-compatibility-encrypted-cache";

    /** Unencrypted cache name. */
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

        Map<String, Map<String, String>> expectedFieldsBySample = loadResult(file);

        WalReader curReader = WalReader.standalone("current version", nodeFileTree(CONSISTENT_ID), log);

        verifySampleSegments(curReader, expectedFieldsBySample);
    }

    /** Records of an encrypted cache: read with the keys, not readable without them. */
    @Test
    public void testOldEncryptedRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        IgniteInClosure<IgniteConfiguration> encryptedCfg = cfg -> {
            KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

            encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
            encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

            persistent(cfg);

            cfg.setEncryptionSpi(encSpi);
        };

        startGrid(1, oldVer, encryptedCfg, node -> saveResult(file, () -> logEncryptedRecords((IgniteEx)node)));

        stopAllGrids();

        EncryptedRecords loggedRecords = loadResult(file);

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encryptedCfg.apply(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        verifyEncryptedRecords(cur, loggedRecords);
    }

    /**
     * Generates random sample records in memory, computes their expected fields before logging, writes them into
     * dedicated WAL segments {@link #SAMPLES_FIRST_SEGMENT}..{@link #SAMPLES_LAST_SEGMENT}, and checks that
     * {@code node} itself reads them back from WAL with the same fields.
     *
     * @return Expected field values by sample name in WAL order.
     */
    static LinkedHashMap<String, Map<String, String>> logSampleRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(PLAIN_CACHE_NAME);

        Map<String, WALRecord> samples = WalSampleRecordsFactory.samples(node, PLAIN_CACHE_NAME);

        assertFalse("No sample WAL records to log", samples.isEmpty());

        LinkedHashMap<String, Map<String, String>> expectedFieldsBySample = new LinkedHashMap<>();

        for (Map.Entry<String, WALRecord> e : samples.entrySet())
            expectedFieldsBySample.put(e.getKey(), fieldsAfterWalRoundTrip(e.getValue()));

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer firstPtr = null;
        WALPointer lastPtr = null;

        cctx.database().checkpointReadLock();

        try {
            int idx = 0;
            int lastIdx = samples.size() - 1;
            int switchAt = samples.size() / 2;

            for (WALRecord sample : samples.values()) {
                // The samples get two segments of their own. The rollover halfway makes the reader cross a segment
                // boundary: a switch segment record and the header of the next segment.
                RolloverType rollover = RolloverType.NONE;

                if (idx == 0)
                    rollover = RolloverType.NEXT_SEGMENT;
                else if (idx == switchAt || idx == lastIdx)
                    rollover = RolloverType.CURRENT_SEGMENT;

                WALPointer ptr = cctx.wal().log(sample, rollover);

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

        verifySampleSegments(WalReader.standaloneFor(node), expectedFieldsBySample);

        return expectedFieldsBySample;
    }

    /**
     * Reads dedicated WAL segments {@link #SAMPLES_FIRST_SEGMENT}..{@link #SAMPLES_LAST_SEGMENT} via {@code reader}
     * and checks that every record deserialized from WAL matches {@code expectedFieldsBySample}.
     */
    private static void verifySampleSegments(
        WalReader reader,
        Map<String, Map<String, String>> expectedFieldsBySample
    ) throws Exception {
        assertFalse("No sample WAL records were logged", expectedFieldsBySample.isEmpty());

        List<WALRecord> walRecords = new ArrayList<>();

        try (WALIterator it = reader.iterator(SAMPLES_FIRST_SEGMENT, SAMPLES_LAST_SEGMENT)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                walRecords.add(tup.get2());
        }
        catch (Exception e) {
            String nextSample = expectedFieldsBySample.keySet().stream().skip(walRecords.size()).findFirst().orElse(null);

            throw new IgniteCheckedException("Failed to read the WAL by " + reader +
                " [recordsRead=" + walRecords.size() + ", nextSample=" + nextSample + ']', e);
        }

        if (expectedFieldsBySample.size() != walRecords.size()) {
            fail("Sample count read by " + reader + " differs from logged sample count [expected=" +
                expectedFieldsBySample.size() + ", actual=" + walRecords.size() +
                ", samples=" + expectedFieldsBySample.keySet() +
                ", readTypes=" + walRecords.stream().map(WALRecord::type).toList() + ']');
        }

        List<String> diffs = new ArrayList<>();
        int idx = 0;

        for (Map.Entry<String, Map<String, String>> e : expectedFieldsBySample.entrySet()) {
            List<String> diff = fieldsDiff(e.getValue(), recordFields(walRecords.get(idx++)));

            if (!diff.isEmpty())
                diffs.add(e.getKey() + ": " + diff);
        }

        if (!diffs.isEmpty())
            fail("Fields of WAL records read by " + reader + " differ from expected:\n" + String.join("\n", diffs));
    }

    /**
     * Generates encrypted-cache records in memory (a whole-record encrypted {@link PartitionMetaStateRecord} and a
     * {@link DataRecord} mixing encrypted and plain cache entries), snapshots their expected fields before logging,
     * writes them to WAL, and self-checks reading them with and without keys on {@code node}.
     *
     * @return WAL positions and pre-log expected field maps of both encrypted records.
     */
    private static EncryptedRecords logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(ENCRYPTED_CACHE_NAME).setEncryptionEnabled(true));
        node.getOrCreateCache(PLAIN_CACHE_NAME);

        PartitionMetaStateRecord partState =
            new PartitionMetaStateRecord(CU.cacheId(ENCRYPTED_CACHE_NAME), 1, OWNING, 0);

        List<DataEntry> mixedEntries = new ArrayList<>(WalSampleRecordsFactory.dataEntries(node, ENCRYPTED_CACHE_NAME));
        mixedEntries.addAll(WalSampleRecordsFactory.dataEntries(node, PLAIN_CACHE_NAME));

        DataRecord mixedData = new DataRecord(mixedEntries, 1_000L);

        EncryptedRecords loggedRecords = new EncryptedRecords(
            logToWal(node, partState),
            logToWal(node, mixedData)
        );

        // After a checkpoint these records are not applied on the next start.
        node.context().cache().context().database().waitForCheckpoint("WAL compatibility test");

        verifyEncryptedRecords(node, loggedRecords);

        return loggedRecords;
    }

    /** Computes expected fields of {@code record} before logging, then writes and flushes it to WAL. */
    private static LoggedRecord logToWal(IgniteEx node, WALRecord record) throws Exception {
        Map<String, String> expectedFields = fieldsAfterWalRoundTrip(record);

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer walPtr = cctx.wal().log(record);

        cctx.wal().flush(walPtr, true);

        return new LoggedRecord(walPtr.index(), walPtr.fileOffset(), expectedFields);
    }

    /**
     * Verifies encrypted WAL records on {@code node}:
     * with encryption keys, WAL deserialization restores {@link LoggedRecord#expectedFields()};
     * without keys, encrypted payloads remain masked while plain entries of the mixed DataRecord remain readable.
     */
    private static void verifyEncryptedRecords(IgniteEx node, EncryptedRecords loggedRecords) throws Exception {
        LoggedRecord partState = loggedRecords.partState();
        LoggedRecord mixedData = loggedRecords.mixedData();

        WalReader withKeys = WalReader.withKeys(node);

        WALRecord partStateWithKeys = withKeys.readAt(partState.walPointer());
        assertSameFields(withKeys, partState.expectedFields(), partStateWithKeys);

        WALRecord mixedDataWithKeys = withKeys.readAt(mixedData.walPointer());
        assertSameFields(withKeys, mixedData.expectedFields(), mixedDataWithKeys);

        WalReader withoutKeys = WalReader.withoutKeys(node);

        WALRecord partStateWithoutKeys = withoutKeys.readAt(partState.walPointer());

        assertTrue("Expected EncryptedRecord without keys", partStateWithoutKeys instanceof EncryptedRecord);

        EncryptedRecord encryptedPartState = (EncryptedRecord)partStateWithoutKeys;

        assertEquals(CU.cacheId(ENCRYPTED_CACHE_NAME), encryptedPartState.groupId());
        assertEquals(RecordType.PART_META_UPDATE_STATE, encryptedPartState.plainRecordType());

        WALRecord mixedDataWithoutKeys = withoutKeys.readAt(mixedData.walPointer());

        assertTrue("Expected DataRecord without keys", mixedDataWithoutKeys instanceof DataRecord);

        List<DataEntry> entries = ((DataRecord)mixedDataWithoutKeys).writeEntries();
        List<GridCacheOperation> expectedOps = WalSampleRecordsFactory.WAL_DATA_OPS;
        int opsCnt = expectedOps.size();

        assertEquals("Unexpected mixed DataRecord size", 2 * opsCnt, entries.size());

        Map<String, String> expectedReadableFields = new LinkedHashMap<>(mixedData.expectedFields());

        for (int i = 0; i < opsCnt; i++) {
            DataEntry encryptedEntry = entries.get(i);

            assertTrue("Expected EncryptedDataEntry marker at index " + i,
                encryptedEntry instanceof EncryptedDataEntry);
            assertNull(encryptedEntry.key());
            assertNull(encryptedEntry.value());

            String encryptedEntryPrefix = "writeEntries[" + i + "].";

            expectedReadableFields.keySet().removeIf(path -> path.startsWith(encryptedEntryPrefix));

            DataEntry plainEntry = entries.get(opsCnt + i);

            assertTrue("Expected UnwrapDataEntry for plain entry at index " + (opsCnt + i),
                plainEntry instanceof UnwrapDataEntry);
            assertEquals(expectedOps.get(i), plainEntry.op());
        }

        assertSameFields(withoutKeys, expectedReadableFields, mixedDataWithoutKeys);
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

    /** Each expected field must match the record read from WAL; extra fields on newer versions are allowed. */
    private static void assertSameFields(
        WalReader reader,
        Map<String, String> expectedFields,
        WALRecord actualRecord
    ) throws Exception {
        List<String> diff = fieldsDiff(expectedFields, recordFields(actualRecord));

        if (!diff.isEmpty()) {
            fail("Fields of WAL record read by " + reader + " differ from expected [type=" +
                expectedFields.get(WalSampleRecordsFactory.TYPE) + "]: " + diff);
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

    /** Reads WAL files from disk via {@link IgniteWalIteratorFactory}, with or without node encryption keys. */
    private static final class WalReader {
        /** Reader name for failure messages. */
        private final String name;

        /** Node storage directories. */
        private final NodeFileTree ft;

        /** Cache context holding encryption keys, or {@code null} for standalone reading without keys. */
        @Nullable private final GridCacheSharedContext<?, ?> cctx;

        /** Logger. */
        private final IgniteLogger log;

        /** */
        private WalReader(
            String name,
            NodeFileTree ft,
            @Nullable GridCacheSharedContext<?, ?> cctx,
            IgniteLogger log
        ) {
            this.name = name;
            this.ft = ft;
            this.cctx = cctx;
            this.log = log;
        }

        /** @return Standalone WAL reader without a running node or encryption keys. */
        static WalReader standalone(String name, NodeFileTree ft, IgniteLogger log) {
            return new WalReader(name, ft, null, log);
        }

        /** @return Standalone WAL reader over {@code node}'s WAL files without using {@code node}'s cache context. */
        static WalReader standaloneFor(IgniteEx node) {
            return standalone("node " + node.version(), node.context().pdsFolderResolver().fileTree(), node.log());
        }

        /** @return WAL reader configured with {@code node}'s encryption keys. */
        static WalReader withKeys(IgniteEx node) {
            return new WalReader(
                "node " + node.version() + " with keys",
                node.context().pdsFolderResolver().fileTree(),
                node.context().cache().context(),
                node.log()
            );
        }

        /** @return WAL reader over {@code node}'s WAL files without encryption keys. */
        static WalReader withoutKeys(IgniteEx node) {
            return standalone(
                "node " + node.version() + " without keys",
                node.context().pdsFolderResolver().fileTree(),
                node.log()
            );
        }

        /** @return Single WAL record read at the exact {@code ptr}. */
        WALRecord readAt(WALPointer ptr) throws IgniteCheckedException {
            try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params().from(ptr))) {
                assertTrue("No WAL record at " + ptr + " when read by " + name, it.hasNext());

                IgniteBiTuple<WALPointer, WALRecord> tup = it.next();

                assertEquals("Unexpected WAL pointer read by " + name, ptr, tup.get1());

                return tup.get2();
            }
        }

        /** @return WAL iterator over segments {@code firstSeg..lastSeg}. */
        WALIterator iterator(long firstSeg, long lastSeg) throws IgniteCheckedException {
            IteratorParametersBuilder segParams = params()
                .from(new WALPointer(firstSeg, 0, 0))
                .to(new WALPointer(lastSeg, Integer.MAX_VALUE, 0))
                .strictBoundsCheck(true);

            return new IgniteWalIteratorFactory(log).iterator(segParams);
        }

        /** @return Base iterator parameters for this reader's WAL directory and key context. */
        private IteratorParametersBuilder params() {
            IteratorParametersBuilder b = new IteratorParametersBuilder()
                .log(log)
                .filesOrDirs(ft.wal());

            return cctx != null ? b.sharedContext(cctx) : b.fileTree(ft);
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return name;
        }
    }

    /** Logged encrypted cache records covering {@code ENCRYPTED_RECORD_V2} and {@code ENCRYPTED_DATA_RECORD_V3}. */
    private record EncryptedRecords(LoggedRecord partState, LoggedRecord mixedData) implements Serializable {}

    /** WAL position of a logged record and the fields expected when reading it back from WAL. */
    private record LoggedRecord(
        long segIdx,
        int fileOff,
        Map<String, String> expectedFields
    ) implements Serializable {
        /** @return Exact position of this record in the WAL segment on disk. */
        WALPointer walPointer() {
            return new WALPointer(segIdx, fileOff, 0);
        }
    }
}

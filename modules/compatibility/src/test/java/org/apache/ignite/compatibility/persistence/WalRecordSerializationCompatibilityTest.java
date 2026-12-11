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
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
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
 * Checks that the current version reads WAL records of a released version (the old node) with the same fields as the
 * old node itself reads from them. Full node recovery from the WAL of the old node is covered by
 * {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** First dedicated WAL segment isolating test records from startup records in segment 0. */
    private static final long FIRST_SEGMENT = 1L;

    /** Dedicated WAL segment count for sample records, forcing the reader across a segment rollover boundary. */
    private static final int SAMPLE_SEGMENTS = 2;

    /** Dedicated WAL segment count for encrypted records before the checkpoint in the next segment. */
    private static final int ENCRYPTED_SEGMENTS = 1;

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
     * Sample records logged and read back on the old node, then read from the same WAL segments by the current version
     * without starting a node.
     */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveResult(file, () -> logSampleRecords((IgniteEx)node)));

        stopAllGrids();

        Map<String, Map<String, String>> oldRecords = loadResult(file);
        Map<String, Map<String, String>> curRecords = readStandalone(SAMPLE_SEGMENTS, oldRecords.keySet());

        assertSameRecords("current version", oldRecords, curRecords);
    }

    /** Records of an encrypted cache: read identically to the old node both without encryption keys and with them. */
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

        EncryptedRecords oldRecords = loadResult(file);
        Set<String> names = oldRecords.withKeys().keySet();

        assertSameRecords("current version without keys",
            oldRecords.withoutKeys(), readStandalone(ENCRYPTED_SEGMENTS, names));

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encrypted.apply(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        assertSameRecords("current version with keys",
            oldRecords.withKeys(), readWithKeys(cur, ENCRYPTED_SEGMENTS, names));
    }

    /**
     * Generates random sample records, writes them into {@link #SAMPLE_SEGMENTS} dedicated WAL segments, and reads
     * them back from disk on {@code node}.
     *
     * @return Field values read by {@code node} from its WAL, by sample name in WAL order.
     */
    static LinkedHashMap<String, Map<String, String>> logSampleRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(DEFAULT_CACHE_NAME);

        Map<String, WALRecord> samples = WalSampleRecordsFactory.samples(node, DEFAULT_CACHE_NAME);

        logToDedicatedSegments(node, samples.values(), SAMPLE_SEGMENTS);

        return readStandalone(node, SAMPLE_SEGMENTS, samples.keySet());
    }

    /**
     * Logs encrypted-cache records into {@link #ENCRYPTED_SEGMENTS} dedicated WAL segment, checkpoints into the next
     * segment, and reads the dedicated segment back on {@code node} both with and without encryption keys.
     */
    private static EncryptedRecords logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(DEFAULT_CACHE_NAME).setEncryptionEnabled(true));

        // ENCRYPTED_DATA_RECORD_V3 marks each entry as ENCRYPTED or PLAIN, so a mixed record needs a plain cache too.
        String plainCache = "plain";
        node.getOrCreateCache(plainCache);

        List<DataEntry> mixedEntries = new ArrayList<>(WalSampleRecordsFactory.dataEntries(node, DEFAULT_CACHE_NAME));
        mixedEntries.addAll(WalSampleRecordsFactory.dataEntries(node, plainCache));

        Map<String, WALRecord> walRecords = new LinkedHashMap<>();
        walRecords.put("PART_META_UPDATE_STATE",
            new PartitionMetaStateRecord(CU.cacheId(DEFAULT_CACHE_NAME), 1, OWNING, 0));
        walRecords.put("ENCRYPTED_DATA_RECORD_V3", new DataRecord(mixedEntries, 1_000L));

        logToDedicatedSegments(node, walRecords.values(), ENCRYPTED_SEGMENTS);

        // After a checkpoint in segment 2, these records are not replayed when the current node starts.
        node.context().cache().context().database().waitForCheckpoint("WAL compatibility test");

        LinkedHashMap<String, Map<String, String>> withKeys =
            readWithKeys(node, ENCRYPTED_SEGMENTS, walRecords.keySet());
        LinkedHashMap<String, Map<String, String>> withoutKeys =
            readStandalone(node, ENCRYPTED_SEGMENTS, walRecords.keySet());

        for (String name : walRecords.keySet()) {
            assertFalse("Encrypted record is readable without keys [record=" + name + ']',
                fieldsDiff(withKeys.get(name), withoutKeys.get(name)).isEmpty());
        }

        return new EncryptedRecords(withKeys, withoutKeys);
    }

    /** Writes {@code walRecords} into {@code segments} dedicated WAL segments starting at {@link #FIRST_SEGMENT}. */
    private static void logToDedicatedSegments(
        IgniteEx node,
        Collection<WALRecord> walRecords,
        int segments
    ) throws Exception {
        assertTrue("Unsupported dedicated segment count: " + segments, segments == 1 || segments == 2);
        assertTrue("Not enough WAL records for " + segments + " dedicated segment(s): " + walRecords.size(),
            walRecords.size() > segments);

        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer firstPtr = null;
        WALPointer lastPtr = null;

        cctx.database().checkpointReadLock();

        try {
            int idx = 0;
            int lastIdx = walRecords.size() - 1;
            int switchAt = segments == 2 ? walRecords.size() / 2 : -1;

            for (WALRecord rec : walRecords) {
                // Dedicated segments isolate test records from startup noise in segment 0 and later checkpoints.
                // When segments == 2, rolling over halfway exercises SWITCH_SEGMENT_RECORD and HEADER_RECORD.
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

        cctx.wal().flush(lastPtr, true);

        assertEquals("Unexpected start segment", FIRST_SEGMENT, firstPtr.index());
        assertEquals("Unexpected end segment", FIRST_SEGMENT + segments - 1, lastPtr.index());
    }

    /** @return {@code segments} dedicated WAL segments read offline without a running node or keys. */
    private LinkedHashMap<String, Map<String, String>> readStandalone(
        int segments,
        Collection<String> recordNames
    ) throws Exception {
        return readSegments("current version", nodeFileTree(CONSISTENT_ID), null, segments, recordNames, log);
    }

    /** @return {@code segments} dedicated WAL segments read standalone without {@code node}'s context or keys. */
    private static LinkedHashMap<String, Map<String, String>> readStandalone(
        IgniteEx node,
        int segments,
        Collection<String> recordNames
    ) throws Exception {
        return readSegments(
            "node " + node.version(),
            node.context().pdsFolderResolver().fileTree(),
            null,
            segments,
            recordNames,
            node.log()
        );
    }

    /** @return {@code segments} dedicated WAL segments read with {@code node}'s encryption keys. */
    private static LinkedHashMap<String, Map<String, String>> readWithKeys(
        IgniteEx node,
        int segments,
        Collection<String> recordNames
    ) throws Exception {
        return readSegments(
            "node " + node.version() + " with keys",
            node.context().pdsFolderResolver().fileTree(),
            node.context().cache().context(),
            segments,
            recordNames,
            node.log()
        );
    }

    /** Reads {@code segments} dedicated WAL segments from disk and extracts fields of every record. */
    private static LinkedHashMap<String, Map<String, String>> readSegments(
        String reader,
        NodeFileTree ft,
        @Nullable GridCacheSharedContext<?, ?> cctx,
        int segments,
        Collection<String> recordNames,
        IgniteLogger log
    ) throws Exception {
        assertFalse("No expected WAL records to read", recordNames.isEmpty());

        long lastSeg = FIRST_SEGMENT + segments - 1;

        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .log(log)
            .filesOrDirs(ft.wal(), ft.walArchive())
            .from(new WALPointer(FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(lastSeg, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);

        if (cctx != null)
            params.sharedContext(cctx);
        else
            params.fileTree(ft);

        List<WALRecord> walRecords = new ArrayList<>();

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                walRecords.add(tup.get2());
        }
        catch (Exception e) {
            String nextRecord = recordNames.stream().skip(walRecords.size()).findFirst().orElse(null);

            throw new IgniteCheckedException("Failed to read the WAL by " + reader +
                " [recordsRead=" + walRecords.size() + ", nextRecord=" + nextRecord + ']', e);
        }

        if (recordNames.size() != walRecords.size()) {
            fail("Record count read by " + reader + " differs from logged count [expected=" + recordNames.size() +
                ", actual=" + walRecords.size() + ", expectedRecords=" + recordNames +
                ", readTypes=" + walRecords.stream().map(WALRecord::type).toList() + ']');
        }

        LinkedHashMap<String, Map<String, String>> res = new LinkedHashMap<>();
        int idx = 0;

        for (String name : recordNames)
            res.put(name, WalSampleRecordsFactory.fields(walRecords.get(idx++)));

        return res;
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

    /** Verifies that every record read by {@code reader} has the same fields as read on the old node. */
    private static void assertSameRecords(
        String reader,
        Map<String, Map<String, String>> oldRecords,
        Map<String, Map<String, String>> curRecords
    ) {
        assertFalse("No WAL records were read on the old node", oldRecords.isEmpty());
        assertEquals("Unexpected WAL record sequence read by " + reader,
            new ArrayList<>(oldRecords.keySet()), new ArrayList<>(curRecords.keySet()));

        List<String> diffs = new ArrayList<>();

        oldRecords.forEach((name, oldFields) -> {
            List<String> diff = fieldsDiff(oldFields, curRecords.get(name));

            if (!diff.isEmpty())
                diffs.add(name + ": " + diff);
        });

        if (!diffs.isEmpty())
            fail("Fields of WAL records read by " + reader + " differ from old node:\n" + String.join("\n", diffs));
    }

    /**
     * @return Expected fields that are absent from {@code actual} or have another value there; newer Ignite versions
     *      may add fields to existing record classes, so extra fields in {@code actual} are allowed.
     */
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

    /** Field maps read from the encrypted WAL segment on the old node with and without encryption keys. */
    private record EncryptedRecords(
        Map<String, Map<String, String>> withKeys,
        Map<String, Map<String, String>> withoutKeys
    ) implements Serializable {}
}

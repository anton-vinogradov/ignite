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

import java.io.File;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;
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
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.EncryptedRecord;
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
import org.apache.ignite.internal.pagemem.wal.record.UnwrapDataEntry;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIO;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.ByteBufferExpander;
import org.apache.ignite.internal.processors.cache.persistence.wal.SegmentEofException;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.io.SimpleFileInput;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.X;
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
    /**
     * Names (not enum constants, as this code runs on {@link #oldVer} too) of record types that have a class,
     * but no node writes them: the constructors of the three B+tree records throw, {@code ENCRYPTED_RECORD} is
     * created only by the reader when keys are absent, and {@code MASTER_KEY_CHANGE_RECORD} is superseded by V2.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE",
        "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD"
    );

    /**
     * Binary class names (not class literals, as this code runs on {@link #oldVer} too) of enums whose ordinal
     * is stored in WAL records.
     */
    static final Set<String> ORDINAL_ENUMS = Set.of(
        "org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState",
        "org.apache.ignite.transactions.TransactionState",
        "org.apache.ignite.internal.processors.cache.GridCacheOperation",
        "org.apache.ignite.internal.pagemem.wal.record.ExchangeRecord$Type"
    );

    /** Cache name. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Name of the cache that is never encrypted. */
    private static final String PLAIN_CACHE_NAME = "wal-record-compatibility-plain-cache";

    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Cache key. */
    private static final Integer KEY = 1;

    /** Cache value. */
    private static final String VAL = "wal-record-compatibility-value";

    /** State of the transaction record logged into a segment. */
    private static final TransactionState TX_STATE = TransactionState.PREPARED;

    /** Timestamp of the transaction record logged into a segment. */
    private static final long TX_TIME = 1_000L;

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

    /** A record of each writable class, serialized by the old node. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        SerializedRecords old = fromOldNode(
            WalRecordSerializationCompatibilityTest::persistent,
            WalRecordSerializationCompatibilityTest::serializeRecords
        );

        assertFalse("Old node exported no WAL records", old.bytes().isEmpty());

        IgniteEx cur = startGrid(0);

        cur.getOrCreateCache(CACHE_NAME);

        Map<String, String> errors = new TreeMap<>();

        for (Map.Entry<Integer, byte[]> e : old.bytes().entrySet()) {
            RecordType type = RecordType.fromIndex(e.getKey());

            try {
                assertNotNull("Unknown WAL record type: " + e.getKey(), type);

                assertSameFields(old.fields().get(e.getKey()), readFields(cur, old.serVer(), type, e.getValue()));
            }
            catch (Throwable err) {
                errors.put(type == null ? "index " + e.getKey() : type.name(), err.toString());
            }
        }

        Map<String, List<String>> enums = enumConstants();

        old.enums().forEach((cls, consts) -> {
            List<String> curConsts = enums.get(cls);

            if (curConsts == null)
                errors.put(cls, "Unknown enum class");
            else if (!consts.equals(curConsts.subList(0, Math.min(consts.size(), curConsts.size()))))
                errors.put(cls + " constants by number", "[expected=" + consts + ", actual=" + curConsts + ']');
        });

        assertTrue("WAL records of " + oldVer + " are incompatible with the current code: " + errors, errors.isEmpty());
    }

    /** A record in a WAL segment of the old node. Recovery from the WAL of the old node: {@link PersistenceBasicCompatibilityTest}. */
    @Test
    public void testOldSegmentReadByCurrent() throws Exception {
        LoggedRecord logged = fromOldNode(
            WalRecordSerializationCompatibilityTest::persistent,
            WalRecordSerializationCompatibilityTest::logTxRecord
        );

        TxRecord rec = (TxRecord)readWalAt(logged, null);

        assertSameFields(logged.fields(), WalSampleRecordsFactory.fields(rec));

        // Guards against a field that both readers lose.
        assertEquals(TX_STATE, rec.state());
        assertEquals(TX_TIME, rec.timestamp());
    }

    /** Records of an encrypted cache: read with the keys, encrypted entries not readable without them. */
    @Test
    public void testOldEncryptedRecordsReadByCurrent() throws Exception {
        EncryptedRecords logged = fromOldNode(
            WalRecordSerializationCompatibilityTest::encrypted,
            WalRecordSerializationCompatibilityTest::logEncryptedRecords
        );

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encrypted(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        GridCacheSharedContext<?, ?> cctx = cur.context().cache().context();

        assertSameFields(logged.partState().fields(), WalSampleRecordsFactory.fields(readWalAt(logged.partState(), cctx)));
        assertSameFields(logged.data().fields(), WalSampleRecordsFactory.fields(readWalAt(logged.data(), cctx)));

        EncryptedRecord partStateWithoutKeys = (EncryptedRecord)readWalAt(logged.partState(), null);

        assertEquals(CU.cacheId(CACHE_NAME), partStateWithoutKeys.groupId());
        assertEquals(RecordType.PART_META_UPDATE_STATE, partStateWithoutKeys.plainRecordType());

        DataRecord dataWithoutKeys = (DataRecord)readWalAt(logged.data(), null);

        assertEquals(4, dataWithoutKeys.entryCount());

        DataEntry encUpdate = dataWithoutKeys.get(0);
        DataEntry encDelete = dataWithoutKeys.get(1);
        UnwrapDataEntry plainUpdate = (UnwrapDataEntry)dataWithoutKeys.get(2);
        UnwrapDataEntry plainDelete = (UnwrapDataEntry)dataWithoutKeys.get(3);

        assertNull(encUpdate.key());
        assertNull(encUpdate.value());
        assertNull(encDelete.key());
        assertNull(encDelete.value());
        assertEquals(KEY, plainUpdate.unwrappedKey());
        assertEquals(VAL, plainUpdate.unwrappedValue());
        assertEquals(KEY, plainDelete.unwrappedKey());
        assertNull(plainDelete.value());
    }

    /** @return A record of each writable class, serialized and read back by the node. */
    static SerializedRecords serializeRecords(IgniteEx node) throws Exception {
        return serializeRecords(node, WalSampleRecordsFactory.recordClasses());
    }

    /** @return A record of each writable class from {@code classes}, serialized and read back by the node. */
    static SerializedRecords serializeRecords(
        IgniteEx node,
        Map<RecordType, Class<? extends WALRecord>> classes
    ) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(CACHE_NAME);

        int serVer = node.context().cache().context().wal().serializerVersion();

        List<DataEntry> entries = dataEntries(node, CACHE_NAME);

        Map<Integer, byte[]> bytes = new TreeMap<>();
        Map<Integer, Map<String, String>> fields = new TreeMap<>();

        for (Map.Entry<RecordType, Class<? extends WALRecord>> e : classes.entrySet()) {
            RecordType type = e.getKey();

            if (NOT_WRITTEN.contains(type.name()))
                continue;

            WALRecord rec = WalSampleRecordsFactory.create(e.getValue(), entries);

            byte[] serialized = serialize(serializer(node, serVer, type), rec);

            bytes.put(type.index(), serialized);
            fields.put(type.index(), readFields(node, serVer, type, serialized));
        }

        return new SerializedRecords(serVer, bytes, fields, enumConstants());
    }

    /** @return Position and fields of a transaction record logged into the WAL segment. */
    private static LoggedRecord logTxRecord(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        return logToWal(node, new TxRecord(TX_STATE, new GridCacheVersion(2, 3L, 4, 5), new GridCacheVersion(6, 7L, 8, 9),
            Map.of((short)1, List.of((short)2, (short)3)), TX_TIME));
    }

    /** @return Positions of the partition state and mixed data records logged for an encrypted cache. */
    private static EncryptedRecords logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(CACHE_NAME).setEncryptionEnabled(true));
        node.getOrCreateCache(PLAIN_CACHE_NAME);

        List<DataEntry> entries = new ArrayList<>(dataEntries(node, CACHE_NAME));

        entries.addAll(dataEntries(node, PLAIN_CACHE_NAME));

        EncryptedRecords res = new EncryptedRecords(
            logToWal(node, new PartitionMetaStateRecord(CU.cacheId(CACHE_NAME), 1, OWNING, 0)),
            logToWal(node, new DataRecord(entries, 1_000L))
        );

        // The remote JVM is killed on stop; a checkpoint lets the current node load keys from metastorage without replaying synthetic WAL.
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

    /** Runs the action on a node of {@link #oldVer}, stops the node and returns the result. */
    @SuppressWarnings("unchecked")
    private <T extends Serializable> T fromOldNode(
        IgniteInClosure<IgniteConfiguration> cfg,
        OldNodeAction<T> action
    ) throws Exception {
        String file = tmp.newFile().getPath();

        try {
            startGrid(1, oldVer, cfg, node -> saveResult(file, (IgniteEx)node, action));
        }
        finally {
            stopAllGrids();
        }

        Object res = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        if (res instanceof OldNodeFailure err)
            fail("Action failed on the old node [oldVer=" + oldVer + "]: " + err.trace());

        return (T)res;
    }

    /** Saves the result or failure to the file: throwing from the startup closure would time out waiting for node join. */
    private static void saveResult(String file, IgniteEx node, OldNodeAction<?> action) {
        Serializable res;

        try {
            res = action.run(node);
        }
        catch (Throwable e) {
            node.log().error("Failed to prepare WAL records on the old node", e);

            res = new OldNodeFailure(X.getFullStackTrace(e));
        }

        try {
            Files.write(Paths.get(file), U.toBytes(res));
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** @return Record that the standard WAL reader reads at the position. */
    private WALRecord readWalAt(LoggedRecord logged, @Nullable GridCacheSharedContext<?, ?> cctx) throws IgniteCheckedException {
        NodeFileTree ft = nodeFileTree(CONSISTENT_ID);

        IteratorParametersBuilder params = new IteratorParametersBuilder().sharedContext(cctx)
            .filesOrDirs(ft.walArchive(), ft.wal()).from(new WALPointer(logged.idx(), logged.off(), 0));

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            IgniteBiTuple<WALPointer, WALRecord> tup = it.next();

            assertEquals(logged.idx(), tup.get1().index());
            assertEquals(logged.off(), tup.get1().fileOffset());

            return tup.get2();
        }
    }

    /** Each expected field must have the same value; other fields are allowed. */
    private static void assertSameFields(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = new ArrayList<>();

        expected.forEach((path, val) -> {
            if (!val.equals(actual.get(path)))
                diff.add(path + " [expected=" + val + ", actual=" + actual.getOrDefault(path, "no such field") + ']');
        });

        if (!diff.isEmpty()) {
            Map<String, String> added = new TreeMap<>(actual);

            expected.keySet().forEach(added::remove);

            fail("Fields of the WAL record differ [type=" + expected.get(WalSampleRecordsFactory.TYPE) +
                ", diff=" + diff + ", currentOnly=" + added + ']');
        }
    }

    /** @return Fields of the record read from the bytes. */
    private static Map<String, String> readFields(IgniteEx node, int serVer, RecordType type, byte[] bytes) throws Exception {
        try {
            return WalSampleRecordsFactory.fields(deserialize(serializer(node, serVer, type), bytes));
        }
        catch (Exception e) {
            // The reader stops at a switch segment record.
            if (e instanceof SegmentEofException && type == RecordType.SWITCH_SEGMENT_RECORD)
                return Map.of("segment end", "true");

            throw new IgniteCheckedException("Failed to read a WAL record [type=" + type + ']', e);
        }
    }

    /** @return Serializer: only version 1 writes header records. */
    private static RecordSerializer serializer(IgniteEx node, int serVer, RecordType type) throws IgniteCheckedException {
        return new RecordSerializerFactoryImpl(node.context().cache().context())
            .createSerializer(type == RecordType.HEADER_RECORD ? 1 : serVer);
    }

    /** @return Bytes of the record as in a WAL segment. */
    private static byte[] serialize(RecordSerializer ser, WALRecord rec) throws IgniteCheckedException {
        int size = ser.size(rec);

        rec.size(size);
        rec.position(new WALPointer(0, 0, size));

        ByteBuffer buf = ByteBuffer.allocate(size).order(GridUnsafe.NATIVE_BYTE_ORDER);

        ser.writeRecord(rec, buf);

        assertEquals("Serialized size mismatch [type=" + rec.type() + ']', size, buf.position());

        return buf.array();
    }

    /** @return Record read from the bytes through a temporary file. */
    private static WALRecord deserialize(RecordSerializer ser, byte[] bytes) throws Exception {
        File file = File.createTempFile("wal-record-compat-", ".wal");

        try {
            Files.write(file.toPath(), bytes);

            try (FileIO io = new DataStorageConfiguration().getFileIOFactory().create(file, StandardOpenOption.READ);
                 ByteBufferExpander buf = new ByteBufferExpander(4 * 1024, GridUnsafe.NATIVE_BYTE_ORDER)) {
                return ser.readRecord(new SimpleFileInput(io, buf), new WALPointer(0, 0, 0));
            }
        }
        finally {
            U.delete(file);
        }
    }

    /** @return Entries of a data record: an update and a removal. */
    private static List<DataEntry> dataEntries(IgniteEx node, String cacheName) {
        int cacheId = CU.cacheId(cacheName);

        CacheObjectContext coCtx = node.context().cache().context().cacheContext(cacheId).cacheObjectContext();

        IgniteCacheObjectProcessor co = node.context().cacheObjects();

        KeyCacheObject key = co.toCacheKeyObject(coCtx, null, KEY, false);

        CacheObject val = co.toCacheObject(coCtx, VAL, false);

        return List.of(
            new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(2, 3L, 4, 5),
                new GridCacheVersion(6, 7L, 8, 9), Long.MAX_VALUE, 1, 5, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, null, GridCacheOperation.DELETE, null,
                new GridCacheVersionEx(10, 11, 12L, new GridCacheVersion(13, 14L, 15, 16)), 0, 1, 6,
                (byte)(DataEntry.PRELOAD_FLAG | DataEntry.FROM_STORE_FLAG)));
    }

    /** Makes the node persistent on loopback. */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** Configures a persistent node with keystore encryption. */
    private static void encrypted(IgniteConfiguration cfg) {
        persistent(cfg);

        KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

        encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
        encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

        cfg.setEncryptionSpi(encSpi);
    }

    /** @return Constant names of the enums present in this version that records keep by number. */
    private static Map<String, List<String>> enumConstants() {
        Map<String, List<String>> res = new TreeMap<>();

        for (String clsName : ORDINAL_ENUMS) {
            Class<?> cls;

            try {
                cls = Class.forName(clsName, false, WALRecord.class.getClassLoader());
            }
            catch (ClassNotFoundException ignore) {
                // An enum added in a newer version is absent on oldVer.
                continue;
            }

            Object[] consts = cls.getEnumConstants();

            assertNotNull("Not an enum class: " + clsName, consts);

            res.put(clsName, Stream.of(consts).map(c -> ((Enum<?>)c).name()).toList());
        }

        return res;
    }

    /** Action on the old node. */
    @FunctionalInterface
    private interface OldNodeAction<T extends Serializable> extends Serializable {
        /** @return Serializable result for the test. */
        T run(IgniteEx node) throws Exception;
    }

    /** Failure of an action on the old node. */
    private record OldNodeFailure(String trace) implements Serializable {}

    /** Result of {@link #serializeRecords}. */
    record SerializedRecords(
        int serVer,
        Map<Integer, byte[]> bytes,
        Map<Integer, Map<String, String>> fields,
        Map<String, List<String>> enums
    ) implements Serializable {}

    /** Position of a logged record and its fields. */
    private record LoggedRecord(long idx, int off, Map<String, String> fields) implements Serializable {}

    /** Positions of the two records logged in {@link #logEncryptedRecords}. */
    private record EncryptedRecords(LoggedRecord partState, LoggedRecord data) implements Serializable {}
}

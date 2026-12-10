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

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.FullPageId;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.KeyCacheObjectImpl;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.tree.DataInnerIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

/** Generates sample WAL records with random field values by field type, and lists the field values of a record. */
public class WalSampleRecordsFactory {
    /** Ignite package. */
    private static final String IGNITE_PKG = "org.apache.ignite.";

    /** Key of the record type among the field values. */
    static final String TYPE = "type()";

    /**
     * Types of the record classes that no node writes: the constructors of the three B+tree records throw,
     * {@code ENCRYPTED_RECORD} is created only by the reader when encryption keys are absent, and
     * {@code MASTER_KEY_CHANGE_RECORD} is superseded by V2.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /** IO of B+tree rows. */
    private static final BPlusIO<?> ROW_IO = DataInnerIO.VERSIONS.forVersion(1);

    /** Size of a collection. */
    private static final int ELEM_CNT = 2;

    /** Random source. */
    private final Random rnd = ThreadLocalRandom.current();

    /** Cache object context for marshaling generated keys and values. */
    private final CacheObjectContext coCtx;

    /** Sample data entries shared by data records. */
    private final List<DataEntry> entries;

    /** */
    private WalSampleRecordsFactory(IgniteEx node, String cacheName) throws Exception {
        int cacheId = CU.cacheId(cacheName);

        this.coCtx = node.context().cache().context().cacheContext(cacheId).cacheObjectContext();
        this.entries = createDataEntries(cacheId);
    }

    /** @return Sample record for each writable record class and each enum constant accepted by record fields or constructors. */
    static Map<String, WALRecord> samples(IgniteEx node, String cacheName) throws Exception {
        return new WalSampleRecordsFactory(node, cacheName).createSamples();
    }

    /** @return Sample data entries for all WAL-supported {@link GridCacheOperation}s. */
    static List<DataEntry> dataEntries(IgniteEx node, String cacheName) throws Exception {
        return new WalSampleRecordsFactory(node, cacheName).entries;
    }

    /** @return Expected field values of {@code rec} after an unencrypted WAL round-trip. */
    static Map<String, String> expectedFields(WALRecord rec) throws Exception {
        Map<String, String> res = fields(rec);

        // RecordDataV2Serializer reads CDC_DATA_RECORD back into base DataRecord (type DATA_RECORD_V2).
        if (rec.type() == RecordType.CDC_DATA_RECORD)
            res.put(TYPE, RecordType.DATA_RECORD_V2.name());

        // Unencrypted PAGE_RECORD does not store realPageSize on disk; reader sets default page size.
        if (rec.type() == RecordType.PAGE_RECORD)
            res.put("realPageSize", String.valueOf(DataStorageConfiguration.DFLT_PAGE_SIZE));

        // META_PAGE_INIT stores only pageId on disk; reader constructor sets newPageId = pageId.
        if (rec.type() == RecordType.META_PAGE_INIT)
            res.put("newPageId", res.get("pageId"));

        // Deprecated field is not read by RecordDataV1Serializer; writer always stores 0 on disk.
        if (rec.type() == RecordType.PART_META_UPDATE_STATE)
            res.put("updateCounter", "0");

        // DATA_PAGE_REMOVE_RECORD and MASTER_KEY_CHANGE_RECORD_V2 store item/key IDs as one unsigned byte.
        if (rec.type() == RecordType.DATA_PAGE_REMOVE_RECORD)
            res.put("itemId", String.valueOf(Integer.parseInt(res.get("itemId")) & 0xFF));

        if (rec.type() == RecordType.MASTER_KEY_CHANGE_RECORD_V2)
            res.replaceAll((path, val) -> path.endsWith(".val.id") ? String.valueOf(Integer.parseInt(val) & 0xFF) : val);

        return res;
    }

    /** @return Record classes that a node writes, by type. */
    private static Map<RecordType, Class<?>> recordClasses() throws Exception {
        Map<RecordType, Class<?>> res = new EnumMap<>(RecordType.class);

        for (String clsName : classNames()) {
            Class<?> cls = Class.forName(clsName, false, WALRecord.class.getClassLoader());

            if (!WALRecord.class.isAssignableFrom(cls) || Modifier.isAbstract(cls.getModifiers()))
                continue;

            RecordType type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();

            // Stubs and wrappers have no type.
            if (type == null || NOT_WRITTEN.contains(type.name()))
                continue;

            res.put(type, cls);
        }

        return res;
    }

    /** @return Record with every field set to a random value matching its type. */
    private WALRecord create(Class<?> cls) throws Exception {
        return (WALRecord)fill(GridUnsafe.allocateInstance(cls));
    }

    /** @return Field values of the record by field path. */
    static Map<String, String> fields(WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put(TYPE, String.valueOf(rec.type()));

        if (rec instanceof PartitionMetaStateRecord partRec)
            res.put("partitionState()", String.valueOf(GridDhtPartitionState.fromOrdinal(partRec.state())));

        addFields(rec, "", res);

        return res;
    }

    /** @return Names of the classes located with {@link WALRecord}. */
    private static List<String> classNames() throws Exception {
        Path src = Paths.get(WALRecord.class.getProtectionDomain().getCodeSource().getLocation().toURI());

        try (FileSystem jar = Files.isDirectory(src) ? null : FileSystems.newFileSystem(src, (ClassLoader)null)) {
            Path root = jar == null ? src : jar.getPath("/");

            String ext = ".class";

            try (Stream<Path> files = Files.walk(root)) {
                return files
                    .map(file -> root.relativize(file).toString().replace(root.getFileSystem().getSeparator(), "."))
                    .filter(name -> name.endsWith(ext))
                    .map(name -> name.substring(0, name.length() - ext.length()))
                    .collect(Collectors.toList());
            }
        }
    }

    /** @return Non-shadowed instance fields, except the ones of {@link WALRecord} itself or network {@code AbstractMessage}. */
    private static List<Field> instanceFields(Object obj) {
        List<Field> res = new ArrayList<>();
        Set<String> names = new HashSet<>();

        for (Class<?> cls = obj.getClass();
             cls != WALRecord.class && cls != Object.class && !"AbstractMessage".equals(cls.getSimpleName());
             cls = cls.getSuperclass()) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && names.add(fld.getName())) {
                    fld.setAccessible(true);

                    res.add(fld);
                }
            }
        }

        return res;
    }

    /** @return The object with every field set to a random value matching its type. */
    private Object fill(Object obj) throws Exception {
        for (Field fld : instanceFields(obj)) {
            Object val = obj instanceof DataRecord && fld.getType() == Object.class ? entries : value(fld.getGenericType());

            fld.set(obj, val);
        }

        return obj;
    }

    /** @return Random non-default value of the type. */
    private Object value(Type type) throws Exception {
        if (type instanceof ParameterizedType paramType) {
            Class<?> raw = (Class<?>)paramType.getRawType();
            Type[] args = paramType.getActualTypeArguments();

            if (raw == Map.class) {
                Map<Object, Object> map = new HashMap<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    map.put(value(args[0]), value(args[1]));

                return map;
            }

            if (raw == Collection.class || raw == List.class || raw == Set.class) {
                Collection<Object> col = raw == Set.class ? new HashSet<>() : new ArrayList<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    col.add(value(args[0]));

                return col;
            }

            if (IgniteBiTuple.class.isAssignableFrom(raw))
                return raw.getConstructor(Object.class, Object.class).newInstance(value(args[0]), value(args[1]));

            type = raw;
        }

        Class<?> cls = (Class<?>)type;

        // Always true: catches both uninitialized default false and inverted values.
        if (cls == boolean.class || cls == Boolean.class)
            return true;

        // Small: may be a partition state ordinal (0..4).
        if (cls == byte.class || cls == Byte.class)
            return (byte)(1 + rnd.nextInt(4));

        // Non-zero high byte to detect 1-byte truncation, within unsigned short range for 2-byte int fields in WAL.
        if (cls == short.class || cls == Short.class)
            return (short)(256 + rnd.nextInt(30_000));

        if (cls == int.class || cls == Integer.class)
            return 256 + rnd.nextInt(30_000);

        if (cls == long.class || cls == Long.class)
            return 1L + rnd.nextInt(1_000_000);

        if (cls == String.class)
            return "str-" + (1 + rnd.nextInt(1_000_000));

        if (cls == UUID.class)
            return new UUID(rnd.nextLong(), rnd.nextLong());

        // A B+tree row.
        if (cls == byte[].class)
            return randomBytes(ROW_IO.getItemSize());

        if (cls.isEnum()) {
            Object[] consts = cls.getEnumConstants();

            return consts[rnd.nextInt(consts.length)];
        }

        Object special = igniteValue(cls);

        if (special != null)
            return special;

        if (cls.getName().startsWith(IGNITE_PKG) && !Modifier.isAbstract(cls.getModifiers()))
            return fill(GridUnsafe.allocateInstance(cls));

        throw new IgniteException("No value for a field of such type [type=" + cls.getName() + ']');
    }

    /** Adds the field values of the object under the path. */
    private static void addFields(@Nullable Object obj, String path, Map<String, String> res) throws Exception {
        if (obj != null && obj.getClass().isArray() && !(obj instanceof byte[])) {
            List<Object> elems = new ArrayList<>();

            for (int i = 0; i < Array.getLength(obj); i++)
                elems.add(Array.get(obj, i));

            obj = elems;
        }

        if (obj == null || obj instanceof Number || obj instanceof Boolean || obj instanceof String || obj instanceof UUID)
            res.put(path, String.valueOf(obj));
        else if (obj instanceof Enum)
            res.put(path, ((Enum<?>)obj).name());
        else if (obj instanceof byte[])
            res.put(path, Arrays.toString((byte[])obj));
        else if (obj instanceof Collection || obj instanceof Map) {
            List<Map<String, String>> elems = new ArrayList<>();

            for (Object elem : obj instanceof Map ? ((Map<?, ?>)obj).entrySet() : (Collection<?>)obj) {
                Map<String, String> elemVals = new TreeMap<>();

                if (elem instanceof Map.Entry<?, ?> e) {
                    addFields(e.getKey(), "key", elemVals);
                    addFields(e.getValue(), "val", elemVals);
                }
                else
                    addFields(elem, "", elemVals);

                elems.add(elemVals);
            }

            // Sets and maps have no order.
            if (!(obj instanceof List))
                elems.sort(Comparator.comparing(Object::toString));

            res.put(path + ".size", String.valueOf(elems.size()));

            for (int i = 0; i < elems.size(); i++) {
                String elemPath = path + '[' + i + ']';

                elems.get(i).forEach((k, v) -> res.put(k.isEmpty() ? elemPath : elemPath + '.' + k, v));
            }
        }
        else if (obj instanceof CacheObject)
            res.put(path, ((CacheObject)obj).cacheObjectType() + ":" + Arrays.toString(((CacheObject)obj).valueBytes(null)));
        else if (obj instanceof PageIO)
            res.put(path, ((PageIO)obj).getType() + ":" + ((PageIO)obj).getVersion());
        // A context of cache objects is not data.
        else if (!(obj instanceof CacheObjectValueContext)) {
            if (!obj.getClass().getName().startsWith(IGNITE_PKG))
                throw new IgniteException("No rule to tell the value of a field [field=" + path + ", type=" + obj.getClass() + ']');

            for (Field fld : instanceFields(obj)) {
                Object val = obj instanceof DataRecord rec && fld.getType() == Object.class ? rec.writeEntries() : fld.get(obj);

                addFields(val, path.isEmpty() ? fld.getName() : path + '.' + fld.getName(), res);
            }
        }
    }

    /** @return Generated samples for all writable record classes and their enum constants. */
    private Map<String, WALRecord> createSamples() throws Exception {
        Map<String, WALRecord> res = new LinkedHashMap<>();

        for (Map.Entry<RecordType, Class<?>> e : recordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<?> cls = e.getValue();

            // Written and read by the WAL manager itself when opening and rolling over segments.
            if (type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD)
                continue;

            res.put(type.name(), create(cls));

            addEnumSamples(cls, res);
        }

        return res;
    }

    /** Adds a sample record per constant for any enum accepted by {@code cls} fields or constructors. */
    private void addEnumSamples(Class<?> cls, Map<String, WALRecord> res) throws Exception {
        for (Field fld : instanceFields(GridUnsafe.allocateInstance(cls))) {
            if (!fld.getType().isEnum())
                continue;

            for (Object constant : fld.getType().getEnumConstants()) {
                String name = cls.getSimpleName() + '.' + ((Enum<?>)constant).name();
                WALRecord rec = create(cls);

                fld.set(rec, constant);

                res.put(name, rec);
            }
        }

        Constructor<?> enumCtor = Arrays.stream(cls.getDeclaredConstructors())
            .filter(c -> Arrays.stream(c.getParameterTypes()).anyMatch(Class::isEnum))
            .max(Comparator.comparingInt(Constructor::getParameterCount))
            .orElse(null);

        if (enumCtor == null)
            return;

        enumCtor.setAccessible(true);

        Class<?>[] rawTypes = enumCtor.getParameterTypes();
        Type[] genTypes = enumCtor.getGenericParameterTypes();

        for (int p = 0; p < rawTypes.length; p++) {
            if (!rawTypes[p].isEnum())
                continue;

            for (Object constant : rawTypes[p].getEnumConstants()) {
                String name = cls.getSimpleName() + '.' + ((Enum<?>)constant).name();

                if (!res.containsKey(name)) {
                    Object[] args = new Object[genTypes.length];

                    for (int j = 0; j < genTypes.length; j++)
                        args[j] = j == p ? constant : value(genTypes[j]);

                    res.put(name, (WALRecord)enumCtor.newInstance(args));
                }
            }
        }
    }

    /** @return Value for Ignite types with internal invariants, or {@code null} to use generic field filling. */
    @Nullable private Object igniteValue(Class<?> cls) throws IgniteCheckedException {
        if (BPlusIO.class.isAssignableFrom(cls))
            return ROW_IO;

        if (cls == FullPageId.class)
            return new FullPageId(1L + rnd.nextInt(1_000_000), 1 + rnd.nextInt(250));

        if (cls == IgniteProductVersion.class) {
            return new IgniteProductVersion(
                (byte)(1 + rnd.nextInt(10)),
                (byte)(1 + rnd.nextInt(10)),
                (byte)(1 + rnd.nextInt(10)),
                1L + rnd.nextInt(1_000_000),
                randomBytes(IgniteProductVersion.REV_HASH_SIZE));
        }

        if (cls == KeyCacheObject.class) {
            KeyCacheObject key = new KeyCacheObjectImpl(1 + rnd.nextInt(1_000), null, -1);
            key.valueBytes(coCtx);

            return key;
        }

        if (cls == CacheObject.class) {
            CacheObject val = new CacheObjectImpl("val-" + (1 + rnd.nextInt(1_000)), null);
            val.valueBytes(coCtx);

            return val;
        }

        // Partitions must ascend.
        if (cls == CacheState.class) {
            CacheState state = new CacheState(ELEM_CNT);
            int basePart = 1 + rnd.nextInt(1_000);

            for (int i = 0; i < ELEM_CNT; i++) {
                state.addPartitionState(
                    basePart + i,
                    1L + rnd.nextInt(10_000),
                    1L + rnd.nextInt(100_000),
                    (byte)(1 + rnd.nextInt(3)));
            }

            return state;
        }

        return null;
    }

    /** @return Random {@link DataEntry} samples for all four WAL-allowed {@link GridCacheOperation}s. */
    private List<DataEntry> createDataEntries(int cacheId) throws Exception {
        List<DataEntry> res = new ArrayList<>();

        for (GridCacheOperation op : List.of(
            GridCacheOperation.READ, GridCacheOperation.CREATE, GridCacheOperation.UPDATE, GridCacheOperation.DELETE)) {
            boolean del = op == GridCacheOperation.DELETE;

            res.add(new DataEntry(
                cacheId,
                (KeyCacheObject)value(KeyCacheObject.class),
                del ? null : (CacheObject)value(CacheObject.class),
                op,
                del ? null : (GridCacheVersion)value(GridCacheVersion.class),
                (GridCacheVersion)value(del ? GridCacheVersionEx.class : GridCacheVersion.class),
                (Long)value(long.class),
                (Integer)value(int.class),
                (Long)value(long.class),
                (Byte)value(byte.class)));
        }

        return res;
    }

    /** @return Random byte array of length {@code len}. */
    private byte[] randomBytes(int len) {
        byte[] bytes = new byte[len];

        rnd.nextBytes(bytes);

        return bytes;
    }
}

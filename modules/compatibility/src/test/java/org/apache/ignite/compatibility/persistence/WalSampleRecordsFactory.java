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
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.ignite.IgniteException;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.internal.pagemem.FullPageId;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.PageSnapshot;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.MetaPageInitRecord;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.tree.DataInnerIO;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

/** Creates a WAL record of each class with every field set, and lists the field values of a record. */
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

    /** @return Record classes that a node writes, by type. */
    static Map<RecordType, Class<?>> recordClasses() throws Exception {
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

    /** @return Record with every field set; {@code entries} go into data records. */
    static WALRecord create(Class<?> cls, List<DataEntry> entries) throws Exception {
        return (WALRecord)fill(GridUnsafe.allocateInstance(cls), null, entries);
    }

    /** @return Field values of the record by field path. */
    static Map<String, String> fields(WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put(TYPE, String.valueOf(rec.type()));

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
    private static Map<String, Field> instanceFields(Object obj) {
        Map<String, Field> res = new LinkedHashMap<>();

        for (Class<?> cls = obj.getClass();
             cls != WALRecord.class && cls != Object.class && !"AbstractMessage".equals(cls.getSimpleName());
             cls = cls.getSuperclass()) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers())) {
                    fld.setAccessible(true);

                    res.putIfAbsent(fld.getName(), fld);
                }
            }
        }

        return res;
    }

    /** @return The object with every field set. */
    private static Object fill(Object obj, @Nullable String path, List<DataEntry> entries) throws Exception {
        Map<String, Field> fields = instanceFields(obj);

        for (Field fld : fields.values()) {
            String fldPath = (path == null ? fld.getDeclaringClass().getSimpleName() : path) + '.' + fld.getName();

            fld.set(obj, fieldValue(obj, fld, fldPath, entries));
        }

        // META_PAGE_INIT stores only pageId in WAL and initializes newPageId from it on read.
        if (obj instanceof MetaPageInitRecord rec)
            fields.get("newPageId").set(rec, rec.pageId());

        return obj;
    }

    /** @return Non-default value for the field, respecting WAL format constraints. */
    private static Object fieldValue(Object obj, Field fld, String path, List<DataEntry> entries) throws Exception {
        // Unencrypted PAGE_RECORD stores DFLT_PAGE_SIZE bytes and initializes realPageSize to DFLT_PAGE_SIZE on read.
        if (obj instanceof PageSnapshot) {
            if (fld.getType() == byte[].class)
                return bytes(Integer.toUnsignedLong(path.hashCode()), DataStorageConfiguration.DFLT_PAGE_SIZE);

            if ("realPageSize".equals(fld.getName()))
                return DataStorageConfiguration.DFLT_PAGE_SIZE;
        }

        // PART_META_UPDATE_STATE always writes 0 for the deprecated updateCounter field.
        if (obj instanceof PartitionMetaStateRecord && "updateCounter".equals(fld.getName()))
            return 0L;

        if (obj instanceof DataRecord && fld.getType() == Object.class)
            return entries;

        return value(fld.getGenericType(), path, entries);
    }

    /** @return Non-default value of the type. */
    private static Object value(Type type, String path, List<DataEntry> entries) throws Exception {
        if (type instanceof ParameterizedType paramType) {
            Class<?> raw = (Class<?>)paramType.getRawType();
            Type[] args = paramType.getActualTypeArguments();

            if (raw == Map.class) {
                Map<Object, Object> map = new HashMap<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    map.put(value(args[0], path + ".key" + i, entries), value(args[1], path + ".val" + i, entries));

                return map;
            }

            if (raw == Collection.class || raw == List.class || raw == Set.class) {
                Collection<Object> col = raw == Set.class ? new HashSet<>() : new ArrayList<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    col.add(value(args[0], path + ".elem" + i, entries));

                return col;
            }

            if (IgniteBiTuple.class.isAssignableFrom(raw)) {
                return raw.getConstructor(Object.class, Object.class)
                    .newInstance(value(args[0], path + ".1", entries), value(args[1], path + ".2", entries));
            }

            type = raw;
        }

        Class<?> cls = (Class<?>)type;

        long seed = Integer.toUnsignedLong(path.hashCode());

        if (cls == boolean.class)
            return true;

        // Small: may be an ordinal.
        if (cls == byte.class || cls == Byte.class)
            return (byte)(1 + seed % 3);

        if (cls == Short.class)
            return (short)(1 + seed % 1_000);

        // Fits in an unsigned byte (e.g. DataPageRemoveRecord.itemId, GroupKeyEncrypted.id).
        if (cls == int.class || cls == Integer.class)
            return (int)(1 + seed % 250);

        if (cls == long.class)
            return 1 + seed % 1_000_000;

        if (cls == String.class)
            return path;

        if (cls == UUID.class)
            return new UUID(seed, seed + 1);

        // A B+tree row.
        if (cls == byte[].class)
            return bytes(seed, ROW_IO.getItemSize());

        if (cls.isEnum()) {
            Object[] consts = cls.getEnumConstants();

            return consts[(int)(1 + seed % (consts.length - 1))];
        }

        // Must be a registered IO.
        if (BPlusIO.class.isAssignableFrom(cls))
            return ROW_IO;

        if (cls == IgniteProductVersion.class)
            return new IgniteProductVersion((byte)1, (byte)2, (byte)3, seed, bytes(seed, IgniteProductVersion.REV_HASH_SIZE));

        // Partitions must ascend.
        if (cls == CacheState.class) {
            CacheState state = new CacheState(ELEM_CNT);

            for (int i = 0; i < ELEM_CNT; i++)
                state.addPartitionState((int)(1 + seed % 1_000) + i, 1 + seed % 10_000, 1 + seed % 100_000, (byte)(1 + seed % 3));

            return state;
        }

        if (cls.getName().startsWith(IGNITE_PKG) && !Modifier.isAbstract(cls.getModifiers()))
            return fill(GridUnsafe.allocateInstance(cls), path, entries);

        throw new IgniteException("No value for a field of such type [field=" + path + ", type=" + cls.getName() + ']');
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
        else if (obj instanceof FullPageId id)
            res.put(path, id.groupId() + ":" + id.pageId());
        else if (obj instanceof PageIO)
            res.put(path, ((PageIO)obj).getType() + ":" + ((PageIO)obj).getVersion());
        // A context of cache objects is not data.
        else if (!(obj instanceof CacheObjectValueContext)) {
            if (!obj.getClass().getName().startsWith(IGNITE_PKG))
                throw new IgniteException("No rule to tell the value of a field [field=" + path + ", type=" + obj.getClass() + ']');

            for (Field fld : instanceFields(obj).values()) {
                Object val = obj instanceof DataRecord rec && fld.getType() == Object.class ? rec.writeEntries() : fld.get(obj);

                addFields(val, path.isEmpty() ? fld.getName() : path + '.' + fld.getName(), res);
            }
        }
    }

    /** @return Bytes derived from the seed. */
    private static byte[] bytes(long seed, int len) {
        byte[] bytes = new byte[len];

        for (int i = 0; i < len; i++)
            bytes[i] = (byte)(seed + i);

        return bytes;
    }
}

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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.logSampleRecords;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistent;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.TYPE;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.enumSampleName;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers every WAL record type and every constant of all
 * enums reachable from WAL record fields or constructors.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Types without a record class: no node writes them. */
    private static final Set<RecordType> NO_CLASS = EnumSet.of(
        RecordType.DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD_V2, RecordType.RESERVED,
        RecordType.RESERVED_IDX2, RecordType.CONSISTENT_CUT, RecordType.OUT_OF_ORDER_UPDATE,
        RecordType.ENCRYPTED_OUT_OF_ORDER_UPDATE, RecordType.PARTITION_META_PAGE_DELTA_RECORD_V4,
        RecordType.DATA_PAGE_FRAGMENTED_UPDATE_RECORD, RecordType.MVCC_DATA_RECORD, RecordType.MVCC_TX_RECORD,
        RecordType.MVCC_DATA_PAGE_MARK_UPDATED_RECORD, RecordType.MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD,
        RecordType.MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD);

    /** Types written only for an encrypted cache: covered by the encryption test. */
    private static final Set<RecordType> ENCRYPTED = EnumSet.of(RecordType.ENCRYPTED_RECORD_V2, RecordType.ENCRYPTED_DATA_RECORD_V3);

    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    private static final Set<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM, GridCacheOperation.RELOAD, GridCacheOperation.NOOP);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        persistent(cfg);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        cleanPersistenceDir();

        super.afterTest();
    }

    /**
     * Each record type is logged and read back, is written by the WAL manager at a segment boundary, or is listed here.
     * Each enum reachable from covered record classes has a dedicated field path carrying every constant by name.
     */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        Map<String, Map<String, String>> logged = logSampleRecords(startGrid(0));

        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || logged.containsKey(type.name());

            assertFalse("Covered WAL record type is also listed as excluded [type=" + type + ']',
                covered && (NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type)));

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                covered || NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type));
        }

        Set<String> expectedOps = EnumSet.complementOf(EnumSet.copyOf(NOT_WRITTEN_OPS)).stream()
            .map(Enum::name)
            .collect(Collectors.toSet());

        for (Map.Entry<RecordType, Class<?>> e : WalSampleRecordsFactory.recordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<?> recCls = e.getValue();

            if (type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD)
                continue;

            List<Class<? extends Enum<?>>> dedicatedEnums = new ArrayList<>();
            List<Set<String>> candidatePaths = new ArrayList<>();

            for (Class<? extends Enum<?>> enumCls : recordEnums(recCls)) {
                if (DataRecord.class.isAssignableFrom(recCls) && enumCls == GridCacheOperation.class) {
                    Map<String, String> sample = logged.get(type.name());

                    assertNotNull("No sample for record type [type=" + type + ']', sample);

                    Set<String> actualOps = sample.entrySet().stream()
                        .filter(fld -> fld.getKey().endsWith(".op"))
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toSet());

                    assertEquals("Unexpected WAL coverage of GridCacheOperation [record=" +
                        recCls.getSimpleName() + ']', expectedOps, actualOps);

                    continue;
                }

                Enum<?>[] constants = enumCls.getEnumConstants();

                assertTrue("Enum has no constants [enum=" + enumCls.getName() + ']', constants.length > 0);

                for (Enum<?> constant : constants) {
                    assertNotNull("No sample for enum constant [record=" + recCls.getSimpleName() +
                        ", enum=" + enumCls.getName() + ", constant=" + constant + ']',
                        logged.get(enumSampleName(recCls, enumCls, constant)));
                }

                Map<String, String> firstSample = logged.get(enumSampleName(recCls, enumCls, constants[0]));

                Set<String> paths = firstSample.keySet().stream()
                    .filter(path -> !TYPE.equals(path))
                    .filter(path -> Arrays.stream(constants).allMatch(
                        c -> c.name().equals(logged.get(enumSampleName(recCls, enumCls, c)).get(path))))
                    .collect(Collectors.toSet());

                assertFalse("No field carries all constants of enum [record=" + recCls.getSimpleName() +
                    ", enum=" + enumCls.getName() + ']', paths.isEmpty());

                dedicatedEnums.add(enumCls);
                candidatePaths.add(paths);
            }

            assertTrue("Enums share the same field instead of having dedicated fields [record=" +
                recCls.getSimpleName() + ", enums=" + dedicatedEnums + ']',
                hasDistinctPaths(candidatePaths, 0, new HashSet<>()));
        }
    }

    /** @return {@code true} if each candidate set can be assigned its own distinct field path. */
    private static boolean hasDistinctPaths(List<Set<String>> candidates, int idx, Set<String> used) {
        if (idx == candidates.size())
            return true;

        for (String path : candidates.get(idx)) {
            if (used.add(path)) {
                if (hasDistinctPaths(candidates, idx + 1, used))
                    return true;

                used.remove(path);
            }
        }

        return false;
    }

    /** @return All enum types reachable from {@code recCls} fields or constructors. */
    private static Set<Class<? extends Enum<?>>> recordEnums(Class<?> recCls) {
        Set<Class<? extends Enum<?>>> enums = new LinkedHashSet<>();
        Set<Class<?>> visited = new HashSet<>();

        collectEnums(recCls, visited, enums);

        for (Constructor<?> ctor : recCls.getDeclaredConstructors()) {
            for (Type paramType : ctor.getGenericParameterTypes())
                collectEnums(paramType, visited, enums);
        }

        return enums;
    }

    /** Collects enum types reachable from {@code type} across Ignite data classes, arrays, and generic parameters. */
    private static void collectEnums(
        Type type,
        Set<Class<?>> visited,
        Set<Class<? extends Enum<?>>> enums
    ) {
        if (type instanceof WildcardType wcType) {
            for (Type bound : wcType.getUpperBounds())
                collectEnums(bound, visited, enums);

            return;
        }

        if (type instanceof ParameterizedType paramType) {
            for (Type arg : paramType.getActualTypeArguments())
                collectEnums(arg, visited, enums);

            type = paramType.getRawType();
        }

        if (!(type instanceof Class<?> cls))
            return;

        if (cls.isArray()) {
            collectEnums(cls.getComponentType(), visited, enums);

            return;
        }

        if (cls.isEnum()) {
            enums.add((Class<? extends Enum<?>>)cls);

            return;
        }

        if (!cls.getName().startsWith(IGNITE_PKG)
            || cls.isInterface()
            || CacheObject.class.isAssignableFrom(cls)
            || PageIO.class.isAssignableFrom(cls)
            || CacheObjectValueContext.class.isAssignableFrom(cls)
            || !visited.add(cls))
            return;

        for (Field fld : WalSampleRecordsFactory.instanceFields(cls))
            collectEnums(fld.getGenericType(), visited, enums);
    }
}

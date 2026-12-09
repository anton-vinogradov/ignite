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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.SerializedRecords;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistent;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.serializeRecords;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.IGNITE_PKG;

/** Checks that {@link WalRecordSerializationCompatibilityTest} covers each WAL record type in exactly one way. */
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

    /** Each record type belongs to exactly one category, and each enum field of a record is checked by ordinal. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        Set<RecordType> notWritten = EnumSet.noneOf(RecordType.class);

        for (String name : NOT_WRITTEN)
            notWritten.add(RecordType.valueOf(name));

        Map<RecordType, Class<? extends WALRecord>> classes = WalSampleRecordsFactory.recordClasses();
        SerializedRecords serialized = serializeRecords(startGrid(0));
        Map<Integer, byte[]> recs = serialized.bytes();

        for (RecordType type : RecordType.values()) {
            int categories = (recs.containsKey(type.index()) ? 1 : 0)
                + (notWritten.contains(type) ? 1 : 0)
                + (NO_CLASS.contains(type) ? 1 : 0)
                + (ENCRYPTED.contains(type) ? 1 : 0);

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                categories > 0);

            assertEquals("WAL record type is listed in multiple categories (remove a covered type from exclusion sets) [type=" + type + ']',
                1, categories);

            if (NO_CLASS.contains(type) || ENCRYPTED.contains(type)) {
                assertFalse("WAL record type has a record class and must not be in NO_CLASS or ENCRYPTED [type=" + type +
                    ", class=" + classes.get(type) + ']', classes.containsKey(type));
            }
        }

        Set<Class<?>> visited = new HashSet<>();

        checkEnumsCovered(DataEntry.class, visited, serialized.enums().keySet());

        for (Class<? extends WALRecord> cls : classes.values())
            checkEnumsCovered(cls, visited, serialized.enums().keySet());
    }

    /** Checks that every enum reachable from {@code type} is covered by the ordinal check. */
    private static void checkEnumsCovered(Type type, Set<Class<?>> visited, Set<String> coveredEnums) {
        if (type instanceof ParameterizedType paramType) {
            for (Type arg : paramType.getActualTypeArguments())
                checkEnumsCovered(arg, visited, coveredEnums);

            type = paramType.getRawType();
        }

        if (!(type instanceof Class<?> cls))
            return;

        if (cls.isArray()) {
            checkEnumsCovered(cls.getComponentType(), visited, coveredEnums);

            return;
        }

        if (cls.isEnum()) {
            if (cls != RecordType.class) {
                assertTrue("Enum used in a WAL record is not covered by ordinal check: " + cls.getName(),
                    coveredEnums.contains(cls.getName()));
            }

            return;
        }

        if (Modifier.isAbstract(cls.getModifiers()) || !cls.getName().startsWith(IGNITE_PKG) || !visited.add(cls))
            return;

        for (Field fld : WalSampleRecordsFactory.instanceFields(cls))
            checkEnumsCovered(fld.getGenericType(), visited, coveredEnums);
    }
}

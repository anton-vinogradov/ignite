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

import java.util.Map;
import java.util.TreeMap;
import org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.WalRecordsExport;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.hasReason;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.writeSampleRecords;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers each WAL record type of the current version:
 * a new type with neither a sample nor a reason not to have it fails the test.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Each record type has a sample that is written and read back, or a reason not to have it, but not both. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        try {
            WalRecordsExport export = writeSampleRecords(startGrid(0));

            Map<String, String> errors = new TreeMap<>(export.errors());

            for (RecordType type : RecordType.values()) {
                boolean written = export.records().containsKey(type.index());

                if (!written && !hasReason(type))
                    errors.putIfAbsent(type.name(), "Neither a sample nor a reason not to have it, see NO_SAMPLE");

                if (written && hasReason(type))
                    errors.putIfAbsent(type.name(), "There is a sample, the reason in NO_SAMPLE is out of date");
            }

            assertTrue("WAL record types are not covered: " + errors, errors.isEmpty());
        }
        finally {
            stopAllGrids();
        }
    }
}

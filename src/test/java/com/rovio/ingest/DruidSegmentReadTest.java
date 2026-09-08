/*
 * Copyright 2021 Rovio Entertainment Corporation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.rovio.ingest;

import com.rovio.ingest.reader.ReaderContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.column;
import static org.apache.spark.sql.functions.date_format;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Round trip: write a dataset through the connector, then read the segments back out of deep storage.
 */
public class DruidSegmentReadTest extends DruidSourceBaseTest {

    private static final String INTERVAL = "2019-10-16T00:00:00Z/2019-10-18T00:00:00Z";

    @Test
    public void shouldReadBackWhatWasWritten() {
        Dataset<Row> source = loadCsv(spark, "/data.csv")
                .select("date", "country", "dau", "revenue")
                .repartition(column("date"));

        source.write()
                .format(DruidSource.FORMAT)
                .mode(SaveMode.Overwrite)
                .options(options)
                .save();

        Dataset<Row> read = spark.read()
                .format(DruidSource.FORMAT)
                .options(readOptions())
                .load();
        read.show(false);

        Set<String> columns = new HashSet<>(Arrays.asList(read.schema().fieldNames()));
        assertTrue(columns.contains("__time"), "expected __time in " + columns);
        assertTrue(columns.contains("country"), "expected country in " + columns);
        assertTrue(columns.contains("dau"), "expected dau in " + columns);
        assertTrue(columns.contains("revenue"), "expected revenue in " + columns);

        assertEquals(8, read.count());

        // Values survive the round trip, keyed by day and country.
        Map<String, Long> expected = keyedDau(source.select(
                date_format(column("date"), "yyyy-MM-dd").as("day"), column("country"), column("dau")));
        Map<String, Long> actual = keyedDau(read.select(
                date_format(column("__time"), "yyyy-MM-dd").as("day"), column("country"), column("dau")));

        assertEquals(expected, actual);
    }

    @Test
    public void shouldReadOnlyTheRequestedInterval() {
        loadCsv(spark, "/data.csv")
                .select("date", "country", "dau", "revenue")
                .repartition(column("date"))
                .write()
                .format(DruidSource.FORMAT)
                .mode(SaveMode.Overwrite)
                .options(options)
                .save();

        Map<String, String> readOptions = readOptions();
        readOptions.put(ReaderContext.ConfKeys.READ_INTERVAL, "2019-10-17T00:00:00Z/2019-10-18T00:00:00Z");

        List<Row> rows = spark.read().format(DruidSource.FORMAT).options(readOptions).load().collectAsList();

        assertEquals(4, rows.size());
    }

    private static Map<String, Long> keyedDau(Dataset<Row> dataset) {
        return dataset.collectAsList().stream()
                .collect(Collectors.toMap(
                        r -> r.getString(0) + "/" + r.getString(1),
                        r -> ((Number) r.get(2)).longValue()));
    }

    private Map<String, String> readOptions() {
        Map<String, String> readOptions = new HashMap<>(options);
        readOptions.put(ReaderContext.ConfKeys.READ_INTERVAL, INTERVAL);
        return readOptions;
    }
}

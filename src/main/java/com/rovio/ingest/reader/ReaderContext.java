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
package com.rovio.ingest.reader;

import com.rovio.ingest.WriterContext;
import org.apache.druid.java.util.common.Intervals;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.joda.time.Interval;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static java.lang.String.format;

/**
 * Options for reading Druid segments back into Spark.
 *
 * <p>Deliberately separate from {@link WriterContext}: the read path needs the metadata store and
 * deep storage credentials, but none of the write-only options (time column, granularities, rollup),
 * which {@link WriterContext} requires.
 */
public class ReaderContext implements Serializable {
    private static final long serialVersionUID = 1L;

    private static final String DEFAULT_METADATA_DB_TYPE = "mysql";
    private static final String DEFAULT_METADATA_DB_TABLE_BASE = "druid";

    private final String dataSource;
    private final String interval;
    private final String metadataDbType;
    private final String metadataDbUri;
    private final String metadataDbUser;
    private final String metadataDbPass;
    private final String metadataDbTableBase;
    // Kept so the deep storage client can be rebuilt on executors from the same keys the writer uses.
    private final HashMap<String, String> options;

    private ReaderContext(CaseInsensitiveStringMap options) {
        this.dataSource = getOrThrow(options, WriterContext.ConfKeys.DATA_SOURCE);
        this.interval = getOrThrow(options, ConfKeys.READ_INTERVAL);
        this.metadataDbType = options.getOrDefault(WriterContext.ConfKeys.METADATA_DB_TYPE, DEFAULT_METADATA_DB_TYPE);
        this.metadataDbUri = getOrThrow(options, WriterContext.ConfKeys.METADATA_DB_URI);
        this.metadataDbUser = getOrThrow(options, WriterContext.ConfKeys.METADATA_DB_USERNAME);
        this.metadataDbPass = getOrThrow(options, WriterContext.ConfKeys.METADATA_DB_PASSWORD);
        this.metadataDbTableBase = options.getOrDefault(WriterContext.ConfKeys.METADATA_DB_TABLE_BASE, DEFAULT_METADATA_DB_TABLE_BASE);
        this.options = new HashMap<>(options.asCaseSensitiveMap());
        // Fail fast on the driver rather than on an executor.
        Intervals.of(this.interval);
    }

    public static ReaderContext from(CaseInsensitiveStringMap options) {
        return new ReaderContext(options);
    }

    /**
     * Whether these options ask for a read. Spark calls
     * {@link com.rovio.ingest.DruidSource#inferSchema} for writes too, and inferring a schema means
     * opening a segment, so the read path has to be opt-in.
     */
    public static boolean isReadRequested(CaseInsensitiveStringMap options) {
        return options.containsKey(ConfKeys.READ_INTERVAL);
    }

    private static String getOrThrow(CaseInsensitiveStringMap options, String key) {
        String value = options.get(key);
        if (value == null) {
            throw new IllegalArgumentException(format("Missing required option: %s", key));
        }
        return value;
    }

    public String getDataSource() {
        return dataSource;
    }

    public Interval getInterval() {
        return Intervals.of(interval);
    }

    public String getMetadataDbType() {
        return metadataDbType;
    }

    public String getMetadataDbUri() {
        return metadataDbUri;
    }

    public String getMetadataDbUser() {
        return metadataDbUser;
    }

    public String getMetadataDbPass() {
        return metadataDbPass;
    }

    public String getMetadataDbTableBase() {
        return metadataDbTableBase;
    }

    public Map<String, String> getOptions() {
        return options;
    }

    public String getOption(String key, String defaultValue) {
        return options.getOrDefault(key, defaultValue);
    }

    public static class ConfKeys {
        public static final String READ_INTERVAL = "druid.read.interval";
    }
}

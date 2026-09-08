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

import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexStorageAdapter;
import org.apache.druid.segment.StorageAdapter;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.TypeSignature;
import org.apache.druid.segment.column.ValueType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.timeline.DataSegment;

import java.io.File;
import java.io.IOException;
import java.util.List;

import java.util.LinkedHashSet;
import java.util.Set;

import static com.rovio.ingest.DataSegmentCommitMessage.MAPPER;
import static java.lang.String.format;

/**
 * Derives a Spark schema from the columns of a written segment.
 *
 * <p>Spike status: the schema comes from one segment. Druid allows segments of a datasource to have
 * different columns and merges them at query time, so a non-spike version has to merge the
 * signatures of all segments in the interval (or take a user supplied schema).
 */
public class SegmentSchema {

    private SegmentSchema() {
    }

    /**
     * Infers the schema by opening one segment on the driver. Cheap relative to the read itself, but
     * it does mean a driver side download; a non-spike version would get this from a catalog.
     */
    public static StructType infer(ReaderContext context) {
        List<DataSegment> segments = SegmentFinder.findSegments(context);
        if (segments.isEmpty()) {
            throw new IllegalStateException(format(
                    "No used segments found for datasource %s in interval %s", context.getDataSource(), context.getInterval()));
        }

        File temporaryDir = FileUtils.createTempDir("rovio-ingest-schema-");
        try {
            SegmentPuller.pull(segments.get(0), context, temporaryDir);
            QueryableIndex index = new IndexIO(MAPPER, ColumnConfig.DEFAULT).loadIndex(temporaryDir);
            try {
                return toSparkSchema(new QueryableIndexStorageAdapter(index));
            } finally {
                index.close();
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to infer schema from segment", e);
        } finally {
            try {
                FileUtils.deleteDirectory(temporaryDir);
            } catch (IOException e) {
                // Best effort: the schema is already inferred, a leftover temp dir is not worth failing on.
            }
        }
    }

    public static StructType toSparkSchema(StorageAdapter adapter) {
        Set<String> columns = new LinkedHashSet<>();
        adapter.getAvailableDimensions().forEach(columns::add);
        adapter.getAvailableMetrics().forEach(columns::add);

        // __time is not listed among dimensions or metrics, but every segment has it.
        StructField[] fields = new StructField[columns.size() + 1];
        fields[0] = new StructField(ColumnHolder.TIME_COLUMN_NAME, DataTypes.TimestampType, false, Metadata.empty());

        int i = 1;
        for (String column : columns) {
            fields[i++] = new StructField(column, toSparkType(column, adapter.getColumnCapabilities(column)), true, Metadata.empty());
        }
        return new StructType(fields);
    }

    static DataType toSparkType(String column, ColumnCapabilities capabilities) {
        if (capabilities == null) {
            throw new IllegalStateException(format("No capabilities for column: %s", column));
        }
        ColumnType columnType = capabilities.toColumnType();

        switch (capabilities.getType()) {
            case LONG:
                return DataTypes.LongType;
            case FLOAT:
                return DataTypes.FloatType;
            case DOUBLE:
                return DataTypes.DoubleType;
            case STRING:
                // A multi-value dimension is a string column that happens to hold lists. Note that a
                // multi-value column whose rows all have a single value reports hasMultipleValues=false,
                // so the same datasource can produce a different schema segment to segment.
                return capabilities.hasMultipleValues().isTrue()
                        ? DataTypes.createArrayType(DataTypes.StringType)
                        : DataTypes.StringType;
            case ARRAY:
                TypeSignature<ValueType> elementType = columnType.getElementType();
                if (elementType == null) {
                    throw new UnsupportedOperationException(format("Array column without element type: %s", column));
                }
                switch (elementType.getType()) {
                    case STRING:
                        return DataTypes.createArrayType(DataTypes.StringType);
                    case LONG:
                        return DataTypes.createArrayType(DataTypes.LongType);
                    case DOUBLE:
                        return DataTypes.createArrayType(DataTypes.DoubleType);
                    case FLOAT:
                        return DataTypes.createArrayType(DataTypes.FloatType);
                    default:
                        throw new UnsupportedOperationException(
                                format("Unsupported array element type for column %s: %s", column, elementType));
                }
            case COMPLEX:
                // Sketches and other complex metrics are handed back as their serialized bytes; making
                // them useful in Spark needs UDFs on top and is out of scope for the spike.
                return DataTypes.BinaryType;
            default:
                throw new UnsupportedOperationException(
                        format("Unsupported column type for column %s: %s", column, capabilities.getType()));
        }
    }
}

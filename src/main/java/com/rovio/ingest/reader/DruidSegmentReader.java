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

import com.rovio.ingest.util.ReflectionUtils;
import org.apache.druid.common.config.NullHandling;
import org.apache.druid.common.config.NullValueHandlingConfig;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.segment.Cursor;
import org.apache.druid.segment.IndexIO;
import org.apache.druid.segment.QueryableIndex;
import org.apache.druid.segment.QueryableIndexStorageAdapter;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.column.ColumnConfig;
import org.apache.druid.segment.serde.ComplexMetricSerde;
import org.apache.druid.segment.serde.ComplexMetrics;
import org.apache.druid.timeline.DataSegment;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;

import java.io.File;
import java.io.IOException;
import java.util.List;

import static com.rovio.ingest.DataSegmentCommitMessage.MAPPER;
import static java.lang.String.format;

/**
 * Reads the rows of one segment: pull it from deep storage, load the index, walk it with a cursor.
 *
 * <p>Spike status: rows are read as they are stored. For a rolled up datasource that means
 * pre-aggregated rows, which is correct but easy to misuse — re-aggregating them in Spark without
 * knowing the rollup happened gives wrong numbers.
 */
public class DruidSegmentReader implements PartitionReader<InternalRow> {

    private static final IndexIO INDEX_IO = new IndexIO(MAPPER, ColumnConfig.DEFAULT);

    private final StructType schema;
    private final File temporaryDir;
    private final QueryableIndex index;
    private final Cursor cursor;
    private final ColumnValueSelector<?>[] selectors;
    private final ComplexMetricSerde[] complexSerdes;
    private boolean beforeFirstRow = true;

    public DruidSegmentReader(StructType schema, ReaderContext context, String segmentPayload) {
        this.schema = schema;
        initializeNullHandling();

        try {
            DataSegment segment = MAPPER.readValue(segmentPayload, DataSegment.class);
            this.temporaryDir = FileUtils.createTempDir("rovio-ingest-read-");
            SegmentPuller.pull(segment, context, temporaryDir);
            this.index = INDEX_IO.loadIndex(temporaryDir);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load segment from deep storage", e);
        }

        QueryableIndexStorageAdapter adapter = new QueryableIndexStorageAdapter(index);
        // Granularities.ALL yields a single cursor over the whole segment.
        List<Cursor> cursors = adapter
                .makeCursors(null, adapter.getInterval(), VirtualColumns.EMPTY, Granularities.ALL, false, null)
                .toList();
        this.cursor = cursors.isEmpty() ? null : cursors.get(0);

        this.selectors = new ColumnValueSelector<?>[schema.length()];
        this.complexSerdes = new ComplexMetricSerde[schema.length()];
        if (cursor != null) {
            ColumnSelectorFactory factory = cursor.getColumnSelectorFactory();
            for (int i = 0; i < schema.length(); i++) {
                StructField field = schema.fields()[i];
                selectors[i] = factory.makeColumnValueSelector(field.name());
                if (DataTypes.BinaryType.equals(field.dataType())) {
                    complexSerdes[i] = complexSerde(adapter, field.name());
                }
            }
        }
    }

    @Override
    public boolean next() {
        if (cursor == null) {
            return false;
        }
        if (beforeFirstRow) {
            beforeFirstRow = false;
        } else {
            cursor.advance();
        }
        return !cursor.isDone();
    }

    @Override
    public InternalRow get() {
        Object[] values = new Object[schema.length()];
        for (int i = 0; i < schema.length(); i++) {
            values[i] = convert(schema.fields()[i].dataType(), selectors[i], complexSerdes[i]);
        }
        return new GenericInternalRow(values);
    }

    @Override
    public void close() throws IOException {
        try {
            if (index != null) {
                index.close();
            }
        } finally {
            if (temporaryDir != null) {
                FileUtils.deleteDirectory(temporaryDir);
            }
        }
    }

    private static Object convert(DataType type, ColumnValueSelector<?> selector, ComplexMetricSerde serde) {
        if (DataTypes.TimestampType.equals(type)) {
            // Druid stores epoch millis, Spark wants micros.
            return selector.getLong() * 1000L;
        }
        if (DataTypes.LongType.equals(type)) {
            return selector.isNull() ? null : selector.getLong();
        }
        if (DataTypes.DoubleType.equals(type)) {
            return selector.isNull() ? null : selector.getDouble();
        }
        if (DataTypes.FloatType.equals(type)) {
            return selector.isNull() ? null : selector.getFloat();
        }

        Object value = selector.getObject();
        if (value == null) {
            return null;
        }
        if (DataTypes.StringType.equals(type)) {
            if (value instanceof List) {
                // The column reported a single value in this segment but holds a list in this row.
                List<?> list = (List<?>) value;
                return list.isEmpty() ? null : UTF8String.fromString(String.valueOf(list.get(0)));
            }
            return UTF8String.fromString(String.valueOf(value));
        }
        if (type instanceof ArrayType) {
            return toArrayData(((ArrayType) type).elementType(), value);
        }
        if (DataTypes.BinaryType.equals(type)) {
            if (serde == null) {
                throw new UnsupportedOperationException("No complex metric serde registered for column");
            }
            return serde.toBytes(value);
        }
        throw new UnsupportedOperationException(format("Unsupported Spark type: %s", type));
    }

    private static ArrayData toArrayData(DataType elementType, Object value) {
        Object[] elements;
        if (value instanceof List) {
            elements = ((List<?>) value).toArray();
        } else if (value instanceof Object[]) {
            elements = (Object[]) value;
        } else {
            // A multi-value dimension with a single value in this row comes back as a bare value.
            elements = new Object[]{value};
        }

        Object[] converted = new Object[elements.length];
        for (int i = 0; i < elements.length; i++) {
            Object element = elements[i];
            if (element == null) {
                converted[i] = null;
            } else if (DataTypes.StringType.equals(elementType)) {
                converted[i] = UTF8String.fromString(String.valueOf(element));
            } else {
                converted[i] = element;
            }
        }
        return new GenericArrayData(converted);
    }

    private static ComplexMetricSerde complexSerde(QueryableIndexStorageAdapter adapter, String column) {
        String typeName = adapter.getColumnCapabilities(column).getComplexTypeName();
        ComplexMetricSerde serde = ComplexMetrics.getSerdeForType(typeName);
        if (serde == null) {
            throw new UnsupportedOperationException(format("No serde registered for complex column %s of type %s", column, typeName));
        }
        return serde;
    }

    private static void initializeNullHandling() {
        // Mirrors TaskDataWriter: Druid's null handling is a static that is normally set up by Guice.
        try {
            ReflectionUtils.setStaticFieldValue(NullHandling.class, "INSTANCE",
                    new NullValueHandlingConfig(true, true, null));
        } catch (NoSuchFieldException | IllegalAccessException e) {
            throw new IllegalStateException("Unable to set null handling!!", e);
        }
    }
}

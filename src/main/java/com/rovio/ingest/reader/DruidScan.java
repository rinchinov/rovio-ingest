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

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.druid.timeline.DataSegment;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;

import java.util.List;

import static com.rovio.ingest.DataSegmentCommitMessage.MAPPER;
import static java.lang.String.format;

/**
 * Plans a read as one Spark partition per Druid segment.
 *
 * <p>Spike status: no filter or column pushdown. Both are worth having — segments are columnar, so
 * pruning columns is nearly free, and pushing an interval filter into segment selection avoids
 * pulling segments off deep storage that the query does not need.
 */
public class DruidScan implements ScanBuilder, Scan, Batch {

    private final StructType schema;
    private final ReaderContext context;

    public DruidScan(StructType schema, ReaderContext context) {
        this.schema = schema;
        this.context = context;
    }

    @Override
    public Scan build() {
        return this;
    }

    @Override
    public StructType readSchema() {
        return schema;
    }

    @Override
    public Batch toBatch() {
        return this;
    }

    @Override
    public String description() {
        return format("Druid datasource %s over %s", context.getDataSource(), context.getInterval());
    }

    @Override
    public InputPartition[] planInputPartitions() {
        List<DataSegment> segments = SegmentFinder.findSegments(context);
        InputPartition[] partitions = new InputPartition[segments.size()];
        for (int i = 0; i < segments.size(); i++) {
            try {
                partitions[i] = new DruidInputPartition(MAPPER.writeValueAsString(segments.get(i)));
            } catch (JsonProcessingException e) {
                throw new IllegalStateException("Failed to serialize segment for the executor", e);
            }
        }
        return partitions;
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {
        return new DruidPartitionReaderFactory(schema, context);
    }
}

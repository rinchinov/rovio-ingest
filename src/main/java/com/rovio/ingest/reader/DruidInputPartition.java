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

import org.apache.spark.sql.connector.read.InputPartition;

/** One Druid segment, as the unit of read parallelism. */
public class DruidInputPartition implements InputPartition {
    private static final long serialVersionUID = 1L;

    // DataSegment itself is Serializable, but the payload JSON is what the metadata store holds and
    // it travels to executors without depending on Druid's serialization staying stable.
    private final String segmentPayload;

    public DruidInputPartition(String segmentPayload) {
        this.segmentPayload = segmentPayload;
    }

    public String getSegmentPayload() {
        return segmentPayload;
    }
}

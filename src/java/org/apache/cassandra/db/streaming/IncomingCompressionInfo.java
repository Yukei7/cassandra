/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db.streaming;

import java.io.IOException;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.schema.CompressionParams;

/** File offsets belong to the sender; a sequential reader needs only the on-wire lengths and compressor. */
final class IncomingCompressionInfo
{
    final int[] lengths;
    final CompressionParams parameters;
    final long totalSize;

    IncomingCompressionInfo(int[] lengths, CompressionParams parameters, long totalSize)
    {
        this.lengths = lengths;
        this.parameters = parameters;
        this.totalSize = totalSize;
    }

    static IncomingCompressionInfo deserialize(DataInputPlus in, int version) throws IOException
    {
        int count = in.readInt();
        if (count < 0)
            return null;

        int[] lengths = new int[count];
        long totalSize = 0;
        for (int i = 0; i < count; i++)
        {
            in.readLong(); // source offset; payloads arrive in wire order
            int length = in.readInt();
            assert length > 0;
            lengths[i] = length;
            totalSize += (long) length + Integer.BYTES;
        }
        return new IncomingCompressionInfo(lengths, CompressionParams.serializer.deserialize(in, version), totalSize);
    }
}

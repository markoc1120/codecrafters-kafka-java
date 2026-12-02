# protocol/io

This package is **copied from Apache Kafka** and adapted minimally so it compiles
standalone in this repo.

- Source: https://github.com/apache/kafka, tag `4.4.0`
  (commit `1156b2752aaa28eafc0b4c4d387e63356793268d`), `clients` module
- License: Apache-2.0 (headers preserved in every file),
  see http://www.apache.org/licenses/LICENSE-2.0

## Files

| File | Original package in apache/kafka |
| --- | --- |
| `Readable.java` | `org.apache.kafka.common.protocol` |
| `Writable.java` | `org.apache.kafka.common.protocol` |
| `ByteBufferAccessor.java` | `org.apache.kafka.common.protocol` |
| `ByteUtils.java` | `org.apache.kafka.common.utils.internals` |
| `Uuid.java` | `org.apache.kafka.common` |
| `RawTaggedField.java` | `org.apache.kafka.common.protocol.types` |
| `InterfaceAudience.java` | `org.apache.kafka.common.annotation` |

## Modifications (the complete list)

1. **Repackaged** from `org.apache.kafka.common.*` to `kafka.protocol.io`
   (package + import lines only).
2. **Removed** `Readable.readRecords` and `Writable.writeRecords` — the only
   methods referencing the record-batch classes (`MemoryRecords`,
   `UnalignedMemoryRecords`, `BaseRecords`), whose dependency closure is huge.
   Record batches are handled by this broker's own code instead.
3. **Removed** `ByteUtils.increment` — the only method referencing
   `org.apache.kafka.common.utils.Bytes`.

Everything else is byte-for-byte the upstream file.

## What this layer is

The Kafka wire-format primitives: `Readable`/`Writable` declare the primitive
reads/writes plus defaults for UUIDs, tagged fields, and unsigned types;
`ByteBufferAccessor` implements both over a `ByteBuffer`; `ByteUtils` holds the
protobuf-style varint codecs.

Note that upstream Kafka does **not** put compact strings/arrays/dicts in these
interfaces — those live in the per-message classes (`*Data`, generated from JSON
schemas under `clients/src/main/resources/common/message/`). So message
composition (compact arrays, compact strings, tagged-field skipping) is written
per message, which is exactly what this challenge does by hand.

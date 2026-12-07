# Shared schemas for records (javapeppers 2.0)

**Status:** proposed, not started. **Target:** groundwork in 1.1, the change in
2.0, cleanup in 3.0.

## Summary

Every record in a stream has the same fields, but today each record carries its
own description of them. Each value is a `DataCapsule` with its own name and a
map of metadata (type, length, precision, key flag). This proposal describes the
fields once per stream, in an immutable `Schema` that every record shares. A
record becomes a pointer to its schema plus an array of values.

```
1.x  RecordCapsule ─┬─ DataCapsule("ID",   42,    {typeName→"java.lang.Integer", length→10, isKey→true})
                    ├─ DataCapsule("NAME", "Ann", {typeName→"VARCHAR", type→12, length→20})
                    └─ …  repeated on every record of the stream

2.0  Schema (one per stream, immutable):  ID INTEGER key · NAME VARCHAR(20) · AMOUNT DECIMAL(12,2)
     Record ─ schema ─┐
            values = [42, "Ann", 98.60]      ← one array slot per value
```

Stages also agree on schemas when a flow starts, so type and layout mistakes are
caught before any data moves. The existing `RecordCapsule` and `DataCapsule` API
keeps working on top of the new records through 2.x.

## Background

The DataCapsule concept comes from US patent 6,728,750, "Distributed
application assembly" (filed June 27, 2000, granted April 27, 2004;
[Google Patents](https://patents.google.com/patent/US6728750B1/en)). Its
description presents the DataCapsule as a generic container of name/value
pairs, each with a name, where the names can come from an enterprise-wide data
schema and "the semantics of the data is stored in the generic DataCapsule".
Its claims cover a system that assembles a distributed application at the time
of use, from user-interface, data-adapter and business-logic components. Claims
3 and 4 add a "generic data encapsulation method" for communication between
objects, which is where the DataCapsule idea appears in the claims.

The patent expired on August 2, 2022 (Google Patents lists it as "Expired -
Lifetime"), so it places no restrictions on this design.

The patent's description already paired capsules with a data schema shared
across an application's layers. This proposal applies the same idea within a
stream: the schema is described once and shared, and records carry only
values.

## Why

The record model is the library's strength. Every reader, parser, processor,
builder and writer exchanges the same `RecordCapsule`, which is why new formats
(`CsvBuilder`, JSON Lines, `HttpWriter`) work with every existing stage. Carrying
metadata with values is what lets `DBRecordWriter`, `DDLBuilder` and
`SpecificationBuilder` describe tables and files from records alone. The idea is
worth keeping. How it is stored causes four problems.

1. **The description is repeated for every value.** A stream of a million
   records stores a million copies of the same names, types and lengths. Each
   value costs a `DataCapsule` object plus a metadata map and its entries, where
   one array slot would do.
2. **Type mistakes surface only while a job runs.** Values are plain `Object`s and
   metadata is keyed by strings, so nothing checks a flow before it starts.
   Several of the 103 bugs fixed for 1.0 were of this kind: `DECIMAL` read as
   `Float`, type metadata looked up by column name while fields were named by
   alias, and Java class names written where SQL types belonged.
3. **One metadata key means two things.** `DataCapsule.setData()` stores the
   value's Java class name under `typeName` (`ALEPPO_DC_MDATA_TYPE_KEY`), and the
   database reader stores the SQL type name under the same key. Which one a
   field holds depends on who set it last. This caused the `SpecificationBuilder`
   bug fixed in 1.0.
4. **The locking only looks thread-safe.** Every getter and setter is
   `synchronized`, which costs something on every call but doesn't make a
   sequence of calls atomic. In practice one thread handles a record at a time.

## Goals

- Describe a stream's fields once, in an immutable object shared across threads.
- One type system that knows each type's SQL type and Java class.
- Catch layout and type mismatches when a flow starts.
- Keep 1.x processors and dataflow configs working through 2.x.

## Non-goals

- A schema language or registry. Schemas are built in code or derived from
  format files, database columns, headers and settings, as layouts are today.
- Changing dataflow config syntax.
- Adopting an external record library (see "Alternatives").

## Design

### Field, type and schema

```java
/** One field's description. Immutable. */
public record Field(String name, LogicalType type, boolean key, boolean nullable,
                    Map<String, Object> attributes) {}

/** Database-level types; each knows its Java class, java.sql.Types code and DDL. */
public sealed interface LogicalType {
    record Text(int maxLength)                implements LogicalType { ... }  // String
    record Integer32()                        implements LogicalType { ... }  // Integer
    record Integer64()                        implements LogicalType { ... }  // Long
    record Decimal(int precision, int scale)  implements LogicalType { ... }  // BigDecimal
    record Real()                             implements LogicalType { ... }  // Double (Float accepted)
    record Bool()                             implements LogicalType { ... }  // Boolean
    record Date()                             implements LogicalType { ... }  // java.sql.Date, as readers give today
    record Timestamp()                        implements LogicalType { ... }  // java.sql.Timestamp, as today
    record Bytes()                            implements LogicalType { ... }  // byte[]
    record Nested(Schema schema)              implements LogicalType { ... }  // Record
    record List(LogicalType element)          implements LogicalType { ... }  // java.util.List
    record JavaObject(Class<?> javaClass)     implements LogicalType { ... }  // any other Java object
    record Any()                              implements LogicalType { ... }  // any value; per field or whole stream

    Class<?> javaClass();
    int sqlType();                       // java.sql.Types
    String ddl();                        // "DECIMAL(12,2)", "VARCHAR(20)", ...
    static LogicalType fromSql(int sqlType, int precision, int scale);
    static LogicalType fromJava(Class<?> c);
}

/** The ordered fields of a stream. Immutable and shared. */
public final class Schema {
    List<Field> fields();
    int indexOf(String name);            // -1 if absent
    Field field(String name);
    List<Field> keys();
    Schema with(Field f);                // derived schemas; the original is unchanged
    Schema without(String name);
    Schema project(String... names);
}
```

Each type maps to the Java class the 1.x readers and parsers already produce,
so existing code gets the same kinds of values back. Moving dates to
`java.time` can come later, separately.

`Nested`, `List`, `JavaObject` and `Any` have no plain SQL equivalent: their
`sqlType()` is `Types.STRUCT`, `Types.ARRAY`, `Types.JAVA_OBJECT` and
`Types.OTHER`, and `ddl()` throws. Stages that need a column type check for
them at start-up (see "Writing nested data to flat outputs").

`Field.attributes` keeps the rarely used, open-ended metadata that exists today:
`display_name`, `xlocation` and `ylocation` (UI layout), and `stat_type`. It
holds presentation hints, not types.

### Records

```java
/** A schema plus values. Owned by one thread at a time; not synchronized. */
public final class Record {
    Schema schema();
    Object get(int i);
    Object get(String name);
    void set(int i, Object value);       // checked against the field's type
    String getString(String name);
    Long getLong(String name);
    BigDecimal getDecimal(String name);  // and other typed getters
    Record extend(Schema wider, Object... added);
    Properties context();                // per-record context, see below
}
```

- **Nulls** are `null` values. The separate `isNull` flag goes.
- **Keys** come from the schema. That replaces both `KeySpecification` lists and
  the per-value `isKey` metadata. `compareKeys` and `getKeyHash` read the key
  positions from the schema.
- **Per-record context:** today a `Properties` object is attached to records as
  metadata under `ALEPPO_DC_MDATA_PROPERTIES_KEY` (for example, the mail
  settings `MailWriter` reads). That belongs to the record, not to a field, so
  it moves to `Record.context()`.

### Agreeing on schemas when a flow starts

Stages can declare the schema they produce, given the one they receive:

```java
public interface SchemaAware {
    Schema outputSchema(Schema input);   // throw SchemaException to stop the flow
}
```

The connector calls these in order before reading any data:

| Stage | Where its schema comes from |
|---|---|
| Parsers | The format file, database column information, a header row, `JsonLinesParser`'s `fields` setting, or `Any` |
| Processors | Their input plus or minus fields. `GridGeocodeGenerator`, for example, declares `+ LAT REAL, LON REAL` once instead of attaching that description to every record |
| Builders | Check that they can write the input. `DDLBuilder` and `SpecificationBuilder` produce their output from the schema |
| Writers | Check the input against the target. `DBRecordWriter` compares fields to table columns and their types once, at start-up |

A stage that doesn't implement `SchemaAware` passes its input schema through
unchanged, so mismatches it introduces are found only at run time, as today.

What this catches before the first record is read:

- a field with no matching table column, or two columns matching it
- a decimal headed for an integer column, or text longer than its column
- a processor that needs a field its input doesn't have
- a nested, list or Java-object field headed for a writer that can't hold it

### Streams whose records vary

Most streams have one shape. The exceptions are `XMLNodeParser`, which names
each record after its element, and JSON read without a `fields` list, where
lines may have different members. For those:

- A parser that knows its shapes in advance declares one schema per record
  kind, and records point to the schema for their kind.
- Otherwise the stream is declared as `Any`, and records get schemas inferred
  from their values. Inferred schemas are cached and reused, so a million
  records with three distinct shapes produce three schemas.

With an inferred stream, the start-up checks can't run before data moves.
Instead a stage checks each new schema the first time a record with it
arrives, so a mismatch stops the flow at the first record of that shape.

### Fields whose values vary

Within one record, fields of different types are the normal case: each `Field`
has its own type. A single field can also hold different types in different
records. The 1.x code already meets this: `FieldFrequency` checks whether each
value is a number before using it, and in JSON without a `fields` list an `id`
can be `1` on one line and `"A1"` on the next.

`Any` therefore works **per field**, not only for a whole stream. A field typed
`Any` accepts any value, as every field does today, while the stream's other
fields keep their types and checks.

When a field's type is inferred from the data, a value that doesn't fit the type
seen so far widens it, but only when no value changes:

| Seen so far | New value | Field becomes |
|---|---|---|
| `Integer32` | `Long` | `Integer64` |
| `Integer32` or `Integer64` | `BigDecimal` | `Decimal` (precision and scale wide enough for both) |
| `Text(n)` | longer text | `Text(m)`, with `m` the new length |
| `Date` | `Timestamp` | `Timestamp` |
| `Nested(a)` | a record of another shape | `Nested(Any)` |
| `List(a)` | a list with elements of another type | `List` of the widened element type |
| anything else | a value of another type | `Any` |

Values are never converted to make them fit, for example numbers to text. A
widened field gets a new cached schema, and records already passed on keep the
schema they had.

### Values that aren't plain data

Some values are Java objects with no database equivalent: `XMLNodeParser`
stores each child element as an XML node, and the flow-control classes pass
`FlowResult` objects. These fields are typed `JavaObject(class)`, for example
`JavaObject(org.w3c.dom.Node)`. Processors that understand the class use the
values as today, and builders and writers that need a column type reject the
field at start-up instead of failing midway through a run.

### Nested records and lists

- **Children of a fixed shape** are `Nested(childSchema)`. Every child shares
  that schema, so nesting gets the same saving as the top level.
- **Children whose shape varies** are `Nested(Any)`, and each child `Record`
  carries its own cached schema, as records in an inferred stream do.
- **Repeated values** are `List(elementType)`: `List(Text(20))` for a list of
  names, and `List(Nested(schema))` for a repeated group of records, such as the
  lines of an order. Arrays (`Object[]`), which `RecordCapsule.toString()`
  already handles, are read as lists.
- Nesting goes as deep as the data does; each level is described by its own
  schema.

None of the built-in 1.x classes put a `RecordCapsule` inside another (the
`instanceof RecordCapsule` checks in the MQTT writers are on the top-level
record), but the class documentation invites it, so code outside the library may
do it. The compatibility layer handles that case (see below).

### Writing nested data to flat outputs

CSV, fixed-format files and database tables hold one value per column, so they
can't write a `Nested`, `List`, `JavaObject` or `Any` field as it is. JSON Lines,
XML and Java serialization can. For flat outputs there are two choices:

- **Reject at start-up:** the flow stops with an error naming the field, before
  any data moves.
- **Flatten:** a `Nested` field becomes one column per child field, named with
  dots (`address.city`, `address.zip`). Lists can't be flattened without
  repeating the record, so they are still rejected, or written as JSON text if
  the writer is told to.

Which one is the default is open question 4.

### Types in one place

`LogicalType` becomes the single mapping between SQL types, Java classes and DDL,
replacing the conversions spread across the database reader, `DDLBuilder`,
`SpecificationBuilder` and the parsers. This also ends `DDLBuilder` writing every
decimal as `DECIMAL(10,2)`: it writes the field's own precision and scale.

### Moving records between processes

Messaging writers (JMS, MQTT, Kafka) and `HttpWriter` with JSON Lines can send a
stream's schema once, then only values. A Java-serialized `Record` holds a
reference to its shared schema, so a batch of records serializes the schema
once.

## Compatibility with 1.x code

The 1.x API is used widely: `getField(...)` about 230 times and `getData()` about
150 times across the library, plus processors users have written. In 2.x it
keeps working on top of the new records.

- **`RecordCapsule` wraps a `Record`.** `getField(i)` and `getField(name)` return
  a lightweight `DataCapsule` view that reads its name from the schema and its
  value from the array. Views are created on demand and hold no copies.
- **`getMetaData(...)` is answered from the `Field`:** `typeName` (the SQL type
  name, consistently), `type` (`java.sql.Types`), `length`, `precision`,
  `scale`, `isKey`, and any other key from `Field.attributes`.
- **`addDataCapsule(...)` and `setMetaData(...)` derive a new schema** for that
  record. Derived schemas are cached by (original schema, change), so a 1.x
  processor that adds the same field to every record creates one new schema,
  not one per record. Unconverted processors keep working, more slowly than
  converted ones.
- **Nested `RecordCapsule`s keep working.** Adding a `RecordCapsule` as a field
  makes that field `Nested(childSchema)`, and `getField(...)` returns the nested
  `RecordCapsule` wrapper itself, so existing `instanceof RecordCapsule` checks
  still work. A 1.x `RecordCapsule` has a data value of its own as well as its
  child fields (`new RecordCapsule(name, data)`); for a nested child, that value
  is kept in the child's `context()` under a reserved key, so `getData()` on the
  child returns it as before.
- **`setData(...)` no longer writes the Java class name into `typeName`.** Code
  that relied on that should use `getData().getClass()`. This is the one
  intended change in what the old API returns.

`DataCapsule`, `KeySpecification` and the metadata methods are deprecated in 2.0
and removed in 3.0.

## Plan

**1.1 (nothing breaks)**
- Add `Field`, `Schema`, `LogicalType` and the SQL/Java type mapping alongside
  the existing classes.
- Move `DDLBuilder`, `SpecificationBuilder` and `DBRecordWriter` onto the type
  mapping. This fixes the `DECIMAL(10,2)` limitation.
- Parsers also produce a `Schema` from their layout, available through a new
  `RecordCapsule.getSchema()` derived on demand.

**2.0**
- Back `RecordCapsule` with `Record` and add the compatibility views.
- Agree on schemas at flow start through `SchemaAware`.
- Convert the built-in readers, parsers, processors, builders and writers (the
  `addDataCapsule` calls are in about 40 files).
- Messaging writers send the schema once per stream.
- Release notes list the `setData`/`typeName` change and the deprecations.

**3.0**
- Remove `DataCapsule`, `KeySpecification` and the metadata API.

## How we'll know it worked

- Memory per record and records per second, measured on a large CSV-to-database
  flow and a large JSON Lines flow before and after. Expect the largest gain
  where records have many fields.
- The 1.0 suite passes unchanged on 2.0 through the compatibility layer.
- New tests show the start-up checks rejecting each mismatch listed above
  before any record is read.
- Tests cover each widening rule, nested and list fields round-tripping through
  JSON Lines, and a 1.x processor that nests `RecordCapsule`s working unchanged.

## Alternatives considered

- **Adopt Avro `GenericRecord` or a similar library.** Mature, with schema
  evolution and compact encoding, but it adds a dependency and its own type
  system to every user, and the compatibility layer would still be needed.
  `Schema` can be mapped to Avro later if streams need to be exchanged with
  other systems.
- **Keep per-value metadata, but intern the maps.** Saves memory, but keeps
  runtime-only type checks and the two-meanings `typeName` key.
- **Only fix `typeName`.** Small and worthwhile, and included in 1.1, but it
  leaves the other three problems.

## Open questions

1. How common are streams whose records vary (XML nodes, JSON without
   `fields`)? This decides how much effort goes into per-kind schemas.
2. Should field names be matched regardless of case everywhere, or only at the
   database boundary, as `DBRecordWriter` does now?
3. Should `Record.set` convert compatible values (for example `Integer` to
   `Long`), or reject anything that isn't already the field's Java class?
4. For flat outputs (CSV, fixed format, database tables), should nested fields
   be rejected at start-up by default, or flattened to dotted column names
   unless a writer setting turns that off?

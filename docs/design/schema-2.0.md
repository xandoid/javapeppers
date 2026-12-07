# Shared schemas for records (javapeppers 2.0)

**Status:** proposed, not started (revised December 7, 2026). **Target:**
groundwork in 1.x, the change in 2.0, cleanup in 3.0.

## Summary

`DataCapsule` is the library's general unit of data: a named value with
metadata, which objects pass to each other. It can be used anywhere, and
`RecordCapsule` is one kind of it: a capsule that also holds an ordered set of
fields. That stays as it is.

What changes is how a `RecordCapsule` stores its fields. Today it keeps a list
of `DataCapsule`s, so every record in a stream carries its own copy of every
field's name, type, length and key flag, although every record in the stream
has the same fields. This proposal moves the fields into a new class,
`FieldValues`: a pointer to an immutable `Schema` that every record in the
stream shares, plus an array of values.

```
1.x  RecordCapsule("record", …) ─ fields ─┬─ DataCapsule("ID",   42,    {typeName→"java.lang.Integer", length→10, isKey→true})
                                          ├─ DataCapsule("NAME", "Ann", {typeName→"VARCHAR", type→12, length→20})
                                          └─ …  repeated on every record of the stream

2.0  Schema (one per stream, immutable):  ID INTEGER key · NAME VARCHAR(20) · AMOUNT DECIMAL(12,2)
     RecordCapsule("record", …) ─ FieldValues ─ schema ─┐
                                  values = [42, "Ann", 98.60]   ← one array slot per value
```

`RecordCapsule` is still a `DataCapsule`, with its own name, value and
metadata. `getField(...)` still returns a `DataCapsule`, now a light view onto
the schema and the array. Stages also agree on schemas when a flow starts, so
type and layout mistakes are caught before any data moves.

The design leaves room for other collection capsules alongside
`RecordCapsule`, such as ordered or unordered collections of `DataCapsule`s
(see "Collections of capsules").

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
across an application's layers. This proposal applies the same idea inside a
`RecordCapsule`: the fields of a stream are described once and shared, and each
record carries only values. `DataCapsule` stays the generic encapsulation for
everything else.

## Why

The record model is the library's strength. Every reader, parser, processor,
builder and writer exchanges the same `RecordCapsule`, which is why new formats
(`CsvBuilder`, JSON Lines, `HttpWriter`) work with every existing stage.
Carrying metadata with values is what lets `DBRecordWriter`, `DDLBuilder` and
`SpecificationBuilder` describe tables and files from records alone. The idea is
worth keeping. How a record stores its fields causes three problems, and one
`DataCapsule` behavior causes a fourth.

1. **The description is repeated for every value.** A stream of a million
   records stores a million copies of the same names, types and lengths. Each
   field costs a `DataCapsule` object plus a metadata map and its entries, where
   one array slot would do.
2. **Type mistakes surface only while a job runs.** Values are plain `Object`s
   and metadata is keyed by strings, so nothing checks a flow before it starts.
   Several of the 103 bugs fixed for 1.0 were of this kind: `DECIMAL` read as
   `Float`, type metadata looked up by column name while fields were named by
   alias, and Java class names written where SQL types belonged.
3. **Keys are stored twice.** A record keeps a `KeySpecification` list beside
   its fields, holding positions that go stale when a field is removed
   (`removeField` doesn't update them).
4. **One metadata key means two things.** `DataCapsule.setData()` stores the
   value's Java class name under `typeName` (`ALEPPO_DC_MDATA_TYPE_KEY`), and
   the database reader stores the SQL type name under the same key. Which one a
   field holds depends on who set it last. This caused the
   `SpecificationBuilder` bug fixed in 1.0. It affects every `DataCapsule`, not
   only fields.

The `synchronized` methods on `DataCapsule` cost something on every call but
don't make a sequence of calls atomic. `FieldValues` is not synchronized: one
thread handles a record at a time, as today. `DataCapsule` itself keeps its
locking for code that shares capsules between threads.

## Goals

- Describe a stream's fields once, in an immutable object shared across threads.
- One type system that knows each type's SQL type and Java class.
- Catch layout and type mismatches when a flow starts.
- Keep `DataCapsule` as the general capsule, and `RecordCapsule` as a kind of
  it.
- Leave room for other collections of capsules, ordered or unordered.
- Keep 1.x processors and dataflow configs working through 2.x.

## Non-goals

- A schema language or registry. Schemas are built in code or derived from
  format files, database columns, headers and settings, as layouts are today.
- Changing dataflow config syntax.
- Adopting an external record library (see "Alternatives").
- Designing the collection classes themselves. This proposal only makes sure
  they fit (see "Collections of capsules").

## Design

### What stays the same

- `DataCapsule` keeps its role and its API: a name, a value, and open-ended
  metadata. It can be created and passed around on its own, as today.
- `RecordCapsule` still extends `DataCapsule`. A record still has its own name,
  its own value (`new RecordCapsule("record", "record")`) and its own metadata.
  Record-level metadata, such as the `Properties` that `PropertyLoader` attaches
  under `ALEPPO_DC_MDATA_PROPERTIES_KEY` and `MailWriter` and the flow-control
  classes read, stays in the record's own metadata.
- `getField(i)`, `getField(name)`, `addDataCapsule(...)`, `removeField(...)`,
  `getFieldCount()`, `compareKeys(...)`, `getKeyString()` and
  `replaceTokens(...)` keep their signatures.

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
    record Nested(Schema schema)              implements LogicalType { ... }  // RecordCapsule
    record List(LogicalType element)          implements LogicalType { ... }  // java.util.List of plain values
    record Capsules(boolean ordered)          implements LogicalType { ... }  // a collection of DataCapsules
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

`Nested`, `List`, `Capsules`, `JavaObject` and `Any` have no plain SQL
equivalent: their `sqlType()` is `Types.STRUCT`, `Types.ARRAY`, `Types.OTHER`,
`Types.JAVA_OBJECT` and `Types.OTHER`, and `ddl()` throws. Stages that need a
column type check for them at start-up (see "Writing nested data to flat
outputs").

`Field.attributes` keeps the rarely used, open-ended field metadata that exists
today: `display_name`, `xlocation` and `ylocation` (UI layout), `stat_type`,
and any key a 1.x processor sets with `setMetaData` that the schema has no
property for. It holds presentation hints and application data, not types.

### FieldValues: the fields of a record

```java
/** A schema plus one value per field. Owned by one thread at a time; not synchronized. */
public final class FieldValues {
    Schema schema();
    int size();
    Object get(int i);
    Object get(String name);
    void set(int i, Object value);       // checked against the field's type
    String getString(String name);
    Long getLong(String name);
    BigDecimal getDecimal(String name);  // and other typed getters
    FieldValues extend(Schema wider, Object... added);
    FieldValues without(String name);
}

public class RecordCapsule extends DataCapsule {
    // name, data and metadata are inherited from DataCapsule, as today
    private FieldValues fields;          // replaces ArrayList<DataCapsule> fields and the KeySpecification list

    public FieldValues fields();         // new: direct access for converted stages
    public Schema getSchema();           // shorthand for fields().schema()
    public DataCapsule getField(int i);  // a view, see below
    public DataCapsule getField(String name);
    // ...the rest of the 1.x API
}
```

- **Nulls** are `null` values. A field's view answers `isNull()` from its slot.
  The record's own `isNull` flag is unchanged.
- **Keys** come from the schema. That replaces the `KeySpecification` list and
  the per-field `isKey` metadata. `compareKeys`, `getKeyString` and
  `getKeyHash` read the key positions from the schema, so removing a field can
  no longer leave keys pointing at the wrong positions.
- **Copying a record** copies its `FieldValues` (the schema is shared, the
  value array is copied) along with its name, value and metadata, in
  `RecordCapsule.cloneDC()`. That override already exists: since 2.0 it
  copies the fields and keys (before, a copied record had no fields).

### Field views

`getField(...)` returns a `DataCapsule` that reads its name and metadata from
the schema and its value from the record's array. Views are created on demand
and hold no copies.

- **Reading and writing go through.** `view.setData(v)` sets the record's slot,
  as `getField(name).setData(v)` changes the record in 1.x.
- **`getMetaData(...)` is answered from the `Field`:** `typeName` (the SQL type
  name, consistently), `type` (`java.sql.Types`), `length`, `precision`,
  `scale`, `isKey`, and any other key from `Field.attributes`.
  `setMetaData(...)` on a view derives a new schema for the record (see
  "Compatibility").
- **A view belongs to its record.** Putting a view into another container,
  such as another record or a collection of capsules, stores its name, value
  and metadata there, not the view. `cloneDC()` on a view returns an ordinary,
  independent `DataCapsule`.

### Collections of capsules

`RecordCapsule` is one kind of collection: ordered, every member named by the
schema, and the same fields in every record of a stream. Other collections may
be added later: an ordered collection of arbitrary `DataCapsule`s, or an
unordered one looked up by name. The design leaves room for them as follows.

- **A collection is itself a `DataCapsule`,** as `RecordCapsule` is. It has its
  own name, value and metadata, and can be a field of a record or a member of
  another collection.
- **A shared interface for reading capsule containers.** Code that walks
  capsules, such as `XMLBuilder`, `JsonLinesBuilder`, `FieldFrequency` and
  `replaceTokens`, should work on any container, not only on records:

  ```java
  /** Something that holds DataCapsules. */
  public interface CapsuleContainer extends Iterable<DataCapsule> {
      int size();
      DataCapsule get(String name);      // null if absent; first match if names repeat
      boolean contains(String name);
      boolean ordered();                 // whether iteration order is meaningful
  }

  /** A container whose members have positions. */
  public interface OrderedCapsules extends CapsuleContainer {
      DataCapsule get(int i);
  }
  ```

  `RecordCapsule` implements `OrderedCapsules`. A new ordered collection
  implements `OrderedCapsules`, and an unordered one implements
  `CapsuleContainer`.
- **`FieldValues` is for capsules that share a shape, and only for them.**
  Records in a stream repeat the same fields, which is what makes a shared
  schema pay off. The members of a general collection can each have their own
  name, type and metadata, so a general collection stores the `DataCapsule`s
  themselves, as `RecordCapsule` does today. If members of one collection
  turn out to share a shape (for example, an ordered collection of order
  lines), it can hold `RecordCapsule`s, which share a schema among themselves.
- **Schemas describe collections from the outside.** A field that holds a
  collection is typed `Capsules(ordered)`. Its members aren't described by the
  record's schema, so start-up checks treat it as one opaque value. Builders
  and writers that can't hold it reject it at start-up, as for `Nested` and
  `List`. JSON Lines can write an unordered collection with unique names as a
  JSON object, and an ordered one as an array.
- **Adding to a collection copies views.** A field view put into a collection
  is stored as an independent `DataCapsule` (see "Field views"), so a
  collection never holds a reference into a record's array.

Things left for when a collection class is designed: whether member names must
be unique (open question 5), how equality and copying work, and whether a
collection exposes a schema when all its members share one.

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
- a nested, list, collection or Java-object field headed for a writer that
  can't hold it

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

- **Child records of a fixed shape** are `Nested(childSchema)`. The value is a
  `RecordCapsule`, and every child shares that schema, so nesting gets the same
  saving as the top level.
- **Child records whose shape varies** are `Nested(Any)`, and each child
  `RecordCapsule` carries its own cached schema, as records in an inferred
  stream do.
- **Repeated plain values** are `List(elementType)`: `List(Text(20))` for a
  list of names, and `List(Nested(schema))` for a repeated group of records,
  such as the lines of an order. Arrays (`Object[]`), which
  `RecordCapsule.toString()` already handles, are read as lists.
- **Collections of capsules** are `Capsules(ordered)` (see "Collections of
  capsules").
- Nesting goes as deep as the data does; each level is described by its own
  schema.

None of the built-in 1.x classes put a `RecordCapsule` inside another (the
`instanceof RecordCapsule` checks in the MQTT writers are on the top-level
record), but the class documentation invites it, so code outside the library may
do it. Since a child record is a `RecordCapsule` stored as the field's value,
`getField(...)` returns it as it is, `instanceof RecordCapsule` checks keep
working, and its own `getData()` returns its own value.

### Writing nested data to flat outputs

CSV, fixed-format files and database tables hold one value per column, so they
can't write a `Nested`, `List`, `Capsules`, `JavaObject` or `Any` field as it
is. JSON Lines, XML and Java serialization can. For flat outputs there are two
choices:

- **Reject at start-up:** the flow stops with an error naming the field, before
  any data moves.
- **Flatten:** a `Nested` field becomes one column per child field, named with
  dots (`address.city`, `address.zip`). Lists and collections can't be
  flattened without repeating the record, so they are still rejected, or
  written as JSON text if the writer is told to.

Which one is the default is open question 4.

### Types in one place

`LogicalType` becomes the single mapping between SQL types, Java classes and DDL,
replacing the conversions spread across the database reader, `DDLBuilder`,
`SpecificationBuilder` and the parsers. This also ends `DDLBuilder` writing every
decimal as `DECIMAL(10,2)`: it writes the field's own precision and scale.

### Moving records between processes

Messaging writers (JMS, MQTT, Kafka) and `HttpWriter` with JSON Lines can send a
stream's schema once, then only values. A Java-serialized `RecordCapsule`'s
`FieldValues` holds a reference to its shared schema, so a batch of records
serializes the schema once. A standalone `DataCapsule` serializes as it does
today.

## Compatibility with 1.x code

The 1.x API is used widely: `getField(...)` about 230 times and `getData()` about
150 times across the library, plus processors users have written. In 2.x it
keeps working, because the API stays on `RecordCapsule` and `DataCapsule` and
only the storage of fields changes.

- **`getField(...)` returns a field view** (see "Field views"). Code that reads
  or sets values and metadata through it works as before.
- **`addDataCapsule(dc, isKey)` copies** the capsule's name, value and metadata
  into the record: a field with that name, the type from its metadata or value,
  and the key flag from `isKey`. It derives a new schema for that record.
  Derived schemas are cached by (original schema, change), so a 1.x processor
  that adds the same field to every record creates one new schema, not one per
  record. Unconverted processors keep working, more slowly than converted ones.
- **`setMetaData(...)` on a field view** derives a new schema the same way.
  `setMetaData(...)` on the record itself, or on a standalone `DataCapsule`,
  works as today.
- **Nested `RecordCapsule`s keep working** (see "Nested records and lists").

Two things behave differently, and the 2.0 release notes will say so:

- **`setData(...)` no longer writes the Java class name into `typeName`,** on
  any `DataCapsule`. `typeName` holds a type name set by whoever describes the
  value (the SQL type for fields). Code that relied on the class name should
  use `getData().getClass()`.
- **A record no longer holds the capsule object that was added.** In 1.x,
  adding the same `DataCapsule` to two records shared it, and changing it later
  changed both records. In 2.0 each record has its own copy of the value, and
  changes go through `getField(...)`.

`KeySpecification` and the per-field `isKey` metadata key are deprecated in 2.0
and removed in 3.0. `DataCapsule`, its metadata API and `RecordCapsule` stay.

## Plan

**1.x (nothing breaks)**
- Add `Field`, `Schema`, `LogicalType` and the SQL/Java type mapping alongside
  the existing classes.
- Move `DDLBuilder`, `SpecificationBuilder` and `DBRecordWriter` onto the type
  mapping. This fixes the `DECIMAL(10,2)` limitation.
- Parsers also produce a `Schema` from their layout, available through a new
  `RecordCapsule.getSchema()` derived on demand.
- Add `CapsuleContainer` and `OrderedCapsules`, implemented by `RecordCapsule`,
  and move builders and monitors that walk fields onto them.
- ~~Fix `cloneDC()` on a `RecordCapsule` so it copies the fields.~~ Done
  (2.0 development).

**2.0**
- Replace `RecordCapsule`'s field list and `KeySpecification` list with
  `FieldValues`, and add field views.
- Stop `setData(...)` writing the class name into `typeName`.
- Agree on schemas at flow start through `SchemaAware`.
- Convert the built-in readers, parsers, processors, builders and writers to
  build `FieldValues` directly (the `addDataCapsule` calls are in about 40
  files).
- Messaging writers send the schema once per stream.
- Release notes list the two behavior changes and the deprecations.

**Later, any release**
- Collection classes on `CapsuleContainer`, ordered or unordered, when they're
  wanted.

**3.0**
- Remove `KeySpecification` and the `isKey` metadata key.

## How we'll know it worked

- Memory per record and records per second, measured on a large CSV-to-database
  flow and a large JSON Lines flow before and after. Expect the largest gain
  where records have many fields.
- The 1.x suite passes on 2.0 through the unchanged API, except tests of the two
  intended behavior changes.
- New tests show the start-up checks rejecting each mismatch listed above
  before any record is read.
- Tests cover each widening rule, nested and list fields round-tripping through
  JSON Lines, a 1.x processor that nests `RecordCapsule`s working unchanged, a
  field view put into another record being copied, and a builder writing any
  `CapsuleContainer`.

## Alternatives considered

- **Adopt Avro `GenericRecord` or a similar library.** Mature, with schema
  evolution and compact encoding, but it adds a dependency and its own type
  system to every user, and the `DataCapsule` API would still be needed on top.
  `Schema` can be mapped to Avro later if streams need to be exchanged with
  other systems.
- **Replace `RecordCapsule` with a new `Record` class** that wraps or replaces
  it, and retire `DataCapsule`. An earlier draft of this proposal did that. It
  treated `DataCapsule` as only a field of a record, which it isn't, and would
  have removed the general capsule other code and future collections build on.
- **Keep per-value metadata, but intern the maps.** Saves memory, but keeps
  runtime-only type checks, the two-meanings `typeName` key and the separate
  key list.
- **Only fix `typeName`.** Small and worthwhile, and included in 2.0, but it
  leaves the other problems.

## Open questions

1. How common are streams whose records vary (XML nodes, JSON without
   `fields`)? This decides how much effort goes into per-kind schemas.
2. Should field names be matched regardless of case everywhere, or only at the
   database boundary, as `DBRecordWriter` does now?
3. Should `FieldValues.set` convert compatible values (for example `Integer` to
   `Long`), or reject anything that isn't already the field's Java class?
4. For flat outputs (CSV, fixed format, database tables), should nested fields
   be rejected at start-up by default, or flattened to dotted column names
   unless a writer setting turns that off?
5. For the future capsule collections: may an unordered collection hold two
   capsules with the same name, and may an ordered one? A record may not, once
   its fields come from a schema, though 1.x `addDataCapsule` allowed it.

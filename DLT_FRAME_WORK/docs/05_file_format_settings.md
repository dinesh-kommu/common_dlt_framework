# File format settings (file_options)

## File format settings (file_options)

Put these in `source_object_settings.file_options`. Each format has its own options.
Options you leave out use the Spark / framework default.

All values are written as text in double quotes, also numbers and true / false: `"header": "true"`, `"cloudFiles.maxFilesPerTrigger": "500"`.

`nb_build_control_entry` shows the options of the format you pick, with what each one is for.

### Your own schema or detected types

`source_object_settings.schema` decides how column types are found:

| `schema` | What happens |
|---|---|
| empty or missing | Types are detected from the files: `inferSchema` (full load) or `cloudFiles.inferColumnTypes` (incremental). New columns are added (`addNewColumns`) |
| given, e.g. `customer_id INT, customer_name STRING` | The files are read with exactly these columns and types. Type detection is off, and new columns go to `_rescued_data` instead of being added |

With a schema, do not set `cloudFiles.schemaEvolutionMode` to `addNewColumns`: Auto Loader refuses it. `rescue`, `failOnNewColumns` and `none` work. Rules for writing the schema: [04_control_table_reference](04_control_table_reference.md).

### csv

Use for delimited text files (comma, pipe, tab ...).

Framework already sets: `pathGlobFilter = *.csv`, `rescuedDataColumn = _rescued_data`; full load also `inferSchema = true`; incremental also `cloudFiles.inferColumnTypes = true`.

| Option | Values | What it is for |
|---|---|---|
| `header` | `true` / `false` | First line has the column names. Spark default is false, so set true when the file has a header row |
| `delimiter` | text | Column separator, e.g. \| or ; or \t. Default is , |
| `quote` | text | Character around text values. Default is " |
| `escape` | text | Character before a quote inside a value. Default is \ |
| `multiLine` | `true` / `false` | true when one record can go over many lines (line breaks inside quoted values) |
| `encoding` | text | File encoding, e.g. UTF-8, ISO-8859-1, UTF-16. Default UTF-8 |
| `nullValue` | text | Text that means NULL, e.g. NA, NULL, - |
| `emptyValue` | text | Value to use for empty strings |
| `dateFormat` | text | Date pattern in the file, e.g. dd-MM-yyyy or dd/MM/yyyy |
| `timestampFormat` | text | Timestamp pattern in the file, e.g. dd-MM-yyyy HH:mm:ss |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad rows: PERMISSIVE keeps them (bad parts go to _rescued_data), DROPMALFORMED skips them, FAILFAST stops the run |
| `ignoreLeadingWhiteSpace` | `true` / `false` | true = remove spaces before each value |
| `ignoreTrailingWhiteSpace` | `true` / `false` | true = remove spaces after each value |
| `skipRows` | text | Number of lines to skip at the top of the file before the header |
| `inferSchema` | `true` / `false` | Full load only: detect column types. Incremental uses cloudFiles.inferColumnTypes instead |

Example:

```json
"file_options": {"header": "true", "delimiter": "|", "dateFormat": "dd-MM-yyyy", "nullValue": "NA"}
```

### json

Use for JSON files: one record per line (JSON Lines), or one big JSON document / array per file (`multiLine = true`).

Framework already sets: `rescuedDataColumn = _rescued_data`; incremental also `cloudFiles.inferColumnTypes = true`.

| Option | Values | What it is for |
|---|---|---|
| `multiLine` | `true` / `false` | true = one record over many lines, or the whole file is one JSON array. false = one record per line |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad records: keep, skip, or stop the run |
| `primitivesAsString` | `true` / `false` | true = read numbers and booleans as text |
| `allowComments` | `true` / `false` | true = allow // and /* */ comments in the file |
| `allowSingleQuotes` | `true` / `false` | true = allow 'single quotes' around names and values |
| `dateFormat` | text | Date pattern in the file, e.g. dd-MM-yyyy |
| `timestampFormat` | text | Timestamp pattern in the file |
| `encoding` | text | File encoding. Default UTF-8 |

Example:

```json
"file_options": {"multiLine": "true"}
```

### parquet

Use for Parquet files, e.g. exports from another Spark / Databricks / ADF copy.

Framework already sets: `rescuedDataColumn = _rescued_data`. Parquet files carry their own column types, so most loads need no options.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |
| `datetimeRebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Very old dates (before 1582) written by old Spark / Hive. LEGACY reads them the old way |
| `int96RebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Same as above for INT96 timestamps (files from Hive / Impala) |

Example:

```json
"file_options": {}
```

### avro

Use for Avro files, e.g. Kafka / Event Hub capture files.

Framework already sets: `rescuedDataColumn = _rescued_data`. Avro files carry their own schema.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |
| `avroSchema` | text | Avro schema (JSON) to read the files with, instead of the schema inside the file |
| `datetimeRebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Very old dates written by old Spark / Hive |

Example:

```json
"file_options": {}
```

### orc

Use for ORC files from Hive.

ORC files carry their own column types. Most loads need no options.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |

Example:

```json
"file_options": {}
```

### xml

Use for XML files, e.g. SAP IDoc exports.

Framework already sets: `rescuedDataColumn = _rescued_data`; incremental also `cloudFiles.inferColumnTypes = true`. `rowTag` is required.

| Option | Values | What it is for |
|---|---|---|
| `rowTag` | text | Required. XML element that is one row, e.g. claim for <claim>...</claim> |
| `attributePrefix` | text | Prefix for XML attributes turned into columns. Default _ |
| `valueTag` | text | Column name for the element text when the element also has attributes. Default _VALUE |
| `ignoreNamespace` | `true` / `false` | true = ignore namespace prefixes like ns:claim |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad records: keep, skip, or stop the run |
| `dateFormat` | text | Date pattern in the file |
| `timestampFormat` | text | Timestamp pattern in the file |
| `encoding` | text | File encoding. Default UTF-8 |

Example:

```json
"file_options": {"rowTag": "claim", "attributePrefix": "_"}
```

### text

Use when you want each line as text and will split it later with an `expr` transformation.

Each row has one column, `value`, with the line (or the whole file).

| Option | Values | What it is for |
|---|---|---|
| `wholetext` | `true` / `false` | true = the whole file is one row. false = one row per line |
| `lineSep` | text | Line separator. Default handles \n, \r\n and \r |

Example:

```json
"file_options": {"wholetext": "false"}
```

### Options for every format

| Option | Values | What it is for |
|---|---|---|
| `pathGlobFilter` | text | Read only files whose name matches, e.g. claims_*.csv. Framework default for CSV is *.csv |
| `modifiedAfter` | text | Read only files changed after this time, e.g. 2026-12-01T00:00:00 |

### Auto Loader options (only for `load_type = incremental`)

These control how new files are found and how new columns are handled.

| Option | Values | What it is for |
|---|---|---|
| `cloudFiles.schemaEvolutionMode` | `addNewColumns` / `rescue` / `failOnNewColumns` / `none` | New columns in a file: addNewColumns (framework default) stops once and adds them, rescue puts them in _rescued_data, failOnNewColumns stops, none ignores them |
| `cloudFiles.schemaHints` | text | Fix the type of some columns, e.g. claim_amount DECIMAL(18,2), claim_date DATE |
| `cloudFiles.inferColumnTypes` | `true` / `false` | Detect column types for csv/json/xml. Framework default true. false = all columns are text |
| `cloudFiles.allowOverwrites` | `true` / `false` | true = read a file again when it is overwritten with the same name |
| `cloudFiles.includeExistingFiles` | `true` / `false` | false = at the first run skip files already in the folder, read only new ones |
| `cloudFiles.maxFilesPerTrigger` | text | Most files per batch. Framework default 10000 |

Example: fix two column types and re-read overwritten files:

```json
"file_options": {"header": "true", "cloudFiles.schemaHints": "claim_amount DECIMAL(18,2), claim_date DATE", "cloudFiles.allowOverwrites": "true"}
```

`inferSchema` is for full load only. In incremental load Auto Loader ignores it and uses `cloudFiles.inferColumnTypes`, which the framework already turns on.

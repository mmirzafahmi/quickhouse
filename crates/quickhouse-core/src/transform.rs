//! Column selection and mapping: turn the resolved *source* schema into a plan
//! describing which source columns to read and how the *destination* columns
//! are named and typed.
//!
//! Renames only relabel Arrow fields (data is identical). Type overrides
//! usually only change the ClickHouse DDL type; ClickHouse converts the
//! incoming Arrow physical type to the destination column type at insert
//! time (e.g. `String` -> `UUID`), which is why the Arrow type is otherwise
//! left untouched. The one exception: an arbitrary-precision NUMERIC/DECIMAL
//! source column overridden to `"Decimal(P, S)"` (`P <= 38`) also gets its
//! Arrow type promoted to `Decimal128(P, S)` here, so the decoder can decode
//! it exactly instead of through a lossy `Float64` round-trip — see
//! `decimal.rs`. `numeric_as_decimal` supplies that same override for every
//! arbitrary-precision decimal column at once, for when the point is to stop
//! losing precision generally rather than on one known column.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::types::{validate_decimal_precision_and_scale, Decimal128Type};
use arrow_schema::{DataType, TimeUnit};

use crate::config::{DestKind, TransferConfig};
use crate::decimal::parse_decimal_override;
use crate::error::{EtlError, Result};
use crate::types::{may_coerce_to_null, ColumnType};

/// Classify a destination datetime type name into the Arrow timezone it
/// implies: `Some(Some(tz))` = tz-aware (BigQuery `TIMESTAMP` / ClickHouse
/// `DateTime64(P, 'tz')`), `Some(None)` = naive (BigQuery `DATETIME` /
/// ClickHouse `DateTime64(P)`), and `None` = not a datetime type at all (so
/// the source Arrow type is left untouched).
///
/// This is what makes a `type_overrides` entry flip a datetime column's
/// *encoding*, not just its DDL string. MySQL datetimes now default to
/// tz-aware UTC (see `types::map_mysql_type`), so `type_overrides={col:
/// "DATETIME"}` is the per-column opt-out back to naive — and because the Arrow
/// tz flag drives the BigQuery Storage Write proto encoding (Int64 micros vs
/// civil string) and the destination column type, flipping it here fixes the
/// whole chain, which a DDL-only relabel could not (it would leave a
/// TIMESTAMP-encoded payload aimed at a DATETIME column, or vice-versa).
///
/// Recognizes BigQuery names (`TIMESTAMP`/`DATETIME`) and ClickHouse names
/// (`DateTime`/`DateTime64(...)`), case-insensitively.
pub(crate) fn datetime_override_tz(dest_type: &str) -> Option<Option<Arc<str>>> {
    let trimmed = dest_type.trim();
    let upper = trimmed.to_ascii_uppercase();
    // BigQuery scalar names are exact.
    if upper == "TIMESTAMP" {
        return Some(Some(Arc::from("UTC")));
    }
    if upper == "DATETIME" {
        return Some(None);
    }
    // ClickHouse `DateTime` / `DateTime64(P[, 'tz']])`: tz-aware iff a quoted
    // timezone argument is present.
    if upper.starts_with("DATETIME") {
        return Some(extract_quoted_tz(trimmed));
    }
    None
}

/// The ClickHouse type a portable `type_overrides` datetime name stands for.
///
/// `DATETIME` and `TIMESTAMP` are the BigQuery spellings of a naive and a UTC
/// datetime, and the docs present them as working for either destination.
/// ClickHouse, though, reads both as aliases of its *second*-precision
/// `DateTime`, so written into the DDL verbatim they silently dropped every
/// microsecond on insert. Here they become the microsecond types they stand
/// for. ClickHouse's own `DateTime`, spelled that way, is left alone: that
/// caller asked for seconds.
fn clickhouse_datetime_spelling(dest_type: String) -> String {
    let trimmed = dest_type.trim();
    if trimmed.eq_ignore_ascii_case("DATETIME") && trimmed != "DateTime" {
        "DateTime64(6)".to_string()
    } else if trimmed.eq_ignore_ascii_case("TIMESTAMP") {
        "DateTime64(6, 'UTC')".to_string()
    } else {
        dest_type
    }
}

/// Extract a single-quoted timezone argument (e.g. `UTC` from
/// `DateTime64(6, 'UTC')`), or `None` when the type carries no timezone.
fn extract_quoted_tz(s: &str) -> Option<Arc<str>> {
    let start = s.find('\'')?;
    let rest = &s[start + 1..];
    let end = rest.find('\'')?;
    Some(Arc::from(&rest[..end]))
}

/// Parse a `column_transform_types` value into the Arrow decode type it
/// names. Deliberately only the parameterless variants `decode.rs`'s
/// `ColBuilder` supports outright — `Timestamp`/`Decimal128` need extra
/// timezone/precision info that `type_overrides` (via `datetime_override_tz`/
/// `resolve_decimal_promotion` above) already resolves, so a type change
/// involving either still goes through that path instead.
fn parse_column_transform_type(name: &str) -> Option<DataType> {
    match name {
        "Boolean" | "Bool" => Some(DataType::Boolean),
        "Int16" => Some(DataType::Int16),
        "Int32" => Some(DataType::Int32),
        "Int64" => Some(DataType::Int64),
        "UInt32" => Some(DataType::UInt32),
        "Float32" => Some(DataType::Float32),
        "Float64" => Some(DataType::Float64),
        "Utf8" | "String" | "Text" => Some(DataType::Utf8),
        "Binary" => Some(DataType::Binary),
        "Date32" | "Date" => Some(DataType::Date32),
        _ => None,
    }
}

/// Decide whether an arbitrary-precision decimal column (default `Float64`)
/// should be promoted to an exact `Decimal128(P, S)` Arrow type, from its
/// resolved destination type string. Returns `Some((p, s))` to promote, `None`
/// to keep the default lossy `Float64`.
///
/// Two triggers: (1) a ClickHouse-style `Decimal(P, S)` override (any dest) —
/// unchanged behavior, preserving the exact P>38 config error; (2) for a
/// **BigQuery** destination only, a bare `"NUMERIC"` override maps to
/// `Decimal128(38, 9)` (BigQuery `NUMERIC` == `NUMERIC(38, 9)`), so the value
/// is delivered exactly instead of through `Float64`. `BIGNUMERIC` and
/// parameterized `NUMERIC(P, S)` are deliberately NOT matched (they'd need
/// Decimal256 / can't be expressed) — they fall through to today's `Float64`,
/// so nothing regresses.
fn resolve_decimal_promotion(
    ch_inner: &str,
    dest_kind: DestKind,
    dest_name: &str,
) -> Result<Option<(u8, i8)>> {
    if let Some((p, s)) = parse_decimal_override(ch_inner) {
        validate_decimal_precision_and_scale::<Decimal128Type>(p, s).map_err(|e| {
            EtlError::config(format!(
                "column '{dest_name}': type_overrides '{ch_inner}' is not a valid \
                 Decimal128(P,S) override: {e} (Decimal256/P>38 isn't supported yet — \
                 use P<=38, or drop the override to keep the default lossy Float64 mapping)"
            ))
        })?;
        return Ok(Some((p, s)));
    }
    if dest_kind == DestKind::BigQuery && ch_inner.trim().eq_ignore_ascii_case("NUMERIC") {
        return Ok(Some((38, 9)));
    }
    Ok(None)
}

#[derive(Debug)]
pub struct SelectPlan {
    /// Source column names to read, in order (drives the COPY SELECT list).
    pub source_columns: Vec<String>,
    /// Parallel to `source_columns`: an optional SQL value expression to emit
    /// as `<expr> AS <col>` instead of the bare column (from
    /// `cfg.column_transforms`). `None` = read the column verbatim. Consumed by
    /// the SQL builders (`copy_sql`/`select_sql`); the BigQuery reader ignores
    /// it (it reads bare `source_columns`).
    pub source_select_exprs: Vec<Option<String>>,
    /// Destination columns: dest name + source OID/Arrow type + (maybe) overridden CH type.
    /// Used both to build the Arrow decode schema and to generate DDL.
    pub dest_columns: Vec<ColumnType>,
}

/// What the destination already holds, for the choices a plan must not make
/// against an existing table — today, whether a declared-precision decimal
/// defaults to an exact `Decimal(P, S)` (see [`declared_decimal_default`]).
#[derive(Debug, Clone)]
pub enum ExistingColumns {
    /// The destination table doesn't exist yet: every column is created fresh.
    NoTable,
    /// The destination's current columns: name -> type, as the destination
    /// spells it (`Nullable(Decimal(15, 2))`, `FLOAT`, `NUMERIC`, ...).
    Known(HashMap<String, String>),
    /// The table exists, but its column types couldn't be read.
    Unknown,
}

impl ExistingColumns {
    /// The destination type of `name`, if the table has that column. Exact
    /// first, then case-insensitively: BigQuery column names are.
    fn type_of(&self, name: &str) -> Option<&str> {
        let ExistingColumns::Known(cols) = self else {
            return None;
        };
        cols.get(name)
            .or_else(|| {
                cols.iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v)
            })
            .map(String::as_str)
    }
}

/// How the destination's existing declared-precision decimal columns are
/// typed. A declared-precision column new to the table follows it, so schema
/// evolution doesn't put a `Decimal(P, S)` beside `Float64` siblings (see
/// [`existing_decimals`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExistingDecimals {
    /// No table, or no such column in it yet: nothing to follow.
    None,
    /// Every one is an exact decimal.
    Decimal,
    /// Every one is non-decimal: a table created under the pre-0.20.1
    /// `Float64` default.
    Float,
    /// Both. Destination column names of each, sorted.
    Mixed {
        decimal: Vec<String>,
        float: Vec<String>,
    },
}

/// Classify the destination columns fed by a source column that declares its
/// precision, among the columns this transfer sends.
///
/// Only columns the declared default decides count. A column with its own
/// `type_overrides` entry was typed on purpose, so it neither sets the
/// convention nor makes the table mixed. Neither does one the default can't
/// fire for on this destination (a BigQuery `NUMERIC` past 9 fractional or 29
/// integer digits): it is `Float64` in a table created fresh, too.
pub fn existing_decimals(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
    existing: &ExistingColumns,
) -> ExistingDecimals {
    // A CSV folder's columns have no types for a new one to follow, and an
    // in-memory read's table is created fresh every time.
    if matches!(dest_kind, DestKind::Csv | DestKind::Memory) {
        return ExistingDecimals::None;
    }
    let mut decimal = Vec::new();
    let mut float = Vec::new();
    let included = source
        .iter()
        .filter(|c| cfg.include.is_empty() || cfg.include.contains(&c.name))
        .filter(|c| !cfg.exclude.contains(&c.name));
    for c in included {
        let Some((p, s)) = c.declared_decimal else {
            continue;
        };
        let dest_name = cfg.rename.get(&c.name).unwrap_or(&c.name);
        let overridden =
            cfg.type_overrides.contains_key(&c.name) || cfg.type_overrides.contains_key(dest_name);
        if overridden || !decimal_fits(p, s, dest_kind) {
            continue;
        }
        match existing.type_of(dest_name) {
            Some(t) if is_decimal_type(t) => decimal.push(dest_name.clone()),
            Some(_) => float.push(dest_name.clone()),
            None => {}
        }
    }
    decimal.sort();
    float.sort();
    match (decimal.is_empty(), float.is_empty()) {
        (true, true) => ExistingDecimals::None,
        (false, true) => ExistingDecimals::Decimal,
        (true, false) => ExistingDecimals::Float,
        (false, false) => ExistingDecimals::Mixed { decimal, float },
    }
}

/// Whether `Decimal(P, S)` fits the destination. BigQuery's `NUMERIC` holds
/// at most 9 fractional and 29 integer digits; a declared precision past 38
/// never reaches here (it isn't recorded as declared).
fn decimal_fits(p: u8, s: i8, dest_kind: DestKind) -> bool {
    !(dest_kind == DestKind::BigQuery && (s > 9 || i16::from(p) - i16::from(s) > 29))
}

/// A destination type that already holds exact decimals: ClickHouse
/// `Decimal(P, S)` (bare or `Nullable`), BigQuery `NUMERIC` / `BIGNUMERIC`.
fn is_decimal_type(dest_type: &str) -> bool {
    let upper = dest_type.to_ascii_uppercase();
    upper.contains("DECIMAL") || upper.starts_with("NUMERIC") || upper.starts_with("BIGNUMERIC")
}

/// The exact `Decimal(P, S)` a declared-precision decimal column defaults to
/// when neither `type_overrides` nor `numeric_as_decimal` names a type for it.
///
/// A source column that declares `numeric(P, S)` / `DECIMAL(P, S)` says exactly
/// what it holds, so the historical `Float64` default — right only for an
/// unconstrained PostgreSQL `numeric`, whose type carries no precision — threw
/// that away for nothing and let values like 32.9 arrive as 32.89999999999999.
/// Two limits keep the default from breaking an existing table or creating one
/// the destination can't hold:
/// - **An existing destination column keeps its type.** The default only fires
///   for a column created fresh, or one that is already a decimal. A table that
///   already holds floats in that column keeps receiving floats — a BigQuery
///   `FLOAT64` column would reject decimal-encoded rows outright — and a table
///   whose column types couldn't be read gets no default at all.
/// - **A column new to an existing table follows the table.** Where every
///   other declared-precision column there is non-decimal (`decimals` is
///   [`ExistingDecimals::Float`]), the new one is `Float64` as well. Without
///   this, `evolve_schema` on a table created before 0.20.1 added a
///   `Decimal(P, S)` beside `Float64` siblings, and ClickHouse has no
///   arithmetic or common supertype across the two.
/// - **BigQuery's `NUMERIC` holds at most 9 fractional and 29 integer digits.**
///   A declared type past either stays `Float64` rather than landing in a
///   column that can't hold it.
fn declared_decimal_default(
    c: &ColumnType,
    dest_name: &str,
    dest_kind: DestKind,
    existing: &ExistingColumns,
    decimals: &ExistingDecimals,
) -> Option<String> {
    let (p, s) = c.declared_decimal?;
    match existing {
        ExistingColumns::NoTable => {}
        ExistingColumns::Unknown => return None,
        ExistingColumns::Known(_) => match existing.type_of(dest_name) {
            Some(dest_type) if !is_decimal_type(dest_type) => return None,
            Some(_) => {}
            None if *decimals == ExistingDecimals::Float => return None,
            None => {}
        },
    }
    if !decimal_fits(p, s, dest_kind) {
        return None;
    }
    Some(format!("Decimal({p}, {s})"))
}

/// Whether `asked`, a `type_overrides` entry or `numeric_as_decimal` for
/// source column `c`, would have the plan decode it as a decimal that the
/// existing BigQuery column `dest_name` can't take (#57).
///
/// A decimal goes through Storage Write as a proto `string` field, which
/// BigQuery refuses for a `FLOAT` column ("The proto field mismatched with
/// BigQuery field"), and an override only types a column quickhouse creates
/// (`ignored_type_override` reports it). So the column is planned as it would
/// be with no override, the type it already has, and its values are converted
/// to that before the write, on both write methods. A `NUMERIC`/`BIGNUMERIC`
/// column takes the decimal as it is, and a `STRING` one takes its text.
fn bigquery_column_refuses_decimal(
    c: &ColumnType,
    asked: &str,
    dest_name: &str,
    dest_kind: DestKind,
    existing: &ExistingColumns,
) -> bool {
    if dest_kind != DestKind::BigQuery || !c.arbitrary_precision_decimal {
        return false;
    }
    // An invalid decimal is refused later with its own error: leave it there.
    if !matches!(
        resolve_decimal_promotion(asked, dest_kind, dest_name),
        Ok(Some(_))
    ) {
        return false;
    }
    match existing.type_of(dest_name) {
        Some(has) => !is_decimal_type(has) && !has.trim().eq_ignore_ascii_case("STRING"),
        None => false,
    }
}

/// Whether [`plan_for_destination`] needs the destination's existing column
/// types for `cfg`'s overrides: a BigQuery destination, an arbitrary-precision
/// decimal, and an override or `numeric_as_decimal` that could type it (see
/// [`bigquery_column_refuses_decimal`]).
pub fn overrides_need_existing_columns(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
) -> bool {
    dest_kind == DestKind::BigQuery
        && (!cfg.type_overrides.is_empty() || cfg.numeric_as_decimal.is_some())
        && source.iter().any(|c| c.arbitrary_precision_decimal)
}

/// Refuse a `key` that names no column this transfer writes, before anything
/// is read or written (#45).
///
/// `key` names destination columns, so a source name that `rename` changes,
/// a column `include`/`exclude` leaves out, or a typo, used to reach the DDL
/// and fail there with ClickHouse's `UNKNOWN_IDENTIFIER`, naming neither the
/// argument nor the rename. Case-insensitive for BigQuery, whose column names
/// are.
fn ensure_key_columns(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
    dest_columns: &[ColumnType],
) -> Result<()> {
    let same = |a: &str, b: &str| match dest_kind {
        DestKind::BigQuery => a.eq_ignore_ascii_case(b),
        DestKind::ClickHouse | DestKind::Csv | DestKind::Memory => a == b,
    };
    for k in &cfg.key {
        if dest_columns.iter().any(|c| same(&c.name, k)) {
            continue;
        }
        let in_source = source.iter().any(|c| &c.name == k);
        let left_out =
            (!cfg.include.is_empty() && !cfg.include.contains(k)) || cfg.exclude.contains(k);
        let why = match cfg.rename.get(k) {
            _ if in_source && left_out => {
                ": the source has it, but include/exclude leaves it out".to_string()
            }
            Some(renamed) if in_source => format!(
                ": rename turns source column '{k}' into '{renamed}', and key takes the \
                 destination name, so use '{renamed}'"
            ),
            _ => String::new(),
        };
        let have = dest_columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(EtlError::config(format!(
            "key column '{k}' is not a destination column{why}. key names columns as the \
             destination has them, after rename/include/exclude; this transfer writes: {have}"
        )));
    }
    Ok(())
}

pub fn plan(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
) -> Result<SelectPlan> {
    plan_with(source, cfg, dest_kind, true)
}

/// [`plan`], with control over whether the reading source's decoder can turn an
/// otherwise-valid value into NULL (see [`may_coerce_to_null`]).
///
/// Every hand-written decoder can — a zero-date, an out-of-`ch_range` year, a
/// decimal past its declared precision — so `plan` passes `true` and every
/// `Date32`/`Timestamp`/`Decimal128` destination column is widened to nullable
/// regardless of the source's own `NOT NULL`. The ClickHouse source is the one
/// that can't: it reads Arrow the server already produced, from values the
/// server already holds inside ClickHouse's own representable window, through a
/// `CAST` that is exact or a hard error rather than a silent NULL. Passing
/// `false` there is what keeps a ClickHouse -> ClickHouse copy from quietly
/// re-typing every date and decimal column to `Nullable(...)` on the way
/// through.
pub fn plan_with(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
    source_may_coerce_to_null: bool,
) -> Result<SelectPlan> {
    plan_for_destination(
        source,
        cfg,
        dest_kind,
        source_may_coerce_to_null,
        &ExistingColumns::NoTable,
    )
}

/// [`plan_with`], told what the destination table already holds, so a default
/// that would change an existing column's type is held back (see
/// [`declared_decimal_default`]). The transfer paths call this; `plan` and
/// `plan_with` assume a table created fresh.
pub fn plan_for_destination(
    source: &[ColumnType],
    cfg: &TransferConfig,
    dest_kind: DestKind,
    source_may_coerce_to_null: bool,
    existing: &ExistingColumns,
) -> Result<SelectPlan> {
    // A CSV destination keeps no column types, so an existing folder never
    // holds a default back: every run writes the text of what it reads. An
    // in-memory read creates its table fresh every time (a retry finds the
    // one a failed attempt created, which must not change the plan).
    let existing = if matches!(dest_kind, DestKind::Csv | DestKind::Memory) {
        &ExistingColumns::NoTable
    } else {
        existing
    };
    // 1. Apply include (allowlist) then exclude (denylist) on source names.
    let included: Vec<&ColumnType> = source
        .iter()
        .filter(|c| cfg.include.is_empty() || cfg.include.contains(&c.name))
        .filter(|c| !cfg.exclude.contains(&c.name))
        .collect();

    if included.is_empty() {
        return Err(EtlError::config(
            "column selection (include/exclude) left no columns to transfer",
        ));
    }

    // Validate include names actually exist, to fail loudly on typos.
    for want in &cfg.include {
        if !source.iter().any(|c| &c.name == want) {
            return Err(EtlError::config(format!(
                "include column '{want}' not found in source"
            )));
        }
    }

    // Validate column_transforms keys against the columns actually being
    // transferred (post include/exclude), and reject an empty expression —
    // fail loudly on a typo or a no-op rather than silently ignoring it.
    for (col, expr) in &cfg.column_transforms {
        if !included.iter().any(|c| &c.name == col) {
            return Err(EtlError::config(format!(
                "column_transforms references column '{col}', which isn't in the transferred set \
                 (check the name, and that it isn't excluded / left out of include)"
            )));
        }
        if expr.trim().is_empty() {
            return Err(EtlError::config(format!(
                "column_transforms['{col}'] is an empty expression"
            )));
        }
    }

    // `column_transform_types` only makes sense paired with a value
    // transform that actually changes the wire shape (bug report B6) —
    // without one, it would just misdecode a column whose wire bytes still
    // match its ordinary resolved type.
    for col in cfg.column_transform_types.keys() {
        if !cfg.column_transforms.contains_key(col) {
            return Err(EtlError::config(format!(
                "column_transform_types['{col}'] has no matching column_transforms['{col}'] \
                 entry — a decode-type override only makes sense paired with a value transform \
                 that changes what's actually sent on the wire"
            )));
        }
    }

    // ClickHouse rejects a Nullable column in ORDER BY / PRIMARY KEY outright.
    // Nullability is normally resolved from the source's NOT NULL constraints,
    // but that resolution only works for a plain table (see
    // PgSource::resolve_columns's `base_table` param); with `source_query`
    // there's no table to check constraints against, so every column
    // defaults to nullable. A business/dedup key should never be null
    // regardless of how the schema was resolved, so force it here. `not_null`
    // (bug report B5) extends this same override to a column that's only
    // referenced from `partition_by`'s expression — not covered by
    // key/order_by/primary_key, but ClickHouse rejects a nullable partition
    // key exactly the same way, and unlike those, `partition_by` is a raw SQL
    // expression this crate can't reliably reverse-engineer a column name out
    // of — hence an explicit opt-in list instead.
    let key_columns: HashSet<&str> = cfg
        .key
        .iter()
        .chain(cfg.order_by.iter())
        .chain(cfg.primary_key.iter())
        .chain(cfg.not_null.iter())
        .map(|s| s.as_str())
        .collect();

    let decimals = existing_decimals(source, cfg, dest_kind, existing);
    // Columns the ClickHouse engine's own parameters name (a
    // `ReplacingMergeTree(ver)` version, a collapsing sign), which it refuses
    // as Nullable just as it does a sort key. A `source_query` resolves every
    // column as nullable, so without this a computed version column failed
    // the CREATE with `Code: 169`.
    let engine_columns = if dest_kind == DestKind::ClickHouse {
        crate::ddl::engine_parameter_columns(&cfg.effective_engine())
    } else {
        Vec::new()
    };
    let mut source_columns = Vec::with_capacity(included.len());
    let mut source_select_exprs = Vec::with_capacity(included.len());
    let mut dest_columns = Vec::with_capacity(included.len());
    for c in included {
        source_columns.push(c.name.clone());
        // A column_transforms entry (keyed by SOURCE column name) becomes the
        // SELECT expression `<expr> AS <col>`; otherwise read the bare column.
        // The transform changes the VALUE, not the resolved column type — pair
        // it with type_overrides if the destination type must change too.
        source_select_exprs.push(cfg.column_transforms.get(&c.name).cloned());
        let dest_name = cfg
            .rename
            .get(&c.name)
            .cloned()
            .unwrap_or_else(|| c.name.clone());
        // On BigQuery, an override that asks for a decimal an existing column
        // can't take is left out of the plan, as `declared_decimal_default`
        // leaves its default out: see `bigquery_column_refuses_decimal`.
        let applies = |asked: &String| {
            !bigquery_column_refuses_decimal(c, asked, &dest_name, dest_kind, existing)
        };
        let ch_inner = cfg
            .type_overrides
            .get(&c.name)
            .or_else(|| cfg.type_overrides.get(&dest_name))
            .filter(|asked| applies(asked))
            .cloned()
            // Bug report B7b: an arbitrary-precision decimal (Postgres
            // `numeric`, MySQL DECIMAL, BigQuery NUMERIC) otherwise decodes
            // through a lossy `Float64` round-trip, which is how values like
            // 32.89999999999999 reach a destination that was asked for 32.9.
            // Exact decoding was already available per column via
            // `type_overrides={col: "Decimal(P,S)"}` — easy to forget for one
            // column out of dozens, and forgetting it is silent. This applies
            // one `Decimal(P,S)` to *every* such column that has no explicit
            // override of its own, so the safe choice is a single argument
            // rather than an audit. An explicit `type_overrides` entry still
            // wins, and everything downstream (P/S validation, the Arrow
            // promotion below, the overflow-to-NULL warning) is the exact same
            // code path an override goes through.
            .or_else(|| {
                cfg.numeric_as_decimal
                    .clone()
                    .filter(|_| c.arbitrary_precision_decimal)
                    .filter(applies)
            })
            // Neither names a type: a column that declares its precision gets
            // that exact decimal, within the limits `declared_decimal_default`
            // documents.
            .or_else(|| declared_decimal_default(c, &dest_name, dest_kind, existing, &decimals))
            .unwrap_or_else(|| c.clickhouse_inner.clone());
        let ch_inner = if dest_kind == DestKind::ClickHouse {
            clickhouse_datetime_spelling(ch_inner)
        } else {
            ch_inner
        };
        let is_key = key_columns.contains(dest_name.as_str());
        // ClickHouse's ReplacingMergeTree also rejects a Nullable version
        // column outright (`Code: 169 BAD_TYPE_OF_FIELD`), same restriction
        // as ORDER BY/PRIMARY KEY above, just for a different column — the
        // watermark, when it's the effective engine's version column.
        // Matched against the *source* name (not `dest_name`): the DDL's
        // `ReplacingMergeTree(<watermark>)` clause already assumes the
        // watermark column's name is unchanged by `rename` (a pre-existing
        // characteristic of `ddl::create_table`, not something this touches).
        let is_watermark = cfg.watermark.as_deref() == Some(c.name.as_str());
        // Only ClickHouse's ReplacingMergeTree version column must be
        // non-nullable; gate on the destination so a BigQuery watermark column
        // isn't spuriously forced non-nullable (BigQuery has no such engine).
        let is_ch_version_column = is_watermark
            && cfg.effective_engine() == "ReplacingMergeTree"
            && dest_kind == DestKind::ClickHouse;
        let is_engine_column = engine_columns.iter().any(|e| e == &dest_name);
        // A CSV field can always be empty, so nothing is NOT NULL there: a
        // NULL key is written as an empty field, not left out (0.21.0).
        // An in-memory read takes none of the options that force one.
        let force_non_nullable = !matches!(dest_kind, DestKind::Csv | DestKind::Memory)
            && (is_key || is_ch_version_column || is_engine_column);
        // Date32/Timestamp columns are otherwise forced nullable regardless
        // of the source's own NOT NULL constraint: their decoders coerce
        // unrepresentable values (zero-dates, out-of-ch_range years) to NULL
        // unconditionally, and a NOT NULL Arrow field containing a coerced
        // NULL fails downstream with a schema-consistency error instead of
        // transferring cleanly — see `types::may_coerce_to_null`'s docs.
        // `force_non_nullable` still wins over this, and a value coerced to
        // NULL there meets `null_guard::NullGuard`: a key or version column's
        // row is left out (#49), and any other forced column is written with
        // the type's default (#53), each with a warning.
        // An arbitrary-precision decimal column overridden to "Decimal(P,
        // S)" gets its Arrow type promoted from Float64 to Decimal128(P,S)
        // so the decoder can decode it exactly (see decimal.rs). Gating on
        // the already-resolved `ch_inner` (rather than re-querying
        // `cfg.type_overrides`) means one code path whether or not this
        // column was overridden: with no override, `ch_inner` is just
        // `c.clickhouse_inner` ("Float64"), which never parses as
        // "Decimal(P,S)", so `arrow` falls through unchanged below.
        //
        // Safe even though `plan()` has no destination-type knowledge (the
        // same `type_overrides` map is reused verbatim for a BigQuery
        // destination's own type-name syntax, e.g. "NUMERIC" — see
        // sink/bigquery.rs::build_table): a BigQuery type name never
        // contains parens or digits, so it can never parse as
        // "Decimal(P,S)" and this branch is simply never taken for that case.
        let arrow = if let Some(name) = cfg.column_transform_types.get(&c.name) {
            // Bug report B6: `column_transforms` changes the SQL value but
            // not the resolved Arrow decode type, and `type_overrides` alone
            // only changes the DDL type string (not what this crate decodes
            // the wire bytes as) — so a transform that changes the actual
            // type (e.g. a bool cast to text) needs an explicit decode-type
            // override, which is what `column_transform_types` is for.
            // Takes priority over the decimal/timestamp special-casing below:
            // those exist for when the source's *own* type needs a decode
            // adjustment, not a transformed one.
            parse_column_transform_type(name).ok_or_else(|| {
                EtlError::config(format!(
                    "column_transform_types['{}'] = '{name}' is not a recognized decode type \
                     (expected one of Boolean, Int16, Int32, Int64, UInt32, Float32, Float64, \
                     Utf8, Binary, Date32 — for a datetime or decimal type change, use \
                     type_overrides instead, which already carries the timezone/precision info \
                     those need)",
                    c.name
                ))
            })?
        } else if c.arbitrary_precision_decimal {
            match resolve_decimal_promotion(&ch_inner, dest_kind, &dest_name)? {
                Some((p, s)) => DataType::Decimal128(p, s),
                None => c.arrow.clone(),
            }
        } else if matches!(c.arrow, DataType::Timestamp(_, _)) {
            // A datetime column's tz-awareness follows its (possibly
            // overridden) destination type — this is the per-column opt-out
            // that lets `type_overrides={col: "DATETIME"}` render a
            // (UTC-by-default) MySQL datetime as a naive BigQuery DATETIME, and
            // the reverse. With no override, `ch_inner` is the source's own
            // default mapping string, so this reproduces the source tz exactly
            // (no behavior change). A non-datetime override (e.g. "String")
            // returns `None` and leaves the Arrow timestamp untouched, matching
            // the pre-existing DDL-only-relabel behavior for such overrides.
            match datetime_override_tz(&ch_inner) {
                Some(tz) => DataType::Timestamp(TimeUnit::Microsecond, tz),
                None => c.arrow.clone(),
            }
        } else {
            c.arrow.clone()
        };
        let nullable = if force_non_nullable {
            false
        } else if dest_kind == DestKind::Csv {
            true
        } else {
            // A watermark column can legitimately be NULL in source rows, but a
            // `WHERE watermark > x` predicate makes MySQL's prepared-statement
            // metadata falsely report it NOT NULL — so for any destination that
            // doesn't require a non-nullable version column (i.e. not the
            // ClickHouse RMT case above), force the watermark nullable. Without
            // this, a null watermark value fails the Arrow schema-consistency
            // check ("declared non-nullable but contains null values").
            c.nullable
                || (source_may_coerce_to_null && may_coerce_to_null(&arrow))
                || (is_watermark && dest_kind != DestKind::ClickHouse)
        };
        dest_columns.push(ColumnType {
            name: dest_name,
            type_id: c.type_id,
            nullable,
            arrow,
            clickhouse_inner: ch_inner,
            arbitrary_precision_decimal: c.arbitrary_precision_decimal,
            declared_decimal: c.declared_decimal,
        });
    }
    ensure_key_columns(source, cfg, dest_kind, &dest_columns)?;

    Ok(SelectPlan {
        source_columns,
        source_select_exprs,
        dest_columns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;
    use std::collections::HashMap;

    fn c(name: &str) -> ColumnType {
        ColumnType {
            name: name.into(),
            type_id: 23,
            nullable: true,
            arrow: DataType::Int32,
            clickhouse_inner: "Int32".into(),
            arbitrary_precision_decimal: false,
            declared_decimal: None,
        }
    }

    fn typed_col(name: &str, arrow: DataType, nullable: bool) -> ColumnType {
        ColumnType {
            name: name.into(),
            type_id: 0,
            nullable,
            arrow,
            clickhouse_inner: "irrelevant".into(),
            arbitrary_precision_decimal: false,
            declared_decimal: None,
        }
    }

    /// A source column shaped like a real Postgres/MySQL/BigQuery
    /// arbitrary-precision NUMERIC/DECIMAL column: defaults to Float64 with
    /// `arbitrary_precision_decimal: true`, same as any of the three
    /// sources' own schema resolution would produce.
    fn decimal_col(name: &str) -> ColumnType {
        ColumnType {
            name: name.into(),
            type_id: 0,
            nullable: true,
            arrow: DataType::Float64,
            clickhouse_inner: "Float64".into(),
            arbitrary_precision_decimal: true,
            declared_decimal: None,
        }
    }

    fn cfg() -> TransferConfig {
        TransferConfig {
            source_archive_ignored: false,
            source_table: Some("t".into()),
            source_query: None,
            dest_table: "t".into(),
            mode: crate::config::SyncMode::Full,
            watermark: None,
            watermark_source_expr: None,
            lookback_seconds: 0,
            lookback_ids: 0,
            parallelism_derived: false,
            key: vec![],
            create_if_missing: true,
            engine: None,
            order_by: vec![],
            partition_by: None,
            primary_key: vec![],
            merge_prune_partition_by: None,
            merge_prune_key_range: true,
            merge_prune_key_list_max: 0,
            delete_stale_in_window: false,
            allow_full_refresh_shrink: false,
            parallelism: 1,
            batch_rows: 1,
            batch_bytes: 0,
            insert_bytes: 0,
            max_memory_bytes: 0,
            max_memory_fraction: 0.0,
            partition_column: None,
            partition_source_expr: None,
            read_max_rows_per_sec: None,
            read_idle_timeout_secs: 0,
            chunk_rows: None,
            retry_max_attempts: 1,
            fail_on_warnings: Vec::new(),
            probe_max_cost: crate::source::DEFAULT_PROBE_MAX_COST,
            read_window_rows: None,
            window_target_secs: None,
            windowed: false,
            window_bounds: None,
            column_transforms: HashMap::new(),
            column_transform_types: HashMap::new(),
            evolve_schema: false,
            state_table_name: "_quickhouse_state".into(),
            staging_suffix: "_quickhouse_tmp".into(),
            application_name: "quickhouse".into(),
            state_key: None,
            seed_watermark: crate::config::WatermarkSeed::None,
            advance_watermark: true,
            type_overrides: HashMap::new(),
            rename: HashMap::new(),
            include: vec![],
            exclude: vec![],
            not_null: vec![],
            tinyint1_as_bool: true,
            numeric_as_decimal: None,
            keyset_not_null: false,
        }
    }

    #[test]
    fn exclude_and_rename_apply() {
        let src = vec![c("id"), c("display_name"), c("amount")];
        let mut cfg = cfg();
        cfg.exclude = vec!["display_name".into()];
        cfg.rename = HashMap::from([("amount".to_string(), "amt".to_string())]);
        cfg.type_overrides = HashMap::from([("amt".to_string(), "Decimal(18, 2)".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.source_columns, vec!["id", "amount"]);
        assert_eq!(p.dest_columns[1].name, "amt");
        assert_eq!(p.dest_columns[1].clickhouse_inner, "Decimal(18, 2)");
    }

    #[test]
    fn unknown_include_errors() {
        let src = vec![c("id")];
        let mut cfg = cfg();
        cfg.include = vec!["nope".into()];
        assert!(plan(&src, &cfg, DestKind::ClickHouse).is_err());
    }

    /// With `source_query` (no base table), every column resolves as
    /// nullable — but a `key` column must never end up `Nullable(...)` in the
    /// generated DDL, since ClickHouse rejects nullable sort keys outright.
    #[test]
    fn key_column_forced_non_nullable() {
        let src = vec![c("id"), c("name")]; // c() always resolves nullable: true
        let mut cfg = cfg();
        cfg.key = vec!["id".into()];
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[0].nullable,
            "key column must not be nullable"
        );
        assert!(
            p.dest_columns[1].nullable,
            "non-key column keeps its resolved nullability"
        );
    }

    /// Regression test (bug report B5): a column used only in `partition_by`'s
    /// expression (e.g. `toYYYYMM(create_date)`) isn't a key/order_by/primary_key
    /// column, so it wasn't covered by the forced-non-nullable rule above — if
    /// the source reports it nullable (every BigQuery column not explicitly
    /// `REQUIRED`), the generated `Nullable(...)` partition key is then
    /// rejected by ClickHouse. `not_null` is the explicit opt-in fix.
    #[test]
    fn not_null_forces_a_partition_only_column_non_nullable() {
        let src = vec![c("id"), c("create_date")]; // c() always resolves nullable: true
        let mut cfg = cfg();
        cfg.not_null = vec!["create_date".into()];
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            p.dest_columns[0].nullable,
            "column not listed in not_null keeps its resolved nullability"
        );
        assert!(
            !p.dest_columns[1].nullable,
            "not_null column must not be nullable even though it's in no key/order_by/primary_key"
        );
    }

    /// Regression test for bug report 06: a NOT NULL MySQL DATE/DATETIME
    /// column resolves as `nullable: false` from the source's own
    /// constraint, but decode_mysql.rs coerces legacy zero-dates and
    /// out-of-ch_range years to NULL unconditionally — an Arrow field
    /// declared non-nullable that then receives a coerced NULL fails
    /// downstream with a schema-consistency error. Date32/Timestamp columns
    /// must be forced nullable regardless of the resolved source
    /// nullability, so that coercion (already tested at the decoder level in
    /// decode_mysql.rs/decode.rs/decode_bigquery.rs) can't produce an
    /// inconsistent batch.
    #[test]
    fn not_null_date_and_timestamp_columns_forced_nullable() {
        let src = vec![
            typed_col("id", DataType::Int64, false),
            typed_col("created_date", DataType::Date32, false), // NOT NULL in the source
            typed_col(
                "updated_at",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                false, // NOT NULL in the source
            ),
            typed_col("name", DataType::Utf8, false), // NOT NULL, but not a coercible type
        ];
        let p = plan(&src, &cfg(), DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[0].nullable,
            "plain NOT NULL Int64 column is untouched"
        );
        assert!(
            p.dest_columns[1].nullable,
            "NOT NULL DATE column must be forced nullable (zero-date coercion target)"
        );
        assert!(
            p.dest_columns[2].nullable,
            "NOT NULL DATETIME/TIMESTAMP column must be forced nullable (out-of-range coercion target)"
        );
        assert!(
            !p.dest_columns[3].nullable,
            "NOT NULL text column has no coercion path, so stays non-nullable"
        );
    }

    /// The `key` (or order_by/primary_key) non-nullable rule wins over the
    /// date/timestamp forced-nullable rule — ClickHouse rejects a nullable
    /// sort key outright, a harder constraint than the coercion concern.
    #[test]
    fn key_column_wins_over_date_forced_nullable() {
        let src = vec![typed_col("event_date", DataType::Date32, false)];
        let mut cfg = cfg();
        cfg.key = vec!["event_date".into()];
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[0].nullable,
            "key column must stay non-nullable even for a date type"
        );
    }

    /// Regression test: forcing the watermark column nullable (as a
    /// Date/Timestamp type normally would be) broke incremental syncs
    /// outright when the effective engine is `ReplacingMergeTree` — its
    /// version column must not be `Nullable(...)` either
    /// (`Code: 169 BAD_TYPE_OF_FIELD`), the same class of constraint as a
    /// sort key, just for a different column. Caught by the existing
    /// integration test suite (`test_incremental_appends_and_is_idempotent`)
    /// failing against a live ClickHouse before this was added.
    #[test]
    fn watermark_column_forced_non_nullable_when_replacing_merge_tree() {
        let src = vec![
            typed_col("id", DataType::Int64, false),
            typed_col(
                "write_date",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                false,
            ),
        ];
        let mut cfg = cfg();
        cfg.mode = crate::config::SyncMode::Incremental;
        cfg.watermark = Some("write_date".into());
        // engine left None -> effective_engine() defaults to ReplacingMergeTree for Incremental.
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[1].nullable,
            "watermark column used as the ReplacingMergeTree version column must stay non-nullable"
        );
    }

    /// The same watermark column is NOT forced non-nullable when the
    /// effective engine isn't ReplacingMergeTree (e.g. an explicit
    /// `engine="MergeTree"` override) — nothing structurally requires it
    /// there, so the ordinary coercion-target nullable rule still applies.
    #[test]
    fn watermark_column_not_forced_when_engine_is_not_replacing_merge_tree() {
        let src = vec![typed_col(
            "write_date",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            false,
        )];
        let mut cfg = cfg();
        cfg.mode = crate::config::SyncMode::Incremental;
        cfg.watermark = Some("write_date".into());
        cfg.engine = Some("MergeTree".into());
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            p.dest_columns[0].nullable,
            "no ReplacingMergeTree version-column constraint applies here"
        );
    }

    /// order_by/primary_key are matched against the *destination* (post-rename)
    /// name, since that's what actually ends up in the DDL's ORDER BY/PRIMARY KEY.
    #[test]
    fn order_by_and_primary_key_matched_after_rename() {
        let src = vec![c("id"), c("amount")];
        let mut cfg = cfg();
        cfg.rename = HashMap::from([("id".to_string(), "pk".to_string())]);
        cfg.order_by = vec!["pk".into()];
        cfg.primary_key = vec!["pk".into()];
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].name, "pk");
        assert!(!p.dest_columns[0].nullable);
    }

    /// Bug #6 fix: a `type_overrides` "Decimal(P, S)" entry on an
    /// arbitrary-precision decimal column must promote the Arrow type from
    /// Float64 to Decimal128(P, S), so the decoder can decode it exactly
    /// instead of through the previously-lossy Float64 round-trip.
    #[test]
    fn decimal_override_promotes_arrow_type_to_decimal128() {
        let src = vec![decimal_col("amount")];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("amount".to_string(), "Decimal(30, 10)".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(30, 10));
        // A Decimal128 column may be coerced to NULL on overflow, so it must
        // be forced nullable regardless of the source's own nullability.
        assert!(p.dest_columns[0].nullable);
    }

    /// Without an override, a decimal that declares no precision (an
    /// unconstrained PostgreSQL `numeric`) keeps its default Float64 mapping:
    /// there is no exact type to choose for it.
    #[test]
    fn decimal_column_stays_float64_without_override() {
        let src = vec![decimal_col("amount")];
        let p = plan(&src, &cfg(), DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
    }

    fn declared_col(name: &str, p: u8, s: i8) -> ColumnType {
        ColumnType {
            declared_decimal: Some((p, s)),
            ..decimal_col(name)
        }
    }

    /// A column that declares `numeric(P, S)` / `DECIMAL(P, S)` defaults to
    /// that exact decimal on a table created fresh.
    #[test]
    fn declared_decimal_defaults_to_its_exact_type() {
        let src = vec![declared_col("amount", 15, 2), decimal_col("unconstrained")];
        let p = plan(&src, &cfg(), DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(15, 2));
        assert_eq!(p.dest_columns[0].clickhouse_inner, "Decimal(15, 2)");
        assert_eq!(p.dest_columns[1].arrow, DataType::Float64);
    }

    /// The default never changes the type of a column the destination already
    /// has, so a table created under the Float64 default keeps working.
    #[test]
    fn declared_decimal_leaves_an_existing_float_column_alone() {
        let src = vec![
            declared_col("amount", 15, 2),
            declared_col("tax", 15, 2),
            declared_col("fee", 15, 2),
        ];
        let existing = ExistingColumns::Known(HashMap::from([
            ("amount".to_string(), "Nullable(Float64)".to_string()),
            ("tax".to_string(), "Nullable(Decimal(15, 2))".to_string()),
        ]));
        let p = plan_for_destination(&src, &cfg(), DestKind::ClickHouse, true, &existing).unwrap();
        // Already floats: stays a float.
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
        // Already a decimal: decodes exactly.
        assert_eq!(p.dest_columns[1].arrow, DataType::Decimal128(15, 2));
        // Not in the table yet (schema evolution adds it): created as a decimal.
        assert_eq!(p.dest_columns[2].arrow, DataType::Decimal128(15, 2));
    }

    #[test]
    fn declared_decimal_is_held_back_when_existing_types_are_unknown() {
        let src = vec![declared_col("amount", 15, 2)];
        let p = plan_for_destination(
            &src,
            &cfg(),
            DestKind::ClickHouse,
            true,
            &ExistingColumns::Unknown,
        )
        .unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
    }

    /// A CSV destination (0.21.0): every field can be empty, so no column is
    /// NOT NULL, whatever the source or a `key` says, and a folder's existing
    /// columns never hold back a declared decimal (it keeps no types).
    #[test]
    fn a_csv_destination_makes_no_column_not_null_and_ignores_existing_types() {
        let src = vec![
            typed_col("id", DataType::Int64, false),
            typed_col("updated_at", ts(None), false),
            declared_col("amount", 15, 2),
        ];
        let mut c = cfg();
        c.key = vec!["id".into()];
        c.watermark = Some("updated_at".into());
        let p =
            plan_for_destination(&src, &c, DestKind::Csv, true, &ExistingColumns::Unknown).unwrap();
        assert!(p.dest_columns.iter().all(|d| d.nullable));
        assert_eq!(p.dest_columns[2].arrow, DataType::Decimal128(15, 2));
        let floats = ExistingColumns::Known(HashMap::from([(
            "amount".to_string(),
            "Float64".to_string(),
        )]));
        let p = plan_for_destination(&src, &c, DestKind::Csv, true, &floats).unwrap();
        assert_eq!(p.dest_columns[2].arrow, DataType::Decimal128(15, 2));
        assert_eq!(
            existing_decimals(&src, &c, DestKind::Csv, &floats),
            ExistingDecimals::None
        );
        // The same plan on ClickHouse forces the key NOT NULL.
        let ch = plan(&src, &c, DestKind::ClickHouse).unwrap();
        assert!(!ch.dest_columns[0].nullable);
    }

    /// Issue #57: on BigQuery, a decimal override (`type_overrides` or
    /// `numeric_as_decimal`) for a column the table already has as `FLOAT`
    /// is planned as that `FLOAT`. A decimal goes through Storage Write as a
    /// proto string, which a FLOAT column refuses; planned as a float, the
    /// values convert before the write, on both write methods.
    #[test]
    fn a_decimal_override_follows_an_existing_bigquery_float_column() {
        let src = vec![
            declared_col("amount", 12, 2),
            decimal_col("ratio"),
            decimal_col("price"),
            decimal_col("label"),
        ];
        let mut c = cfg();
        c.type_overrides = HashMap::from([
            ("amount".to_string(), "NUMERIC".to_string()),
            ("price".to_string(), "NUMERIC".to_string()),
            ("label".to_string(), "NUMERIC".to_string()),
        ]);
        c.numeric_as_decimal = Some("Decimal(38, 9)".into());
        let existing = ExistingColumns::Known(HashMap::from([
            ("amount".to_string(), "FLOAT".to_string()),
            // Case-insensitively, as BigQuery matches columns.
            ("RATIO".to_string(), "FLOAT".to_string()),
            ("price".to_string(), "NUMERIC".to_string()),
            ("label".to_string(), "STRING".to_string()),
        ]));
        let p = plan_for_destination(&src, &c, DestKind::BigQuery, true, &existing).unwrap();
        let arrow = |i: usize| p.dest_columns[i].arrow.clone();
        // FLOAT: what the column takes, with or without the override.
        assert_eq!(arrow(0), DataType::Float64);
        assert_eq!(arrow(1), DataType::Float64);
        // NUMERIC takes the decimal, and STRING its text: both kept.
        assert_eq!(arrow(2), DataType::Decimal128(38, 9));
        assert_eq!(arrow(3), DataType::Decimal128(38, 9));

        // A table created fresh, or one whose types couldn't be read, gets
        // what the override asks for, as before.
        for none in [ExistingColumns::NoTable, ExistingColumns::Unknown] {
            let p = plan_for_destination(&src, &c, DestKind::BigQuery, true, &none).unwrap();
            assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(38, 9));
            assert_eq!(p.dest_columns[1].arrow, DataType::Decimal128(38, 9));
        }
        // ClickHouse converts a decimal into a Float64 column itself: the
        // override's plan is kept there.
        let ch = ExistingColumns::Known(HashMap::from([(
            "ratio".to_string(),
            "Float64".to_string(),
        )]));
        let p = plan_for_destination(&src[1..2], &c, DestKind::ClickHouse, true, &ch).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(38, 9));
    }

    #[test]
    fn only_a_bigquery_decimal_override_needs_the_existing_columns() {
        let src = vec![decimal_col("amount")];
        let mut c = cfg();
        assert!(!overrides_need_existing_columns(
            &src,
            &c,
            DestKind::BigQuery
        ));
        c.numeric_as_decimal = Some("Decimal(38, 9)".into());
        assert!(overrides_need_existing_columns(
            &src,
            &c,
            DestKind::BigQuery
        ));
        assert!(!overrides_need_existing_columns(
            &src,
            &c,
            DestKind::ClickHouse
        ));
        let ints = vec![typed_col("id", DataType::Int64, false)];
        assert!(!overrides_need_existing_columns(
            &ints,
            &c,
            DestKind::BigQuery
        ));
        c.numeric_as_decimal = None;
        c.type_overrides = HashMap::from([("amount".to_string(), "NUMERIC".to_string())]);
        assert!(overrides_need_existing_columns(
            &src,
            &c,
            DestKind::BigQuery
        ));
    }

    /// BigQuery `NUMERIC` holds at most 9 fractional and 29 integer digits.
    #[test]
    fn declared_decimal_on_bigquery_only_where_numeric_holds_it() {
        let src = vec![
            declared_col("price", 15, 2),
            declared_col("rate", 20, 10),
            declared_col("huge", 38, 2),
        ];
        let p = plan(&src, &cfg(), DestKind::BigQuery).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(15, 2));
        assert_eq!(p.dest_columns[1].arrow, DataType::Float64);
        assert_eq!(p.dest_columns[2].arrow, DataType::Float64);
        // Existing BigQuery columns match case-insensitively, as BigQuery does.
        let existing =
            ExistingColumns::Known(HashMap::from([("PRICE".to_string(), "FLOAT".to_string())]));
        let p =
            plan_for_destination(&src[..1], &cfg(), DestKind::BigQuery, true, &existing).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
    }

    /// Issue #5: on a table created under the `Float64` default, a column
    /// schema evolution adds follows its siblings instead of landing as the
    /// only decimal in the table.
    #[test]
    fn a_new_declared_decimal_column_follows_the_existing_table() {
        let src = vec![declared_col("a", 15, 2), declared_col("b", 15, 2)];
        let known = |a: &str| {
            ExistingColumns::Known(HashMap::from([
                ("id".to_string(), "Int64".to_string()),
                ("a".to_string(), a.to_string()),
            ]))
        };
        let plan_b = |existing: &ExistingColumns, cfg: &TransferConfig| {
            let p = plan_for_destination(&src, cfg, DestKind::ClickHouse, true, existing).unwrap();
            (
                p.dest_columns[1].arrow.clone(),
                p.dest_columns[1].clickhouse_inner.clone(),
            )
        };

        // Floats next to it: the new column is a float too.
        let floats = known("Nullable(Float64)");
        assert_eq!(
            plan_b(&floats, &cfg()),
            (DataType::Float64, "Float64".to_string())
        );
        // Decimals next to it: exact, as before.
        let decimals = known("Nullable(Decimal(15, 2))");
        assert_eq!(
            plan_b(&decimals, &cfg()),
            (DataType::Decimal128(15, 2), "Decimal(15, 2)".to_string())
        );
        // A new table: both exact, as in 0.20.1.
        let fresh = plan(&src, &cfg(), DestKind::ClickHouse).unwrap();
        assert_eq!(fresh.dest_columns[0].arrow, DataType::Decimal128(15, 2));
        assert_eq!(fresh.dest_columns[1].arrow, DataType::Decimal128(15, 2));

        // A per-column override wins in every case.
        let mut overridden = cfg();
        overridden
            .type_overrides
            .insert("b".to_string(), "Decimal(18, 4)".to_string());
        for existing in [&floats, &decimals, &ExistingColumns::NoTable] {
            assert_eq!(
                plan_b(existing, &overridden),
                (DataType::Decimal128(18, 4), "Decimal(18, 4)".to_string())
            );
        }
    }

    /// Issue #43: an API source's declared `NUMERIC` decodes as
    /// `Decimal128(38, 9)` and was created on ClickHouse as `Float64`. It is
    /// now created as the exact `Decimal(38, 9)`, except in a table whose
    /// column is already a float, which keeps receiving floats.
    #[test]
    fn an_api_numeric_is_created_exact_on_clickhouse_unless_the_column_is_a_float() {
        let src = crate::decode_api::resolve_api_columns(&[crate::config::ApiColumn {
            name: "amount".into(),
            bq_type: "NUMERIC".into(),
            path: None,
        }])
        .unwrap();
        let fresh = plan(&src, &cfg(), DestKind::ClickHouse).unwrap();
        assert_eq!(fresh.dest_columns[0].clickhouse_inner, "Decimal(38, 9)");
        assert_eq!(fresh.dest_columns[0].arrow, DataType::Decimal128(38, 9));

        let floats = ExistingColumns::Known(HashMap::from([(
            "amount".to_string(),
            "Nullable(Float64)".to_string(),
        )]));
        let kept = plan_for_destination(&src, &cfg(), DestKind::ClickHouse, true, &floats).unwrap();
        assert_eq!(kept.dest_columns[0].clickhouse_inner, "Float64");
        // Decoded exactly as before; ClickHouse converts it on insert.
        assert_eq!(kept.dest_columns[0].arrow, DataType::Decimal128(38, 9));
        assert_eq!(
            existing_decimals(&src, &cfg(), DestKind::ClickHouse, &floats),
            ExistingDecimals::Float
        );
    }

    #[test]
    fn existing_decimals_ignores_overridden_and_unfit_columns() {
        let src = vec![
            declared_col("a", 15, 2),
            declared_col("b", 15, 2),
            declared_col("rate", 20, 10),
            decimal_col("unconstrained"),
        ];
        let existing = ExistingColumns::Known(HashMap::from([
            ("a".to_string(), "FLOAT".to_string()),
            ("b".to_string(), "NUMERIC".to_string()),
            ("rate".to_string(), "FLOAT".to_string()),
            ("unconstrained".to_string(), "FLOAT".to_string()),
        ]));
        assert_eq!(
            existing_decimals(&src, &cfg(), DestKind::BigQuery, &existing),
            ExistingDecimals::Mixed {
                decimal: vec!["b".to_string()],
                float: vec!["a".to_string()],
            }
        );
        // `b` was typed on purpose, so it doesn't make the table mixed; and
        // `rate` is FLOAT on a fresh BigQuery table too (scale 10 > 9).
        let mut cfg = cfg();
        cfg.type_overrides
            .insert("b".to_string(), "Decimal(15, 2)".to_string());
        assert_eq!(
            existing_decimals(&src, &cfg, DestKind::BigQuery, &existing),
            ExistingDecimals::Float
        );
        assert_eq!(
            existing_decimals(&src, &cfg, DestKind::BigQuery, &ExistingColumns::NoTable),
            ExistingDecimals::None
        );
    }

    /// `numeric_as_decimal="Float64"` restores the historical mapping.
    #[test]
    fn numeric_as_decimal_float64_opts_out_of_the_declared_default() {
        let src = vec![declared_col("amount", 15, 2)];
        let mut cfg = cfg();
        cfg.numeric_as_decimal = Some("Float64".to_string());
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
        assert_eq!(p.dest_columns[0].clickhouse_inner, "Float64");
    }

    /// `numeric_as_decimal` is the blanket form of the per-column
    /// `type_overrides={col: "Decimal(P,S)"}` promotion: the point is that a
    /// caller shouldn't have to remember one entry per numeric column, because
    /// forgetting one is silent float-precision loss (confirmed in production:
    /// 2,457 of 179,478 sampled rows of one Odoo `numeric` column already carry
    /// `32.89999999999999`-style noise).
    #[test]
    fn numeric_as_decimal_promotes_every_arbitrary_precision_column() {
        let src = vec![
            decimal_col("quantity"),
            decimal_col("price_total"),
            typed_col("id", DataType::Int64, false),
            typed_col("ratio", DataType::Float64, true),
        ];
        let mut cfg = cfg();
        cfg.numeric_as_decimal = Some("Decimal(38, 9)".to_string());
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        // Both decimal-sourced columns decode exactly now, with no per-column
        // configuration at all.
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(38, 9));
        assert_eq!(p.dest_columns[0].clickhouse_inner, "Decimal(38, 9)");
        assert_eq!(p.dest_columns[1].arrow, DataType::Decimal128(38, 9));
        // Columns that were never arbitrary-precision decimals are untouched —
        // including a genuine Float64, which must not be swept up by a setting
        // aimed at exact-decimal source types.
        assert_eq!(p.dest_columns[2].arrow, DataType::Int64);
        assert_eq!(p.dest_columns[3].arrow, DataType::Float64);
        assert!(
            !p.dest_columns[3].clickhouse_inner.starts_with("Decimal"),
            "a real float must keep its own destination type: {}",
            p.dest_columns[3].clickhouse_inner
        );
    }

    #[test]
    fn per_column_type_override_still_wins_over_numeric_as_decimal() {
        // The blanket default is a floor, not a ceiling: a column that needs a
        // different scale (or to stay a float, or to land as a String) must
        // still be settable individually.
        let src = vec![decimal_col("quantity"), decimal_col("unit_cost")];
        let mut cfg = cfg();
        cfg.numeric_as_decimal = Some("Decimal(38, 9)".to_string());
        cfg.type_overrides = HashMap::from([("unit_cost".to_string(), "String".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(38, 9));
        // Explicitly overridden: no promotion, DDL string honored as given.
        assert_eq!(p.dest_columns[1].clickhouse_inner, "String");
        assert_eq!(p.dest_columns[1].arrow, DataType::Float64);
    }

    #[test]
    fn numeric_as_decimal_rejects_an_unusable_precision() {
        // Same validation an explicit override gets — a bad P/S must fail at
        // plan() time rather than silently falling back to the lossy mapping
        // the caller is trying to get away from.
        let src = vec![decimal_col("quantity")];
        let mut cfg = cfg();
        cfg.numeric_as_decimal = Some("Decimal(50, 9)".to_string());
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Decimal128"), "{err}");
    }

    /// Regression guard: a genuine Float64 column (arbitrary_precision_decimal:
    /// false) must NEVER be reinterpreted as Decimal128, even if its
    /// type_overrides string happens to parse as "Decimal(P,S)" syntax.
    #[test]
    fn genuine_float_column_is_never_reinterpreted_as_decimal() {
        let src = vec![typed_col("ratio", DataType::Float64, true)];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("ratio".to_string(), "Decimal(10, 2)".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
        // The DDL override string itself is still honored (it just doesn't
        // change the Arrow decode path for a non-decimal-sourced column).
        assert_eq!(p.dest_columns[0].clickhouse_inner, "Decimal(10, 2)");
    }

    /// A `Decimal(P, S)` override with `P > 38` is a hard config error at
    /// plan() time — not a silent fallback to the lossy Float64 mapping,
    /// which would defeat the fix for exactly the inputs it exists to
    /// protect while the user believes precision is now handled. Decimal256
    /// (P 39-76) is a documented, not-yet-implemented follow-up.
    #[test]
    fn decimal_override_precision_above_38_is_a_config_error() {
        let src = vec![decimal_col("amount")];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("amount".to_string(), "Decimal(50, 10)".to_string())]);
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("amount"), "must name the column: {err}");
        assert!(
            err.contains("Decimal256"),
            "must mention the Decimal256 follow-up: {err}"
        );
    }

    fn ts(tz: Option<&str>) -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, tz.map(Arc::from))
    }

    /// The classifier that drives the per-column datetime opt-out: BigQuery and
    /// ClickHouse type names, tz-aware vs naive, and non-datetime strings.
    #[test]
    fn datetime_override_tz_classifies_type_names() {
        // tz-aware
        assert_eq!(
            datetime_override_tz("TIMESTAMP"),
            Some(Some(Arc::from("UTC")))
        );
        assert_eq!(
            datetime_override_tz("timestamp"),
            Some(Some(Arc::from("UTC")))
        );
        assert_eq!(
            datetime_override_tz("DateTime64(6, 'UTC')"),
            Some(Some(Arc::from("UTC")))
        );
        assert_eq!(
            datetime_override_tz("DateTime('Asia/Jakarta')"),
            Some(Some(Arc::from("Asia/Jakarta")))
        );
        // naive
        assert_eq!(datetime_override_tz("DATETIME"), Some(None));
        assert_eq!(datetime_override_tz("DateTime64(6)"), Some(None));
        assert_eq!(datetime_override_tz("DateTime"), Some(None));
        // not a datetime type at all -> leave the Arrow type alone
        assert_eq!(datetime_override_tz("String"), None);
        assert_eq!(datetime_override_tz("Int64"), None);
        assert_eq!(datetime_override_tz("Decimal(18, 2)"), None);
    }

    /// A `type_overrides={col: "DATETIME"}` on a (UTC-by-default) MySQL-style
    /// timestamp column flips its Arrow tz to naive — the per-column opt-out
    /// that makes it land as a BigQuery DATETIME. This drives the Storage Write
    /// proto encoding, not just the DDL string, so it's the only thing that
    /// actually works (a DDL-only relabel would leave a mismatched payload).
    #[test]
    fn datetime_override_flips_utc_timestamp_to_naive() {
        let src = vec![typed_col("event_at", ts(Some("UTC")), true)];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("event_at".to_string(), "DATETIME".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(
            p.dest_columns[0].arrow,
            ts(None),
            "override must flip tz-aware -> naive"
        );
        // Issue #10: spelled as the microsecond type it stands for, not
        // ClickHouse's second-precision `DATETIME` alias...
        assert_eq!(p.dest_columns[0].clickhouse_inner, "DateTime64(6)");
        // ...while BigQuery keeps its own name.
        let p = plan(&src, &cfg, DestKind::BigQuery).unwrap();
        assert_eq!(p.dest_columns[0].clickhouse_inner, "DATETIME");
    }

    /// Issue #11: an explicit engine's version and is_deleted columns are
    /// created non-nullable, as its sort key is; BigQuery has no engine.
    #[test]
    fn engine_parameter_columns_are_forced_non_nullable_on_clickhouse() {
        let src = vec![
            typed_col("id", DataType::Int64, true),
            typed_col("write_date", ts(None), true),
            typed_col("is_deleted", DataType::UInt8, true),
            typed_col("other", DataType::Int64, true),
        ];
        let mut cfg = cfg();
        cfg.engine = Some("ReplacingMergeTree(`write_date`, is_deleted)".into());
        let nullable = |p: &SelectPlan| {
            p.dest_columns
                .iter()
                .map(|c| (c.name.clone(), c.nullable))
                .collect::<HashMap<_, _>>()
        };
        let ch = nullable(&plan(&src, &cfg, DestKind::ClickHouse).unwrap());
        assert!(!ch["write_date"] && !ch["is_deleted"]);
        assert!(ch["other"]);
        let bq = nullable(&plan(&src, &cfg, DestKind::BigQuery).unwrap());
        assert!(bq["is_deleted"]);
    }

    #[test]
    fn portable_datetime_names_keep_microseconds_on_clickhouse() {
        for (given, want) in [
            ("DATETIME", "DateTime64(6)"),
            ("datetime", "DateTime64(6)"),
            ("TIMESTAMP", "DateTime64(6, 'UTC')"),
            // ClickHouse's own names mean what they say, seconds included.
            ("DateTime", "DateTime"),
            ("DateTime64(3)", "DateTime64(3)"),
            ("DateTime('Asia/Jakarta')", "DateTime('Asia/Jakarta')"),
            ("String", "String"),
        ] {
            assert_eq!(
                clickhouse_datetime_spelling(given.to_string()),
                want,
                "{given}"
            );
        }
    }

    /// The reverse: an override to `TIMESTAMP` promotes a naive timestamp
    /// column to tz-aware UTC (BigQuery TIMESTAMP).
    #[test]
    fn datetime_override_promotes_naive_timestamp_to_utc() {
        let src = vec![typed_col("event_at", ts(None), true)];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("event_at".to_string(), "TIMESTAMP".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(
            p.dest_columns[0].arrow,
            ts(Some("UTC")),
            "override must flip naive -> tz-aware UTC"
        );
    }

    /// With no override, a timestamp column keeps its source tz exactly — the
    /// classifier reproduces the default from the source's own `clickhouse_inner`
    /// mapping string, so this is a no-op for existing behavior.
    #[test]
    fn timestamp_without_override_keeps_source_tz() {
        let mut utc_col = typed_col("a", ts(Some("UTC")), true);
        utc_col.clickhouse_inner = "DateTime64(6, 'UTC')".into();
        let mut naive_col = typed_col("b", ts(None), true);
        naive_col.clickhouse_inner = "DateTime64(6)".into();
        let p = plan(&[utc_col, naive_col], &cfg(), DestKind::ClickHouse).unwrap();
        assert_eq!(
            p.dest_columns[0].arrow,
            ts(Some("UTC")),
            "UTC source stays UTC"
        );
        assert_eq!(
            p.dest_columns[1].arrow,
            ts(None),
            "naive source stays naive"
        );
    }

    /// A non-datetime override (e.g. storing a timestamp as text) leaves the
    /// Arrow timestamp untouched — preserving the pre-existing DDL-only-relabel
    /// behavior for such overrides (ClickHouse coerces at insert time).
    #[test]
    fn non_datetime_override_leaves_timestamp_arrow_untouched() {
        let src = vec![typed_col("event_at", ts(Some("UTC")), true)];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("event_at".to_string(), "String".to_string())]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(
            p.dest_columns[0].arrow,
            ts(Some("UTC")),
            "arrow type unchanged by a non-datetime override"
        );
        assert_eq!(
            p.dest_columns[0].clickhouse_inner, "String",
            "DDL string still honored"
        );
    }

    #[test]
    fn column_transforms_fill_select_exprs_by_source_name() {
        let src = vec![c("id"), c("partner_id")];
        let mut cfg = cfg();
        cfg.column_transforms = HashMap::from([(
            "partner_id".to_string(),
            "CAST(partner_id AS TEXT)".to_string(),
        )]);
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(
            p.source_select_exprs[0], None,
            "untransformed column reads bare"
        );
        assert_eq!(
            p.source_select_exprs[1].as_deref(),
            Some("CAST(partner_id AS TEXT)")
        );
        // The transform changes the VALUE, not the resolved column type.
        assert_eq!(p.dest_columns[1].arrow, DataType::Int32);
    }

    /// Regression test (bug report B6): `column_transforms` casting a bool
    /// column to text left `dest_columns[i].arrow` as `Boolean` — decode.rs
    /// then reads the wire bytes (now text, e.g. "true"/"false") as if they
    /// were still bool's binary format, and `type_overrides` alone can't fix
    /// this (it only changes the declared destination type string, not the
    /// decode type). `column_transform_types` is the explicit fix.
    #[test]
    fn column_transform_types_overrides_the_decode_arrow_type() {
        let src = vec![typed_col("active", DataType::Boolean, true)];
        let mut cfg = cfg();
        cfg.column_transforms =
            HashMap::from([("active".to_string(), "CAST(active AS TEXT)".to_string())]);
        cfg.column_transform_types = HashMap::from([("active".to_string(), "Utf8".to_string())]);
        let p = plan(&src, &cfg, DestKind::BigQuery).unwrap();
        assert_eq!(
            p.dest_columns[0].arrow,
            DataType::Utf8,
            "decode type must follow the transform, not the source's own bool type"
        );
    }

    #[test]
    fn column_transform_types_without_a_matching_transform_errors() {
        let src = vec![typed_col("active", DataType::Boolean, true)];
        let mut cfg = cfg();
        cfg.column_transform_types = HashMap::from([("active".to_string(), "Utf8".to_string())]);
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("column_transform_types"), "{err}");
        assert!(err.contains("column_transforms"), "{err}");
    }

    #[test]
    fn column_transform_types_rejects_an_unrecognized_type_name() {
        let src = vec![typed_col("active", DataType::Boolean, true)];
        let mut cfg = cfg();
        cfg.column_transforms =
            HashMap::from([("active".to_string(), "CAST(active AS TEXT)".to_string())]);
        cfg.column_transform_types =
            HashMap::from([("active".to_string(), "NotARealType".to_string())]);
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("NotARealType"), "{err}");
        assert!(err.contains("active"), "{err}");
    }

    #[test]
    fn column_transforms_unknown_column_errors() {
        let src = vec![c("id")];
        let mut cfg = cfg();
        cfg.column_transforms = HashMap::from([("nope".to_string(), "x".to_string())]);
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("column_transforms"), "{err}");
        assert!(err.contains("nope"), "{err}");
    }

    #[test]
    fn column_transforms_empty_expr_errors() {
        let src = vec![c("id")];
        let mut cfg = cfg();
        cfg.column_transforms = HashMap::from([("id".to_string(), "   ".to_string())]);
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("empty expression"), "{err}");
    }

    #[test]
    fn numeric_override_promotes_to_decimal128_for_bigquery() {
        let src = vec![decimal_col("amount")];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("amount".to_string(), "NUMERIC".to_string())]);
        let p = plan(&src, &cfg, DestKind::BigQuery).unwrap();
        // BigQuery NUMERIC == NUMERIC(38,9) -> exact Decimal128(38,9), not Float64.
        assert_eq!(p.dest_columns[0].arrow, DataType::Decimal128(38, 9));
        assert!(
            p.dest_columns[0].nullable,
            "coercible decimal stays nullable"
        );
    }

    #[test]
    fn numeric_override_does_not_promote_for_clickhouse_dest() {
        let src = vec![decimal_col("amount")];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("amount".to_string(), "NUMERIC".to_string())]);
        // "NUMERIC" isn't valid ClickHouse DDL and isn't promoted -> Float64 (unchanged).
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
    }

    #[test]
    fn bignumeric_override_does_not_promote() {
        let src = vec![decimal_col("amount")];
        let mut cfg = cfg();
        cfg.type_overrides = HashMap::from([("amount".to_string(), "BIGNUMERIC".to_string())]);
        // BIGNUMERIC needs Decimal256 (P>38); must stay Float64, never a hard error.
        let p = plan(&src, &cfg, DestKind::BigQuery).unwrap();
        assert_eq!(p.dest_columns[0].arrow, DataType::Float64);
    }

    /// Blocker 2: a watermark column that a `WHERE wm > x` predicate makes the
    /// source report NOT NULL must be forced nullable for a BigQuery dest, so a
    /// null watermark value doesn't fail the Arrow schema-consistency check.
    /// The ClickHouse ReplacingMergeTree version column stays non-nullable.
    #[test]
    fn watermark_forced_nullable_for_bigquery_but_not_ch_version_column() {
        // A non-coercible (integer) watermark reported NOT NULL by the source.
        let src = vec![typed_col("wm", DataType::Int64, false)];
        let mut cfg = cfg();
        cfg.mode = crate::config::SyncMode::Incremental;
        cfg.watermark = Some("wm".into());
        // BigQuery dest: forced nullable (no RMT version-column constraint).
        let p = plan(&src, &cfg, DestKind::BigQuery).unwrap();
        assert!(
            p.dest_columns[0].nullable,
            "BigQuery watermark must be forced nullable"
        );
        // ClickHouse dest (RMT default): version column stays non-nullable.
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[0].nullable,
            "CH ReplacingMergeTree version column must be non-nullable"
        );
    }

    /// #45: a `key` that names no destination column used to reach the DDL
    /// and fail with ClickHouse's `UNKNOWN_IDENTIFIER`.
    #[test]
    fn a_key_that_names_no_destination_column_is_a_config_error() {
        let src = vec![c("id"), c("amount")];
        let mut cfg = cfg();
        cfg.key = vec!["nope".into()];
        let err = plan(&src, &cfg, DestKind::ClickHouse).unwrap_err();
        assert!(matches!(err, EtlError::Config(_)), "{err}");
        let err = err.to_string();
        assert!(
            err.contains("key column 'nope' is not a destination column"),
            "{err}"
        );
        assert!(err.contains("this transfer writes: id, amount"), "{err}");
    }

    #[test]
    fn a_key_named_before_its_rename_says_to_use_the_new_name() {
        let src = vec![c("id"), c("amount")];
        let mut cfg = cfg();
        cfg.rename = HashMap::from([("id".to_string(), "order_id".to_string())]);
        cfg.key = vec!["id".into()];
        let err = plan(&src, &cfg, DestKind::ClickHouse)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("rename turns source column 'id' into 'order_id'"),
            "{err}"
        );
        assert!(err.contains("use 'order_id'"), "{err}");
        // The destination name is the one key takes.
        cfg.key = vec!["order_id".into()];
        let p = plan(&src, &cfg, DestKind::ClickHouse).unwrap();
        assert!(
            !p.dest_columns[0].nullable,
            "a key column is forced NOT NULL"
        );
    }

    #[test]
    fn a_key_left_out_by_exclude_says_so() {
        let src = vec![c("id"), c("amount")];
        let mut cfg = cfg();
        cfg.exclude = vec!["id".into()];
        cfg.key = vec!["id".into()];
        let err = plan(&src, &cfg, DestKind::BigQuery)
            .unwrap_err()
            .to_string();
        assert!(err.contains("include/exclude leaves it out"), "{err}");
    }

    #[test]
    fn a_key_matches_a_bigquery_column_whatever_its_case() {
        let src = vec![c("id"), c("amount")];
        let mut cfg = cfg();
        cfg.key = vec!["ID".into()];
        assert!(plan(&src, &cfg, DestKind::BigQuery).is_ok());
        assert!(plan(&src, &cfg, DestKind::ClickHouse).is_err());
    }
}

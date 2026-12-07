//! Arbitrary-precision decimal support for `type_overrides`-driven exact
//! NUMERIC/DECIMAL decoding.
//!
//! Pure, engine-agnostic arithmetic and the `type_overrides` string grammar
//! only — the wire-format-specific bits (Postgres's binary NUMERIC digit
//! groups; MySQL/BigQuery's shared plain-decimal-text) live in each
//! decoder, which calls into this module for the shared rescale/overflow
//! logic. Scoped to Arrow `Decimal128` (precision <= 38) only; `Decimal256`
//! is not yet supported (see `transform::plan`, which rejects a `Decimal(P,
//! S)` override with `P > 38` as a config error rather than silently
//! falling back to the lossy `Float64` decode this module exists to fix).

use crate::config::WarningKind;
use crate::error::{EtlError, Result};

/// Parse the literal ClickHouse `"Decimal(P, S)"` `type_overrides` syntax
/// (whitespace around the comma/parens tolerated). Returns `None` for
/// anything else — a bare `"Decimal"`, the `DecimalNN(S)` shorthand aliases
/// (not recognized here), or an unrelated override string (e.g. a BigQuery
/// type name like `"NUMERIC"`, which never has parens/digits and so can
/// never collide with this grammar — see `transform::plan`'s call site for
/// why that matters for a non-ClickHouse destination reusing the same
/// `type_overrides` map). `None` is not an error: it means "no Arrow-level
/// override applies to this column", not "the user made a mistake".
pub(crate) fn parse_decimal_override(s: &str) -> Option<(u8, i8)> {
    let rest = s.trim().strip_prefix("Decimal(")?;
    let rest = rest.strip_suffix(')')?;
    let (p_str, s_str) = rest.split_once(',')?;
    let precision: u8 = p_str.trim().parse().ok()?;
    let scale: i8 = s_str.trim().parse().ok()?;
    Some((precision, scale))
}

/// Render an Arrow `Decimal128` mantissa `value` at the given `scale` as its
/// canonical plain-decimal text (e.g. `12345` @ scale 2 -> `"123.45"`), for
/// delivering an exact BigQuery `NUMERIC` over both write paths (Storage Write
/// proto `string`, and insertAll JSON string). No exponent, no thousands
/// separators — the form BigQuery parses into NUMERIC. `scale <= 0` appends
/// zeros (or is a plain integer at scale 0). Uses `unsigned_abs()` so
/// `i128::MIN` can't overflow (unreachable anyway: `P <= 38` bounds
/// `|value| < 10^38 < i128::MAX`).
pub(crate) fn decimal128_to_string(value: i128, scale: i8) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let body = if scale <= 0 {
        if scale == 0 {
            digits
        } else {
            let mut d = digits;
            d.push_str(&"0".repeat((-(scale as i32)) as usize));
            d
        }
    } else {
        let scale = scale as usize;
        if digits.len() > scale {
            let point = digits.len() - scale;
            format!("{}.{}", &digits[..point], &digits[point..])
        } else {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        }
    };
    if negative {
        format!("-{body}")
    } else {
        body
    }
}

/// Rescale a non-negative base-10 mantissa from `from_scale` to `to_scale`
/// (either may be negative — Postgres's own native encoding scale is a
/// multiple of 4 and can be negative for large whole numbers), rounding
/// half-away-from-zero on narrowing (matches PostgreSQL's own numeric-cast
/// rounding, rather than round-half-to-even). Returns `None` on arithmetic
/// overflow (caller coerces the value to NULL and counts it).
///
/// Always returns `Some(0)` when `magnitude == 0`, regardless of how large
/// `to_scale - from_scale` is — a required short-circuit, not an
/// optimization: Postgres wire-encodes a literal zero as `ndigits=0,
/// weight=0`, which works out to `native_scale = -4`; rescaling that to a
/// wide target scale (e.g. 38) would otherwise need `10^42`, which overflows
/// i128 and would wrongly NULL out a literal zero.
pub(crate) fn rescale_mantissa(magnitude: i128, from_scale: i32, to_scale: i32) -> Option<i128> {
    if magnitude == 0 {
        return Some(0);
    }
    let diff = to_scale.checked_sub(from_scale)?;
    if diff >= 0 {
        let factor = 10i128.checked_pow(u32::try_from(diff).ok()?)?;
        magnitude.checked_mul(factor)
    } else {
        let shift = diff.checked_neg()?;
        // Narrowing by more digits than an i128 holds: the divisor would
        // overflow, but every i128 magnitude is below half of it, so the value
        // rounds to zero rather than being unrepresentable.
        let Some(divisor) = u32::try_from(shift)
            .ok()
            .and_then(|p| 10i128.checked_pow(p))
        else {
            return Some(0);
        };
        let quotient = magnitude / divisor;
        let remainder = magnitude % divisor;
        // `remainder >= divisor / 2` rather than `remainder * 2 >= divisor` —
        // `remainder * 2` can overflow i128 when `divisor` is close to
        // i128::MAX, while `divisor / 2` never can.
        if remainder >= divisor / 2 {
            Some(quotient + 1)
        } else {
            Some(quotient)
        }
    }
}

/// Result of parsing plain decimal text into its sign/magnitude/scale parts.
/// `MagnitudeOverflow` (the *integer* digits alone do not fit in an i128) is
/// deliberately not an `Err` — it's the same "value too large for any
/// Decimal128" category as a post-rescale precision overflow, and both coerce
/// to NULL upstream rather than aborting the transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecimalText {
    Ok {
        negative: bool,
        magnitude: i128,
        scale: i32,
    },
    MagnitudeOverflow,
}

/// Parse plain ASCII decimal text — MySQL DECIMAL/NEWDECIMAL and BigQuery
/// NUMERIC/BIGNUMERIC's shared wire shape: optional leading `-` or `+`,
/// digits, optional `.` + digits, no exponent — into `DecimalText`. `Err` is
/// reserved for text that isn't valid decimal syntax at all — a
/// decoder/driver mismatch, mirroring today's `s.parse::<f64>()` failure
/// being a hard error rather than a coercion.
pub(crate) fn parse_decimal_text(s: &str) -> Result<DecimalText> {
    let trimmed = s.trim();
    let (negative, rest) = match trimmed.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    let all_digits = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
    let valid = match (int_part.is_empty(), frac_part.is_empty()) {
        (true, true) => false,
        (false, true) => all_digits(int_part),
        (true, false) => all_digits(frac_part),
        (false, false) => all_digits(int_part) && all_digits(frac_part),
    };
    if !valid {
        return Err(EtlError::decode(format!("invalid decimal text '{s}'")));
    }

    let mut magnitude: i128 = 0;
    for b in int_part.bytes() {
        match push_digit(magnitude, b) {
            Some(m) => magnitude = m,
            None => return Ok(DecimalText::MagnitudeOverflow),
        }
    }
    // Fractional digits past what an i128 holds are dropped (truncated, not
    // rounded). Text often carries far more of them than any Decimal128 keeps
    // (BigQuery renders BIGNUMERIC with all 38, MySQL pads to the full
    // declared scale), and the caller's `rescale_mantissa` still rounds
    // correctly from the kept digits: a truncated tail is less than one unit
    // of the last kept digit, so it can never move a half-way decision.
    let mut scale = 0;
    for b in frac_part.bytes() {
        match push_digit(magnitude, b) {
            Some(m) => {
                magnitude = m;
                scale += 1;
            }
            None => break,
        }
    }
    Ok(DecimalText::Ok {
        negative,
        magnitude,
        scale,
    })
}

/// Append one ASCII decimal digit to `magnitude`, or `None` on i128 overflow.
fn push_digit(magnitude: i128, digit: u8) -> Option<i128> {
    magnitude
        .checked_mul(10)
        .and_then(|m| m.checked_add((digit - b'0') as i128))
}

/// Which kind of lossy coercion a decoder applied to an otherwise-valid value
/// instead of erroring or corrupting the whole transfer — returned by each
/// decoder's per-value append method instead of a bare bool, so the caller bumps
/// the counter (and logs the message) matching the actual reason, instead of
/// conflating distinct coercions under one count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coercion {
    None,
    /// Coerced to NULL: unrepresentable or out-of-range date/datetime.
    DateRange,
    /// Coerced to NULL: exceeded a declared `Decimal(P,S)`, or NaN/Infinity.
    DecimalOverflow,
    /// *Not* a NULL coercion — a MySQL `tinyint(1)` value outside `{0, 1}`
    /// flattened to a Boolean, losing the distinction between e.g. 2 and 3.
    /// Only the MySQL decoder produces this (it's the only source whose type
    /// mapping infers Boolean from a display width rather than a real type).
    BoolCollapse,
}

/// Per-column counts of the lossy coercions a decoder applied, so a warning can
/// say *which* column lost data rather than only how many values did.
///
/// The count used to be a handful of scalar totals per decoder, which was
/// enough to log a sentence and not enough to act on: a report of "9 columns
/// across 8 tables were genuine small integers flattened to a boolean" cannot
/// be reconstructed from a per-table total. Attribution is free here — the
/// column index is already in hand at every increment site — and it is what
/// turns these into the structured `TransferWarning`s on `TransferResult`.
///
/// Fixed-width per column (one `[u64; SLOTS]`), so recording is an indexed
/// increment on a hot per-value path with no hashing and no allocation.
#[derive(Debug, Clone, Default)]
pub(crate) struct CoercionTally {
    names: Vec<String>,
    counts: Vec<[u64; Self::SLOTS]>,
}

impl CoercionTally {
    const SLOTS: usize = 4;

    fn slot(kind: WarningKind) -> Option<usize> {
        match kind {
            WarningKind::CoercedDate => Some(0),
            WarningKind::CoercedDecimal => Some(1),
            WarningKind::CollapsedBool => Some(2),
            WarningKind::CoercedScalar => Some(3),
            // Table-level conditions are raised by `sync`, never tallied here.
            WarningKind::NullWatermark
            | WarningKind::NullKey
            | WarningKind::NullDefaulted
            | WarningKind::FullRefreshShrink
            | WarningKind::UnclusteredMergeTarget
            | WarningKind::IncompleteExport
            | WarningKind::IgnoredSourceArchive
            | WarningKind::UnindexedWatermark
            | WarningKind::DecimalMappingMixed
            | WarningKind::WatermarkNotAdvanced
            | WarningKind::WatermarkAheadOfSource
            | WarningKind::ShiftedTimestamp
            | WarningKind::WindowBoundsUnavailable
            | WarningKind::NullCheckSkipped
            | WarningKind::RetriedAfterPartialWrite
            | WarningKind::StorageWriteCountMismatch
            | WarningKind::UnsourcedDestinationColumn
            | WarningKind::AbandonedResumeMarker
            | WarningKind::DroppedSourceColumn
            | WarningKind::RecreatedDestination
            | WarningKind::NonReplacingIncrementalTarget
            | WarningKind::IgnoredTypeOverride
            | WarningKind::SourceKeyReset
            | WarningKind::ParallelismInert => None,
        }
    }

    fn kind_of(slot: usize) -> WarningKind {
        match slot {
            0 => WarningKind::CoercedDate,
            1 => WarningKind::CoercedDecimal,
            2 => WarningKind::CollapsedBool,
            _ => WarningKind::CoercedScalar,
        }
    }

    pub(crate) fn new<'a>(names: impl IntoIterator<Item = &'a str>) -> Self {
        let names: Vec<String> = names.into_iter().map(str::to_string).collect();
        let counts = vec![[0u64; Self::SLOTS]; names.len()];
        Self { names, counts }
    }

    /// Record one coerced value in column `col`. An out-of-range index is
    /// ignored rather than panicking: a miscounted diagnostic must never take
    /// a transfer down.
    pub(crate) fn record(&mut self, col: usize, kind: WarningKind) {
        if let (Some(slot), Some(row)) = (Self::slot(kind), self.counts.get_mut(col)) {
            row[slot] += 1;
        }
    }

    /// Record whatever a decoder's per-value append reported. `Coercion::None`
    /// is the overwhelmingly common case and costs one match arm.
    pub(crate) fn record_coercion(&mut self, col: usize, c: Coercion) {
        match c {
            Coercion::None => {}
            Coercion::DateRange => self.record(col, WarningKind::CoercedDate),
            Coercion::DecimalOverflow => self.record(col, WarningKind::CoercedDecimal),
            Coercion::BoolCollapse => self.record(col, WarningKind::CollapsedBool),
        }
    }

    /// Total across every column for one kind — what the old scalar counters
    /// held, now derived rather than tracked separately.
    pub(crate) fn total(&self, kind: WarningKind) -> u64 {
        match Self::slot(kind) {
            Some(slot) => self.counts.iter().map(|c| c[slot]).sum(),
            None => 0,
        }
    }

    /// Every non-zero `(kind, column, count)`, in column order then kind order.
    pub(crate) fn entries(&self) -> Vec<(WarningKind, String, u64)> {
        let mut out = Vec::new();
        for (i, row) in self.counts.iter().enumerate() {
            for (slot, &n) in row.iter().enumerate() {
                if n > 0 {
                    let name = self.names.get(i).cloned().unwrap_or_default();
                    out.push((Self::kind_of(slot), name, n));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal128_to_string_renders_canonical_numeric_text() {
        assert_eq!(decimal128_to_string(12345, 2), "123.45");
        assert_eq!(decimal128_to_string(-12345, 2), "-123.45");
        // Fewer integer digits than the scale -> leading "0." with padding.
        assert_eq!(decimal128_to_string(5, 3), "0.005");
        assert_eq!(decimal128_to_string(-5, 3), "-0.005");
        // Scale 0 -> plain integer; negative scale -> trailing zeros.
        assert_eq!(decimal128_to_string(42, 0), "42");
        assert_eq!(decimal128_to_string(42, -2), "4200");
        assert_eq!(decimal128_to_string(0, 9), "0.000000000");
        // A full NUMERIC(38,9)-scale value round-trips exactly (no f64 loss).
        assert_eq!(decimal128_to_string(32_899_999_999, 9), "32.899999999");
    }

    #[test]
    fn rescale_identity_when_scales_match() {
        assert_eq!(rescale_mantissa(12345, 2, 2), Some(12345));
    }

    #[test]
    fn rescale_widens_by_exact_multiplication() {
        assert_eq!(rescale_mantissa(123, 0, 2), Some(12300));
    }

    #[test]
    fn rescale_narrows_without_rounding_when_exact() {
        assert_eq!(rescale_mantissa(1200, 2, 0), Some(12));
    }

    #[test]
    fn rescale_narrows_with_half_away_from_zero_rounding() {
        // 1.5 -> 2 (not banker's rounding, which would give 2 here too by
        // coincidence — the next case pins the actual distinguishing behavior).
        assert_eq!(rescale_mantissa(15, 1, 0), Some(2));
        // 2.5 -> 3 under round-half-away-from-zero; round-half-to-even would
        // give 2. This is the case that actually distinguishes the two rules.
        assert_eq!(rescale_mantissa(25, 1, 0), Some(3));
        // 2.4 -> 2 (rounds down, below the halfway point).
        assert_eq!(rescale_mantissa(24, 1, 0), Some(2));
    }

    #[test]
    fn rescale_zero_short_circuits_regardless_of_scale_delta() {
        // Regression test: Postgres encodes a literal zero at native_scale
        // -4; without the short-circuit, rescaling to scale 38 needs
        // 10^42, which overflows i128 and would wrongly null out a zero.
        assert_eq!(rescale_mantissa(0, -4, 38), Some(0));
        assert_eq!(rescale_mantissa(0, 0, 0), Some(0));
    }

    #[test]
    fn rescale_overflows_to_none_for_large_nonzero_widen() {
        assert_eq!(rescale_mantissa(1, 0, 40), None);
    }

    #[test]
    fn parse_decimal_override_accepts_valid_shapes() {
        assert_eq!(parse_decimal_override("Decimal(18, 2)"), Some((18, 2)));
        // The bug report's own repro spells it with no space.
        assert_eq!(parse_decimal_override("Decimal(30,10)"), Some((30, 10)));
    }

    #[test]
    fn parse_decimal_override_rejects_non_decimal_strings() {
        assert_eq!(parse_decimal_override("Float64"), None);
        assert_eq!(parse_decimal_override("NUMERIC"), None);
        // Shorthand alias, not the "Decimal(P, S)" grammar this parses.
        assert_eq!(parse_decimal_override("Decimal128(10)"), None);
    }

    #[test]
    fn parse_decimal_text_handles_common_shapes() {
        assert_eq!(
            parse_decimal_text("123.456").unwrap(),
            DecimalText::Ok {
                negative: false,
                magnitude: 123456,
                scale: 3
            }
        );
        assert_eq!(
            parse_decimal_text("-42").unwrap(),
            DecimalText::Ok {
                negative: true,
                magnitude: 42,
                scale: 0
            }
        );
        assert_eq!(
            parse_decimal_text("42").unwrap(),
            DecimalText::Ok {
                negative: false,
                magnitude: 42,
                scale: 0
            }
        );
        assert_eq!(
            parse_decimal_text("0.00").unwrap(),
            DecimalText::Ok {
                negative: false,
                magnitude: 0,
                scale: 2
            }
        );
    }

    #[test]
    fn parse_decimal_text_reports_magnitude_overflow_not_an_error() {
        let forty_nines = "9".repeat(40);
        assert_eq!(
            parse_decimal_text(&forty_nines).unwrap(),
            DecimalText::MagnitudeOverflow
        );
    }

    #[test]
    fn parse_decimal_text_drops_fractional_digits_an_i128_cannot_hold() {
        // BigQuery renders BIGNUMERIC with all 38 fractional digits: 41 digits
        // for 100.25, which used to overflow and land as NULL.
        let bignumeric = format!("100.25{}", "0".repeat(36));
        let DecimalText::Ok {
            negative,
            magnitude,
            scale,
        } = parse_decimal_text(&bignumeric).unwrap()
        else {
            panic!("100.25 must parse");
        };
        assert!(!negative);
        assert_eq!(rescale_mantissa(magnitude, scale, 2), Some(10025));
        assert_eq!(rescale_mantissa(magnitude, scale, 9), Some(100_250_000_000));

        // Rounding still sees the dropped digits' effect: ...45 followed by a
        // long tail of 9s rounds up at scale 2 whatever gets truncated.
        let tail = format!("1.12{}", "9".repeat(60));
        let DecimalText::Ok {
            magnitude, scale, ..
        } = parse_decimal_text(&tail).unwrap()
        else {
            panic!("must parse");
        };
        assert_eq!(rescale_mantissa(magnitude, scale, 2), Some(113));
        let just_below_half = format!("1.124{}", "9".repeat(60));
        let DecimalText::Ok {
            magnitude, scale, ..
        } = parse_decimal_text(&just_below_half).unwrap()
        else {
            panic!("must parse");
        };
        assert_eq!(rescale_mantissa(magnitude, scale, 2), Some(112));
    }

    #[test]
    fn rescale_rounds_to_zero_when_narrowing_past_i128() {
        assert_eq!(rescale_mantissa(123, 45, 0), Some(0));
        assert_eq!(rescale_mantissa(i128::MAX, 80, 2), Some(0));
    }

    #[test]
    fn parse_decimal_text_errors_on_invalid_syntax() {
        assert!(parse_decimal_text("not_a_number").is_err());
        assert!(parse_decimal_text("-").is_err());
        assert!(parse_decimal_text(".").is_err());
    }
}

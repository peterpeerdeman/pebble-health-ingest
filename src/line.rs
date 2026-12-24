//! Minimal InfluxDB 1.x line-protocol builder.
//!
//! Only what the ingest service needs: string tags, integer fields, second
//! precision timestamps. Points without fields are dropped, because Influx
//! rejects them.

pub struct Point {
    measurement: String,
    tags: String,
    fields: String,
    ts: i64,
}

impl Point {
    pub fn new(measurement: &str, ts: i64) -> Self {
        Self {
            measurement: measurement.to_string(),
            tags: String::new(),
            fields: String::new(),
            ts,
        }
    }

    pub fn tag(&mut self, k: &str, v: &str) -> &mut Self {
        self.tags.push(',');
        self.tags.push_str(k);
        self.tags.push('=');
        self.tags.push_str(&escape_tag(v));
        self
    }

    /// Integer field; `None` is skipped entirely (sparse series are fine).
    pub fn ifield(&mut self, k: &str, v: Option<i64>) -> &mut Self {
        if let Some(v) = v {
            if !self.fields.is_empty() {
                self.fields.push(',');
            }
            self.fields.push_str(k);
            self.fields.push('=');
            self.fields.push_str(&v.to_string());
            self.fields.push('i'); // 1.8 integer literal
        }
        self
    }

    /// Float field; `None` is skipped. Used for the `health` mirror, whose
    /// measurements (copied from Fitbit) store every field as a float. Influx
    /// line protocol treats a bare number as a float, so no `i` suffix here —
    /// that distinction is exactly what keeps the mirror type-compatible with
    /// the Fitbit archive (see docs/consolidation-plan.md §1b).
    pub fn ffield(&mut self, k: &str, v: Option<f64>) -> &mut Self {
        if let Some(v) = v {
            if !self.fields.is_empty() {
                self.fields.push(',');
            }
            self.fields.push_str(k);
            self.fields.push('=');
            // `{:?}` on f64 always emits a decimal point (e.g. `6349.0`), so the
            // value is unambiguously a float even for whole numbers.
            self.fields.push_str(&format!("{v:?}"));
        }
        self
    }

    /// String field, quoted and escaped.
    pub fn sfield(&mut self, k: &str, v: &str) -> &mut Self {
        if !self.fields.is_empty() {
            self.fields.push(',');
        }
        let v = v.replace('\\', "\\\\").replace('"', "\\\"");
        self.fields.push_str(&format!("{k}=\"{v}\""));
        self
    }

    /// `None` when the point has no fields.
    pub fn finish(&self) -> Option<String> {
        if self.fields.is_empty() {
            return None;
        }
        Some(format!(
            "{}{} {} {}",
            self.measurement, self.tags, self.fields, self.ts
        ))
    }
}

fn escape_tag(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace('=', "\\=")
        .replace(' ', "\\ ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_tags_fields_and_timestamp() {
        let mut p = Point::new("pebble_minute", 1_757_846_400);
        p.tag("device", "pt2-peter").tag("source", "alloy");
        p.ifield("steps", Some(12))
            .ifield("hr", None)
            .ifield("vmc", Some(340));
        assert_eq!(
            p.finish().unwrap(),
            "pebble_minute,device=pt2-peter,source=alloy steps=12i,vmc=340i 1757846400"
        );
    }

    #[test]
    fn string_fields_are_quoted_and_escaped() {
        let mut p = Point::new("m", 1);
        p.sfield("a", r#"{"x":"\\"}"#).ifield("n", Some(2));
        assert_eq!(p.finish().unwrap(), r#"m a="{\"x\":\"\\\\\"}",n=2i 1"#);
    }

    #[test]
    fn point_without_fields_is_dropped() {
        let mut p = Point::new("pebble_minute", 1);
        p.tag("device", "x").ifield("steps", None);
        assert!(p.finish().is_none());
    }

    #[test]
    fn escapes_tag_values() {
        assert_eq!(escape_tag("a b,c=d\\e"), "a\\ b\\,c\\=d\\\\e");
    }

    #[test]
    fn float_fields_have_no_integer_suffix() {
        let mut p = Point::new("activities", 100);
        p.tag("device", "pt2");
        p.ffield("steps", Some(6349.0))
            .ffield("distance_total", Some(4.7095))
            .ffield("restingHeartRate", None);
        assert_eq!(
            p.finish().unwrap(),
            "activities,device=pt2 steps=6349.0,distance_total=4.7095 100"
        );
    }
}

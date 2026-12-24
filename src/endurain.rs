//! Pushes daily steps and sleep to a self-hosted Endurain instance.
//!
//! Runs as a single background task that reads the last few days back from
//! InfluxDB after a watch sync, so an unreachable Endurain never affects an
//! ingest and is caught up on the next run.
//!
//! Endurain keeps one steps and one sleep record per day and labels anything
//! written through its API "manual", so a record of ours looks like one a
//! person typed in. To never overwrite someone else's, we remember the id and
//! version of every record we create (`endurain_sync` in Influx) and only
//! change those, conditionally on that version (`If-Match`).

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use chrono::{NaiveDate, SecondsFormat, TimeZone};
use reqwest::{header, StatusCode};
use serde_json::{json, Map, Value};

use crate::{influx, line, resting_hr::MinuteSample, unix_now, AppState};

const DAY: i64 = 86_400;
/// Sleep ending after this local hour belongs to the next day's night, which
/// is also where the watch draws the line.
const NIGHT_CUTOFF_HOUR: i64 = 21;
/// Sleep sessions further apart than this are a night and a nap, not one night.
const MAX_AWAKE_GAP: i64 = 2 * 3600;

#[derive(Clone, Debug)]
pub struct Settings {
    /// Base URL without a trailing slash, e.g. `https://endurain.example.net`.
    pub url: String,
    pub api_key: String,
    /// How many days back, today included, each run brings up to date.
    pub days: i64,
    /// Wait after a sync's daily rollup, so the rest of its pages are in.
    pub settle: Duration,
    /// Pause after each write; Endurain allows 30 a minute.
    pub write_gap: Duration,
}

/// Sync once at startup, then after every daily rollup.
pub async fn run(st: Arc<AppState>, cfg: Settings) {
    let http = match reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        // A redirect would carry the API key wherever it points.
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(c) => c,
        Err(e) => return tracing::error!(error = %e, "endurain sync disabled: no http client"),
    };
    let client = Client { cfg, http };
    loop {
        match client.sync(&st, unix_now()).await {
            Ok(n) => tracing::info!(written = n, "endurain up to date"),
            Err(e) => {
                tracing::warn!(
                    error = format!("{e:#}"),
                    "endurain sync failed; retrying after the next watch sync"
                )
            }
        }
        st.endurain_wake.notified().await;
        tokio::time::sleep(client.cfg.settle).await;
    }
}

struct Client {
    cfg: Settings,
    http: reqwest::Client,
}

/// A record we created, as last seen.
struct Known {
    id: String,
    version: i64,
    sent: String,
}

impl Client {
    /// Bring the last `days` days up to date. Returns the number of writes.
    async fn sync(&self, st: &Arc<AppState>, now: i64) -> anyhow::Result<usize> {
        let tz = st.cfg.health_tz;
        let today = local_date(now, tz)?;
        let first = today - chrono::Days::new(self.cfg.days.max(1) as u64 - 1);
        let Some(device) = influx::latest_daily_device(st).await? else {
            return Ok(0);
        };
        let days = influx::daily_since(st, &device, date_stamp(first)).await?;
        let sessions = influx::sleep_since(st, &device, date_stamp(first) - 2 * DAY).await?;

        let mut written = 0;
        for day in &days {
            let Some(date) = chrono::DateTime::from_timestamp(day.t, 0).map(|d| d.date_naive())
            else {
                continue;
            };
            if date > today {
                continue; // Endurain refuses future dates
            }
            if let Some(steps) = day.steps.filter(|&n| n > 0) {
                let body = Map::from_iter([("steps".to_string(), json!(steps))]);
                written += self.upsert(st, "steps", date, body).await? as usize;
            }
            if let Some(total) = day.sleep_s.filter(|&s| s > 0) {
                let night = night_of(&sessions, date, tz, total);
                let minutes = match &night {
                    Some(n) => influx::minutes_between(st, &device, n.start, n.end).await?,
                    None => Vec::new(),
                };
                let body = sleep_body(day, night.as_ref(), &minutes, tz);
                written += self.upsert(st, "sleep", date, body).await? as usize;
            }
        }
        Ok(written)
    }

    /// Create the day's record, or update it if it is ours and changed.
    async fn upsert(
        &self,
        st: &Arc<AppState>,
        kind: &str,
        date: NaiveDate,
        mut body: Map<String, Value>,
    ) -> anyhow::Result<bool> {
        let t = date_stamp(date);
        let sent = Value::Object(body.clone()).to_string();
        let base = format!("{}/api/v1/health/{kind}", self.cfg.url);

        let resp = match load(st, kind, t).await? {
            Some(k) if k.sent == sent => return Ok(false),
            Some(k) => {
                let url = format!("{base}/{}", k.id);
                let resp = self
                    .send(|| {
                        self.http
                            .patch(&url)
                            .header(header::IF_MATCH, format!("\"{}\"", k.version))
                            .json(&body)
                    })
                    .await?;
                match resp.status() {
                    StatusCode::PRECONDITION_FAILED => {
                        // Either someone edited it, or our own write went
                        // through and its answer was lost.
                        let current: Value = self
                            .send(|| self.http.get(&url))
                            .await?
                            .error_for_status()?
                            .json()
                            .await?;
                        if !same_numbers(&body, &current) {
                            tracing::info!(kind, %date, "edited in endurain; leaving it alone");
                            return Ok(false);
                        }
                        save(st, kind, t, &current, &sent).await?;
                        return Ok(false);
                    }
                    StatusCode::NOT_FOUND => {
                        tracing::info!(kind, %date, "deleted in endurain; not recreating it");
                        return Ok(false);
                    }
                    _ => resp,
                }
            }
            None => {
                body.insert("date".into(), json!(date.to_string()));
                // The same request gets the same key, so a retry after a lost
                // answer returns the first one instead of a conflict.
                let key = format!("\"pebble-{kind}-{date}-{:016x}\"", fnv1a(sent.as_bytes()));
                let resp = self
                    .send(|| {
                        self.http
                            .post(&base)
                            .header("Idempotency-Key", &key)
                            .json(&body)
                    })
                    .await?;
                if resp.status() == StatusCode::CONFLICT {
                    tracing::info!(kind, %date, "endurain already has a record; leaving it alone");
                    return Ok(false);
                }
                resp
            }
        };

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            let text: String = text.chars().take(300).collect();
            anyhow::bail!("{kind} {date}: endurain answered {status} {text}");
        }
        save(st, kind, t, &resp.json().await?, &sent).await?;
        tokio::time::sleep(self.cfg.write_gap).await;
        Ok(true)
    }

    /// Send with the API key, once more if the first try got no usable answer.
    async fn send(
        &self,
        request: impl Fn() -> reqwest::RequestBuilder,
    ) -> anyhow::Result<reqwest::Response> {
        let mut key = header::HeaderValue::from_str(&self.cfg.api_key)?;
        key.set_sensitive(true);
        let go = || request().header("X-API-Key", key.clone()).send();
        match go().await {
            Ok(r) if !r.status().is_server_error() => Ok(r),
            _ => {
                tokio::time::sleep(self.cfg.write_gap).await;
                Ok(go().await?)
            }
        }
    }
}

// ---------- what we wrote ----------

async fn load(st: &Arc<AppState>, kind: &str, t: i64) -> anyhow::Result<Option<Known>> {
    let q = format!(
        "SELECT \"id\", \"version\", \"sent\" FROM \"endurain_sync\" WHERE \"kind\" = '{kind}' AND time = {t}s"
    );
    let v = influx::query(st, &st.cfg.influx_db, &q).await?;
    let row = &v["results"][0]["series"][0]["values"][0];
    Ok(match (row[1].as_str(), row[2].as_i64(), row[3].as_str()) {
        (Some(id), Some(version), Some(sent)) => Some(Known {
            id: id.into(),
            version,
            sent: sent.into(),
        }),
        _ => None,
    })
}

async fn save(
    st: &Arc<AppState>,
    kind: &str,
    t: i64,
    record: &Value,
    sent: &str,
) -> anyhow::Result<()> {
    let (Some(id), Some(version)) = (record["id"].as_str(), record["version"].as_i64()) else {
        anyhow::bail!("endurain's answer has no id and version");
    };
    let mut p = line::Point::new("endurain_sync", t);
    p.tag("kind", kind)
        .sfield("id", id)
        .ifield("version", Some(version))
        .sfield("sent", sent);
    influx::write(st, &st.cfg.influx_db, &p.finish().unwrap_or_default()).await
}

/// Whether every number we sent is what the record holds. Times are left out:
/// they come back formatted differently.
fn same_numbers(body: &Map<String, Value>, record: &Value) -> bool {
    body.iter()
        .filter(|(_, v)| v.is_number())
        .all(|(k, v)| record[k] == *v)
}

/// Stable across builds, unlike the standard library's hasher.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

// ---------- nights ----------

/// A detected sleep session, `[start, end)` in unix seconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Session {
    pub start: i64,
    pub end: i64,
}

#[derive(Debug, PartialEq)]
struct Night {
    start: i64,
    end: i64,
    asleep: i64,
    /// Asleep outside the main sleep.
    nap: i64,
    awakenings: i64,
}

fn local_date(t: i64, tz: chrono_tz::Tz) -> anyhow::Result<NaiveDate> {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.with_timezone(&tz).date_naive())
        .ok_or_else(|| anyhow::anyhow!("bad timestamp {t}"))
}

/// The `pebble_daily` timestamp of a date: its midnight in UTC.
fn date_stamp(date: NaiveDate) -> i64 {
    date.and_time(chrono::NaiveTime::MIN).and_utc().timestamp()
}

/// The night that ended on `date`. `None` when the stored sessions don't
/// account for the day's total: the watch keeps about a day of them, so a
/// late sync can leave a night with only part of its sessions.
fn night_of(
    sessions: &[Session],
    date: NaiveDate,
    tz: chrono_tz::Tz,
    day_total: i64,
) -> Option<Night> {
    // Sleep ending at or after the cutoff counts for the next date.
    let mut found: Vec<Session> = sessions
        .iter()
        .copied()
        .filter(|s| s.end > s.start)
        .filter(|s| {
            local_date(s.end + (24 - NIGHT_CUTOFF_HOUR) * 3600, tz).is_ok_and(|d| d == date)
        })
        .collect();
    found.sort_by_key(|s| s.start);

    let mut merged: Vec<Session> = Vec::new();
    for s in found {
        match merged.last_mut() {
            Some(last) if s.start <= last.end => last.end = last.end.max(s.end),
            _ => merged.push(s),
        }
    }
    let asleep = |s: &[Session]| s.iter().map(|s| s.end - s.start).sum::<i64>();
    let all = asleep(&merged);
    if all * 10 < day_total * 8 {
        return None;
    }

    let main = merged
        .chunk_by(|a, b| b.start - a.end <= MAX_AWAKE_GAP)
        .max_by_key(|c| asleep(c))?;
    let slept = asleep(main);
    Some(Night {
        start: main.first()?.start,
        end: main.last()?.end,
        asleep: slept,
        nap: all - slept,
        awakenings: main.len() as i64 - 1,
    })
}

fn sleep_body(
    day: &influx::DailyRow,
    night: Option<&Night>,
    minutes: &[MinuteSample],
    tz: chrono_tz::Tz,
) -> Map<String, Value> {
    let mut b: BTreeMap<&str, Value> = BTreeMap::new();
    let total = night.map_or(day.sleep_s.unwrap_or(0), |n| n.asleep);
    b.insert("total_sleep_seconds", json!(total));
    // The watch only tells restful sleep apart, which is closest to deep.
    if let Some(deep) = day.sleep_restful_s.filter(|&s| s > 0) {
        b.insert("deep_sleep_seconds", json!(deep.min(total)));
    }
    if let Some(hr) = day.hr_resting.filter(|hr| (20..=220).contains(hr)) {
        b.insert("resting_heart_rate", json!(hr));
    }
    if let Some(n) = night {
        for (gmt, local, t) in [
            ("sleep_start_time_gmt", "sleep_start_time_local", n.start),
            ("sleep_end_time_gmt", "sleep_end_time_local", n.end),
        ] {
            if let Some(utc) = chrono::Utc.timestamp_opt(t, 0).single() {
                b.insert(gmt, json!(utc.to_rfc3339_opts(SecondsFormat::Secs, true)));
                let wall = utc.with_timezone(&tz).naive_local();
                b.insert(local, json!(wall.format("%Y-%m-%dT%H:%M:%S").to_string()));
            }
        }
        b.insert("awake_sleep_seconds", json!(n.end - n.start - n.asleep));
        b.insert("awake_count", json!(n.awakenings));
        b.insert("nap_time_seconds", json!(n.nap));
    }
    let hrs: Vec<i64> = minutes
        .iter()
        .filter_map(|m| m.hr.filter(|hr| (20..=220).contains(hr)))
        .collect();
    if let (Some(min), Some(max)) = (hrs.iter().min(), hrs.iter().max()) {
        let avg = (hrs.iter().sum::<i64>() as f64 / hrs.len() as f64).round() as i64;
        b.insert("avg_heart_rate", json!(avg));
        b.insert("min_heart_rate", json!(min));
        b.insert("max_heart_rate", json!(max));
    }
    b.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{install_tls_provider, Config};
    use axum::extract::{Path, Query, State};
    use axum::http::{HeaderMap, StatusCode as Code};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::collections::HashMap;
    use std::sync::Mutex;

    const TZ: chrono_tz::Tz = chrono_tz::Europe::Amsterdam;

    fn at(s: &str) -> i64 {
        chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp()
    }
    fn date(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }
    fn session(start: &str, end: &str) -> Session {
        Session {
            start: at(start),
            end: at(end),
        }
    }

    #[test]
    fn a_night_joins_its_sessions_and_keeps_naps_apart() {
        let s = [
            session("2025-01-14T23:30:00+01:00", "2025-01-15T03:00:00+01:00"),
            session("2025-01-15T03:20:00+01:00", "2025-01-15T07:00:00+01:00"),
            session("2025-01-15T14:00:00+01:00", "2025-01-15T14:30:00+01:00"),
            // the next night, asleep before midnight
            session("2025-01-15T20:50:00+01:00", "2025-01-15T21:40:00+01:00"),
        ];
        let n = night_of(&s, date("2025-01-15"), TZ, 7 * 3600 + 2400).unwrap();
        assert_eq!(n.start, s[0].start);
        assert_eq!(n.end, s[1].end);
        assert_eq!(n.asleep, 7 * 3600 + 600);
        assert_eq!((n.nap, n.awakenings), (1800, 1));
        assert_eq!(
            night_of(&s, date("2025-01-16"), TZ, 3000).unwrap().start,
            s[3].start
        );
    }

    #[test]
    fn overlapping_sessions_are_not_counted_twice() {
        let s = [
            session("2025-01-15T00:00:00Z", "2025-01-15T04:00:00Z"),
            session("2025-01-15T02:00:00Z", "2025-01-15T06:00:00Z"),
        ];
        let n = night_of(&s, date("2025-01-15"), TZ, 6 * 3600).unwrap();
        assert_eq!((n.asleep, n.awakenings), (6 * 3600, 0));
    }

    #[test]
    fn a_night_with_missing_sessions_has_no_times() {
        let s = [session("2025-01-15T04:00:00Z", "2025-01-15T06:00:00Z")];
        assert_eq!(night_of(&s, date("2025-01-15"), TZ, 7 * 3600), None);
        let day = influx::DailyRow {
            t: 0,
            steps: None,
            sleep_s: Some(7 * 3600),
            sleep_restful_s: Some(9000),
            hr_resting: Some(45),
        };
        let b = sleep_body(&day, None, &[], TZ);
        assert_eq!(
            Value::Object(b),
            json!({"total_sleep_seconds": 25200, "deep_sleep_seconds": 9000, "resting_heart_rate": 45})
        );
    }

    #[derive(Default)]
    struct Fake {
        /// Influx's `endurain_sync`: kind and time to fields.
        state: HashMap<String, (String, i64, String)>,
        steps: i64,
        /// Endurain: records by "kind/date".
        records: HashMap<String, Value>,
        writes: Vec<String>,
        /// Lose this many answers to writes that did go through.
        lose: usize,
    }
    type Shared = Arc<Mutex<Fake>>;

    const DAY_T: i64 = 1_736_899_200; // 2025-01-15

    async fn influx_query(
        State(f): State<Shared>,
        Query(q): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        let f = f.lock().unwrap();
        let q = &q["q"];
        let start = DAY_T - 3600;
        let rows = if q.contains("LIMIT 1") {
            json!([[DAY_T, 100, "pt2"]])
        } else if q.contains("pebble_daily") {
            json!([[DAY_T, f.steps, 21600, 7200, 45]])
        } else if q.contains("pebble_activity") {
            json!([[start, 21600]])
        } else if q.contains("pebble_minute") {
            json!([
                [start, 50, 1, 0],
                [start + 60, 41, 1, 0],
                [start + 120, null, 1, 0]
            ])
        } else {
            let kind = if q.contains("'steps'") {
                "steps"
            } else {
                "sleep"
            };
            match f.state.get(kind) {
                Some((id, v, sent)) => json!([[DAY_T, id, v, sent]]),
                None => return Json(json!({"results": [{}]})),
            }
        };
        Json(json!({"results": [{"series": [{"values": rows}]}]}))
    }

    async fn influx_write(State(f): State<Shared>, body: String) -> Code {
        // endurain_sync,kind=K id="I",version=Vi,sent="S" T
        let kind = body.split(['=', ' ']).nth(1).unwrap().to_string();
        let id = body.split('"').nth(1).unwrap().to_string();
        let version = body.split("version=").nth(1).unwrap();
        let version = version.split('i').next().unwrap().parse().unwrap();
        let sent = body.split("sent=\"").nth(1).unwrap();
        let sent = sent[..sent.rfind('"').unwrap()].replace("\\\"", "\"");
        assert!(body.ends_with(&format!(" {DAY_T}")), "{body}");
        f.lock().unwrap().state.insert(kind, (id, version, sent));
        Code::NO_CONTENT
    }

    fn answer(f: &mut Fake, code: Code, rec: Value) -> (Code, Json<Value>) {
        if f.lose > 0 {
            f.lose -= 1;
            return (Code::BAD_GATEWAY, Json(json!({})));
        }
        (code, Json(rec))
    }

    async fn create(
        State(f): State<Shared>,
        Path(kind): Path<String>,
        h: HeaderMap,
        Json(b): Json<Value>,
    ) -> (Code, Json<Value>) {
        let f = &mut *f.lock().unwrap();
        if h.get("x-api-key").is_none_or(|k| k != "k") {
            return (Code::UNAUTHORIZED, Json(json!({})));
        }
        let idem = h["idempotency-key"].to_str().unwrap().to_string();
        if let Some(r) = f.records.get(&kind).cloned() {
            return if r["idem"] == json!(idem) {
                (Code::CREATED, Json(r)) // replayed
            } else {
                (Code::CONFLICT, Json(json!({})))
            };
        }
        let mut r = b;
        r["id"] = json!(format!("id-{kind}"));
        r["version"] = json!(1);
        r["idem"] = json!(idem);
        f.records.insert(kind.clone(), r.clone());
        f.writes.push(format!("POST {kind}"));
        answer(f, Code::CREATED, r)
    }

    async fn edit(
        State(f): State<Shared>,
        Path((kind, id)): Path<(String, String)>,
        h: HeaderMap,
        Json(b): Json<Value>,
    ) -> (Code, Json<Value>) {
        let f = &mut *f.lock().unwrap();
        assert_eq!(id, format!("id-{kind}"));
        let Some(r) = f.records.get_mut(&kind) else {
            return (Code::NOT_FOUND, Json(json!({})));
        };
        if h["if-match"].to_str().unwrap() != format!("\"{}\"", r["version"]) {
            return (Code::PRECONDITION_FAILED, Json(json!({})));
        }
        for (k, v) in b.as_object().unwrap() {
            r[k] = v.clone();
        }
        r["version"] = json!(r["version"].as_i64().unwrap() + 1);
        let r = r.clone();
        f.writes.push(format!("PATCH {kind}"));
        answer(f, Code::OK, r)
    }

    async fn read(State(f): State<Shared>, Path((kind, _)): Path<(String, String)>) -> Json<Value> {
        Json(f.lock().unwrap().records[&kind].clone())
    }

    async fn setup() -> (Shared, Arc<AppState>, Client) {
        install_tls_provider();
        let f = Shared::default();
        f.lock().unwrap().steps = 100;
        let app = Router::new()
            .route("/query", get(influx_query))
            .route("/write", post(influx_write))
            .route("/api/v1/health/{kind}", post(create))
            .route("/api/v1/health/{kind}/{id}", get(read).patch(edit))
            .with_state(f.clone());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        let st = Arc::new(AppState {
            cfg: Config {
                token: "t".into(),
                influx_url: url.clone(),
                influx_db: "pebble".into(),
                influx_user: None,
                influx_password: None,
                influx_retention: None,
                health_db: None,
                health_tz: TZ,
                resting_hr_lookback_hours: 20,
                resting_hr_vmc_max: 40,
                resting_hr_min_samples: 20,
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                endurain: None,
            },
            http: reqwest::Client::new(),
            endurain_wake: Default::default(),
        });
        let cfg = Settings {
            url,
            api_key: "k".into(),
            days: 3,
            settle: Duration::ZERO,
            write_gap: Duration::ZERO,
        };
        let http = reqwest::Client::new();
        (f, st, Client { cfg, http })
    }

    const NOON: i64 = DAY_T + 11 * 3600;

    #[tokio::test]
    async fn creates_then_updates_only_what_changed() {
        let (f, st, c) = setup().await;
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 2);
        {
            let f = f.lock().unwrap();
            let r = &f.records["sleep"];
            assert_eq!(r["date"], "2025-01-15");
            assert_eq!(r["sleep_start_time_gmt"], "2025-01-14T23:00:00Z");
            assert_eq!(r["sleep_start_time_local"], "2025-01-15T00:00:00");
            assert_eq!(r["total_sleep_seconds"], 21600);
            assert_eq!(
                (
                    &r["avg_heart_rate"],
                    &r["min_heart_rate"],
                    &r["max_heart_rate"]
                ),
                (&json!(46), &json!(41), &json!(50))
            );
        }
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 0);
        f.lock().unwrap().steps = 250;
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 1);
        let f = f.lock().unwrap();
        assert_eq!(f.records["steps"]["steps"], 250);
        assert_eq!(f.writes, ["POST steps", "POST sleep", "PATCH steps"]);
    }

    #[tokio::test]
    async fn never_touches_records_that_are_not_ours() {
        let (f, st, c) = setup().await;
        let typed_in = json!({"id": "x", "version": 1, "steps": 9});
        f.lock()
            .unwrap()
            .records
            .insert("steps".into(), typed_in.clone());
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 1); // sleep only
        assert_eq!(f.lock().unwrap().records["steps"], typed_in);
    }

    #[tokio::test]
    async fn leaves_edited_and_deleted_records_alone() {
        let (f, st, c) = setup().await;
        c.sync(&st, NOON).await.unwrap();
        {
            let mut f = f.lock().unwrap();
            let r = f.records.get_mut("steps").unwrap();
            r["steps"] = json!(999);
            r["version"] = json!(2);
            f.steps = 300;
        }
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 0);
        assert_eq!(f.lock().unwrap().records["steps"]["steps"], 999);
        f.lock().unwrap().records.remove("steps");
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 0);
        assert!(!f.lock().unwrap().records.contains_key("steps"));
    }

    #[tokio::test]
    async fn survives_lost_answers() {
        let (f, st, c) = setup().await;
        f.lock().unwrap().lose = 1; // the create went through
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 2);
        {
            let mut f = f.lock().unwrap();
            f.lose = 1; // the update went through
            f.steps = 400;
        }
        c.sync(&st, NOON).await.unwrap();
        f.lock().unwrap().steps = 500;
        assert_eq!(c.sync(&st, NOON).await.unwrap(), 1);
        assert_eq!(f.lock().unwrap().records["steps"]["steps"], 500);
    }

    #[tokio::test]
    async fn a_refused_key_is_an_error() {
        let (f, st, mut c) = setup().await;
        c.cfg.api_key = "wrong".into();
        let e = c.sync(&st, NOON).await.unwrap_err().to_string();
        assert!(e.contains("401"), "{e}");
        assert!(f.lock().unwrap().records.is_empty());
    }
}

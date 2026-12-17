use crate::venues::{gmo, BookUpdate};
use serde::{de, Deserialize, Deserializer};
use serde_json::{value::RawValue, Value};
use std::{borrow::Cow, fmt};

#[derive(Clone, Debug, Default)]
pub(crate) enum ExTs {
    #[default]
    Null,
    Int(i64),
    UInt(u64),
    Str(String),
    Value(Value),
}

impl ExTs {
    pub(crate) fn from_value(v: Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Self::Int(i)
                } else if let Some(u) = n.as_u64() {
                    Self::UInt(u)
                } else {
                    Self::Value(Value::Number(n))
                }
            }
            Value::String(s) => Self::Str(s),
            other => Self::Value(other),
        }
    }

    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            Self::Value(Value::String(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    pub(crate) fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            Self::UInt(u) => i64::try_from(*u).ok(),
            Self::Value(v) => v.as_i64(),
            _ => None,
        }
    }

    pub(crate) fn to_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Int(i) => Value::from(*i),
            Self::UInt(u) => Value::from(*u),
            Self::Str(s) => Value::String(s.clone()),
            Self::Value(v) => v.clone(),
        }
    }

    pub(crate) fn write_json(&self, out: &mut Vec<u8>) {
        match self {
            Self::Null => out.extend_from_slice(b"null"),
            Self::Int(i) => {
                let mut b = itoa::Buffer::new();
                out.extend_from_slice(b.format(*i).as_bytes());
            }
            Self::UInt(u) => {
                let mut b = itoa::Buffer::new();
                out.extend_from_slice(b.format(*u).as_bytes());
            }
            Self::Str(s) => {
                write_json_str(out, s);
            }
            Self::Value(v) => {
                let _ = serde_json::to_writer(out, v);
            }
        }
    }
}

impl<'de> Deserialize<'de> for ExTs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = ExTs;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("timestamp")
            }
            fn visit_unit<E>(self) -> Result<ExTs, E> {
                Ok(ExTs::Null)
            }
            fn visit_none<E>(self) -> Result<ExTs, E> {
                Ok(ExTs::Null)
            }
            fn visit_i64<E>(self, v: i64) -> Result<ExTs, E> {
                Ok(ExTs::Int(v))
            }
            fn visit_u64<E>(self, v: u64) -> Result<ExTs, E> {
                if let Ok(i) = i64::try_from(v) {
                    Ok(ExTs::Int(i))
                } else {
                    Ok(ExTs::UInt(v))
                }
            }
            fn visit_f64<E>(self, v: f64) -> Result<ExTs, E> {
                Ok(ExTs::Value(serde_json::json!(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<ExTs, E> {
                Ok(ExTs::Str(v.to_string()))
            }
            fn visit_string<E>(self, v: String) -> Result<ExTs, E> {
                Ok(ExTs::Str(v))
            }
        }
        deserializer.deserialize_any(V)
    }
}

pub(crate) fn write_json_str(out: &mut Vec<u8>, s: &str) {
    // Fast path for plain ASCII strings without quotes or backslashes or control chars
    if s.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') {
        out.push(b'"');
        out.extend_from_slice(s.as_bytes());
        out.push(b'"');
    } else {
        let _ = serde_json::to_writer(out, s);
    }
}

/// Zero-copy deserialization of JSON number or numeric string into Option<f64>.
#[derive(Clone, Copy, Default)]
struct OptF64(Option<f64>);

impl<'de> Deserialize<'de> for OptF64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = OptF64;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("number or numeric string")
            }
            fn visit_f64<E>(self, v: f64) -> Result<OptF64, E> {
                Ok(OptF64(v.is_finite().then_some(v)))
            }
            fn visit_i64<E>(self, v: i64) -> Result<OptF64, E> {
                Ok(OptF64(Some(v as f64)))
            }
            fn visit_u64<E>(self, v: u64) -> Result<OptF64, E> {
                Ok(OptF64(Some(v as f64)))
            }
            fn visit_str<E>(self, v: &str) -> Result<OptF64, E> {
                Ok(OptF64(v.parse::<f64>().ok().filter(|x| x.is_finite())))
            }
            fn visit_unit<E>(self) -> Result<OptF64, E> {
                Ok(OptF64(None))
            }
            fn visit_none<E>(self) -> Result<OptF64, E> {
                Ok(OptF64(None))
            }
            fn visit_bool<E>(self, _: bool) -> Result<OptF64, E> {
                Ok(OptF64(None))
            }
        }
        deserializer.deserialize_any(V)
    }
}

fn parse_raw_opt_f64(raw: Option<&RawValue>) -> Option<f64> {
    let s = raw?.get().trim();
    if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
        s[1..s.len() - 1]
            .parse::<f64>()
            .ok()
            .filter(|x| x.is_finite())
    } else {
        s.parse::<f64>().ok().filter(|x| x.is_finite())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GmoTickerExtra {
    pub last: Option<f64>,
    pub status_raw: Option<String>,
    pub via: String,
}

#[derive(Clone, Debug)]
pub(crate) enum FastPayload {
    Book(BookUpdate),
    Bbo {
        bid: Option<(f64, f64)>,
        ask: Option<(f64, f64)>,
        gmo_extra: Option<GmoTickerExtra>,
    },
    TradeRaw {
        raw_json: String,
        hl_time: Option<i64>,
        hl_tid: Option<u64>,
    },
    Generic(Value),
}

#[derive(Clone, Debug)]
pub(crate) struct FastUpdate {
    pub channel: Cow<'static, str>,
    pub coin: String,
    pub ex_ts: ExTs,
    pub payload: FastPayload,
}

/// Direct Vec<(f64, f64)> deserializers avoiding intermediate Vec<Struct> allocations.
#[derive(Default)]
struct PxSzLevels(Vec<(f64, f64)>);

impl<'de> Deserialize<'de> for PxSzLevels {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = PxSzLevels;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("array of {px,sz}")
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(x) = seq.next_element::<HlPxSz>()? {
                    if let (Some(p), Some(q)) = (x.px.0, x.sz.0) {
                        if p > 0. && q >= 0. {
                            out.push((p, q));
                        }
                    }
                }
                Ok(PxSzLevels(out))
            }
        }
        deserializer.deserialize_seq(V)
    }
}

#[derive(Default)]
struct PriceSizeLevels(Vec<(f64, f64)>);

impl<'de> Deserialize<'de> for PriceSizeLevels {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = PriceSizeLevels;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("array of {price,size}")
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(x) = seq.next_element::<PriceSize>()? {
                    if let (Some(p), Some(q)) = (x.price.0, x.size.0) {
                        if p > 0. && q >= 0. {
                            out.push((p, q));
                        }
                    }
                }
                Ok(PriceSizeLevels(out))
            }
        }
        deserializer.deserialize_seq(V)
    }
}

#[derive(Default)]
struct PairLevels(Vec<(f64, f64)>);

impl<'de> Deserialize<'de> for PairLevels {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = PairLevels;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("array of [price,size]")
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some((p, q)) = seq.next_element::<(OptF64, OptF64)>()? {
                    if let (Some(p), Some(q)) = (p.0, q.0) {
                        if p > 0. && q >= 0. {
                            out.push((p, q));
                        }
                    }
                }
                Ok(PairLevels(out))
            }
        }
        deserializer.deserialize_seq(V)
    }
}

pub(crate) enum WsParsed {
    HlPong,
    LighterPing,
    GmoError(String),
    GmoOrderbook {
        summary: Option<Value>,
        update: FastUpdate,
    },
    HlAllMids {
        data: Value,
        update: FastUpdate,
    },
    Updates {
        updates: Vec<FastUpdate>,
        hl_trades_first_coin: Option<String>,
    },
}

#[derive(Deserialize)]
struct HlEnvelope<'a> {
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct HlPxSz {
    #[serde(default)]
    px: OptF64,
    #[serde(default)]
    sz: OptF64,
}

#[derive(Deserialize)]
struct HlBboData<'a> {
    #[serde(borrow)]
    coin: Option<&'a str>,
    #[serde(default)]
    time: ExTs,
    bbo: Option<[Option<HlPxSz>; 2]>,
}

#[derive(Deserialize)]
struct HlL2Data<'a> {
    #[serde(borrow)]
    coin: Option<&'a str>,
    #[serde(default)]
    time: ExTs,
    levels: Option<[PxSzLevels; 2]>,
}

#[derive(Deserialize)]
struct HlBboDirect<'a> {
    #[serde(borrow)]
    data: Option<HlBboData<'a>>,
}

#[derive(Deserialize)]
struct HlL2Direct<'a> {
    #[serde(borrow)]
    data: Option<HlL2Data<'a>>,
}

#[derive(Deserialize)]
struct HlTradeMeta<'a> {
    #[serde(borrow)]
    coin: Option<&'a str>,
    #[serde(default)]
    time: ExTs,
    tid: Option<u64>,
}

fn hl_bbo_to_parsed(d: HlBboData<'_>) -> WsParsed {
    let pair = |lvl: Option<HlPxSz>| -> Option<(f64, f64)> {
        let l = lvl?;
        let (p, q) = (l.px.0?, l.sz.0?);
        (p > 0. && q >= 0.).then_some((p, q))
    };
    let (bid, ask) = match d.bbo {
        Some([b, a]) => (pair(b), pair(a)),
        None => (None, None),
    };
    WsParsed::Updates {
        updates: vec![FastUpdate {
            channel: Cow::Borrowed("bbo"),
            coin: d.coin.unwrap_or("").into(),
            ex_ts: d.time,
            payload: FastPayload::Bbo {
                bid,
                ask,
                gmo_extra: None,
            },
        }],
        hl_trades_first_coin: None,
    }
}

fn hl_l2_to_parsed(d: HlL2Data<'_>) -> WsParsed {
    let (bids, asks) = match d.levels {
        Some([b, a]) => (b.0, a.0),
        None => (Vec::new(), Vec::new()),
    };
    WsParsed::Updates {
        updates: vec![FastUpdate {
            channel: Cow::Borrowed("l2Book"),
            coin: d.coin.unwrap_or("").into(),
            ex_ts: d.time,
            payload: FastPayload::Book(BookUpdate {
                bids,
                asks,
                bid_deltas: vec![],
                ask_deltas: vec![],
                snapshot: true,
                seq: None,
                previous: None,
                first: None,
            }),
        }],
        hl_trades_first_coin: None,
    }
}

fn parse_hl(text: &str) -> Result<WsParsed, serde_json::Error> {
    // Single-pass fast paths for the most frequent HL messages
    if text.starts_with("{\"channel\":\"bbo\",") {
        let msg: HlBboDirect<'_> = serde_json::from_str(text)?;
        return Ok(match msg.data {
            Some(d) => hl_bbo_to_parsed(d),
            None => WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            },
        });
    }
    if text.starts_with("{\"channel\":\"l2Book\",") {
        let msg: HlL2Direct<'_> = serde_json::from_str(text)?;
        return Ok(match msg.data {
            Some(d) => hl_l2_to_parsed(d),
            None => WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            },
        });
    }
    let env: HlEnvelope<'_> = serde_json::from_str(text)?;
    let Some(ch) = env.channel else {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    };
    if ch == "pong" {
        return Ok(WsParsed::HlPong);
    }
    let Some(data_raw) = env.data else {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    };
    let ds = data_raw.get();
    if ds == "null" {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    }
    match ch {
        "bbo" => {
            let d: HlBboData<'_> = serde_json::from_str(ds)?;
            Ok(hl_bbo_to_parsed(d))
        }
        "l2Book" => {
            let d: HlL2Data<'_> = serde_json::from_str(ds)?;
            Ok(hl_l2_to_parsed(d))
        }
        "trades" => {
            let arr: Vec<&RawValue> = match serde_json::from_str(ds) {
                Ok(a) => a,
                Err(_) => {
                    return Ok(WsParsed::Updates {
                        updates: vec![],
                        hl_trades_first_coin: None,
                    })
                }
            };
            let mut first_coin = None;
            let mut updates = Vec::with_capacity(arr.len());
            for (idx, item) in arr.into_iter().enumerate() {
                let raw_s = item.get();
                let meta: HlTradeMeta<'_> = serde_json::from_str(raw_s)?;
                if idx == 0 {
                    first_coin = meta.coin.map(String::from);
                }
                let hl_time = meta.time.as_i64();
                updates.push(FastUpdate {
                    channel: Cow::Borrowed("trades"),
                    coin: meta.coin.unwrap_or("").into(),
                    ex_ts: meta.time,
                    payload: FastPayload::TradeRaw {
                        raw_json: raw_s.to_string(),
                        hl_time,
                        hl_tid: meta.tid,
                    },
                });
            }
            Ok(WsParsed::Updates {
                updates,
                hl_trades_first_coin: first_coin,
            })
        }
        "allMids" => {
            let d: Value = serde_json::from_str(ds)?;
            let u = FastUpdate {
                channel: Cow::Borrowed("allMids"),
                coin: d["coin"].as_str().unwrap_or("").into(),
                ex_ts: ExTs::from_value(d["time"].clone()),
                payload: FastPayload::Generic(d.clone()),
            };
            Ok(WsParsed::HlAllMids { data: d, update: u })
        }
        _ => {
            let d: Value = serde_json::from_str(ds)?;
            let coin = d["coin"].as_str().unwrap_or("").to_string();
            let ex_ts = ExTs::from_value(d["time"].clone());
            Ok(WsParsed::Updates {
                updates: vec![FastUpdate {
                    channel: Cow::Owned(ch.to_string()),
                    coin,
                    ex_ts,
                    payload: FastPayload::Generic(d),
                }],
                hl_trades_first_coin: None,
            })
        }
    }
}

#[derive(Deserialize)]
struct BnMsg<'a> {
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    #[serde(borrow)]
    e: Option<&'a str>,
    #[serde(borrow)]
    s: Option<&'a str>,
    #[serde(rename = "E", default)]
    ev_ts: ExTs,
    #[serde(borrow)]
    b: Option<&'a RawValue>,
    #[serde(rename = "B", borrow)]
    big_b: Option<&'a RawValue>,
    #[serde(borrow)]
    a: Option<&'a RawValue>,
    #[serde(rename = "A", borrow)]
    big_a: Option<&'a RawValue>,
    u: Option<u64>,
    pu: Option<u64>,
    #[serde(rename = "U")]
    first_u: Option<u64>,
}

#[derive(Deserialize)]
struct BnBookTickerBody<'a> {
    #[serde(borrow)]
    s: Option<&'a str>,
    #[serde(rename = "E", default)]
    ev_ts: ExTs,
    #[serde(default)]
    b: OptF64,
    #[serde(rename = "B", default)]
    big_b: OptF64,
    #[serde(default)]
    a: OptF64,
    #[serde(rename = "A", default)]
    big_a: OptF64,
}

#[derive(Deserialize)]
struct BnBookTickerCombined<'a> {
    #[serde(borrow)]
    data: BnBookTickerBody<'a>,
}

fn parse_bn_levels(raw: Option<&RawValue>) -> Vec<(f64, f64)> {
    let Some(r) = raw else {
        return vec![];
    };
    serde_json::from_str::<PairLevels>(r.get())
        .map(|l| l.0)
        .unwrap_or_default()
}

fn parse_binance(text: &str) -> Result<WsParsed, serde_json::Error> {
    // Single-pass fast path for combined bookTicker stream (most frequent Binance msg)
    if (text.starts_with("{\"data\":{") || text.starts_with("{\"stream\":"))
        && memchr::memmem::find(text.as_bytes(), b"\"bookTicker\"").is_some()
    {
        if let Ok(env) = serde_json::from_str::<BnBookTickerCombined<'_>>(text) {
            let m = env.data;
            let bid = match (m.b.0, m.big_b.0) {
                (Some(p), Some(q)) if p > 0. && q >= 0. => Some((p, q)),
                _ => None,
            };
            let ask = match (m.a.0, m.big_a.0) {
                (Some(p), Some(q)) if p > 0. && q >= 0. => Some((p, q)),
                _ => None,
            };
            return Ok(WsParsed::Updates {
                updates: vec![FastUpdate {
                    channel: Cow::Borrowed("bbo"),
                    coin: m.s.unwrap_or("").into(),
                    ex_ts: m.ev_ts,
                    payload: FastPayload::Bbo {
                        bid,
                        ask,
                        gmo_extra: None,
                    },
                }],
                hl_trades_first_coin: None,
            });
        }
    }
    let outer: BnMsg<'_> = serde_json::from_str(text)?;
    let (inner_text, m) = if let Some(d) = outer.data {
        let s = d.get();
        (s, serde_json::from_str::<BnMsg<'_>>(s)?)
    } else {
        (text, outer)
    };
    let coin = m.s.unwrap_or("");
    let ch = m.e.unwrap_or(if m.b.is_some() { "bookTicker" } else { "" });
    let update = match ch {
        "bookTicker" => {
            let bid = match (parse_raw_opt_f64(m.b), parse_raw_opt_f64(m.big_b)) {
                (Some(p), Some(q)) if p > 0. && q >= 0. => Some((p, q)),
                _ => None,
            };
            let ask = match (parse_raw_opt_f64(m.a), parse_raw_opt_f64(m.big_a)) {
                (Some(p), Some(q)) if p > 0. && q >= 0. => Some((p, q)),
                _ => None,
            };
            FastUpdate {
                channel: Cow::Borrowed("bbo"),
                coin: coin.into(),
                ex_ts: m.ev_ts,
                payload: FastPayload::Bbo {
                    bid,
                    ask,
                    gmo_extra: None,
                },
            }
        }
        "depthUpdate" => FastUpdate {
            channel: Cow::Borrowed("l2Book"),
            coin: coin.into(),
            ex_ts: m.ev_ts,
            payload: FastPayload::Book(BookUpdate {
                bid_deltas: vec![],
                ask_deltas: vec![],
                bids: parse_bn_levels(m.b),
                asks: parse_bn_levels(m.a),
                snapshot: false,
                seq: m.u,
                previous: m.pu,
                first: m.first_u,
            }),
        },
        "aggTrade" => FastUpdate {
            channel: Cow::Borrowed("trades"),
            coin: coin.into(),
            ex_ts: m.ev_ts,
            payload: FastPayload::TradeRaw {
                raw_json: inner_text.to_string(),
                hl_time: None,
                hl_tid: None,
            },
        },
        _ => {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            })
        }
    };
    Ok(WsParsed::Updates {
        updates: vec![update],
        hl_trades_first_coin: None,
    })
}

#[derive(Deserialize)]
struct PriceSize {
    #[serde(default)]
    price: OptF64,
    #[serde(default)]
    size: OptF64,
}

#[derive(Deserialize)]
struct LighterBook {
    #[serde(default)]
    bids: Option<PriceSizeLevels>,
    #[serde(default)]
    asks: Option<PriceSizeLevels>,
    nonce: Option<u64>,
    begin_nonce: Option<u64>,
}

#[derive(Deserialize)]
struct LighterMsg<'a> {
    #[serde(rename = "type", borrow)]
    kind: Option<&'a str>,
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(default)]
    timestamp: ExTs,
    order_book: Option<LighterBook>,
    #[serde(borrow)]
    trades: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct TradeTs {
    #[serde(default)]
    timestamp: ExTs,
}

fn parse_lighter(text: &str) -> Result<WsParsed, serde_json::Error> {
    let m: LighterMsg<'_> = serde_json::from_str(text)?;
    let kind = m.kind.unwrap_or("");
    if kind == "ping" {
        return Ok(WsParsed::LighterPing);
    }
    let ch = m.channel.unwrap_or("");
    let coin = ch.split([':', '/']).nth(1).unwrap_or("");
    if kind.ends_with("/trade") {
        if kind.starts_with("subscribed/") {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        let mut updates = Vec::new();
        if let Some(trades) = m.trades {
            updates.reserve(trades.len());
            for t in trades {
                let raw_s = t.get();
                let ts: TradeTs = serde_json::from_str(raw_s)?;
                updates.push(FastUpdate {
                    channel: Cow::Borrowed("trades"),
                    coin: coin.into(),
                    ex_ts: ts.timestamp,
                    payload: FastPayload::TradeRaw {
                        raw_json: raw_s.to_string(),
                        hl_time: None,
                        hl_tid: None,
                    },
                });
            }
        }
        return Ok(WsParsed::Updates {
            updates,
            hl_trades_first_coin: None,
        });
    }
    if !kind.ends_with("/order_book") {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    }
    let ob = m.order_book.unwrap_or(LighterBook {
        bids: None,
        asks: None,
        nonce: None,
        begin_nonce: None,
    });
    let bids = ob.bids.map(|l| l.0).unwrap_or_default();
    let asks = ob.asks.map(|l| l.0).unwrap_or_default();
    Ok(WsParsed::Updates {
        updates: vec![FastUpdate {
            channel: Cow::Borrowed("l2Book"),
            coin: coin.into(),
            ex_ts: m.timestamp,
            payload: FastPayload::Book(BookUpdate {
                bid_deltas: vec![],
                ask_deltas: vec![],
                bids,
                asks,
                snapshot: kind == "subscribed/order_book",
                seq: ob.nonce,
                previous: ob.begin_nonce,
                first: None,
            }),
        }],
        hl_trades_first_coin: None,
    })
}

#[derive(Deserialize)]
struct GmoMsg<'a> {
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(borrow)]
    symbol: Option<&'a str>,
    #[serde(default)]
    timestamp: ExTs,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    #[serde(default)]
    bid: OptF64,
    #[serde(default)]
    ask: OptF64,
    #[serde(default)]
    last: OptF64,
    #[serde(borrow)]
    status: Option<&'a RawValue>,
    #[serde(borrow)]
    via: Option<&'a str>,
    #[serde(default)]
    bids: Option<PriceSizeLevels>,
    #[serde(default)]
    asks: Option<PriceSizeLevels>,
}

fn parse_gmo(text: &str, need_summary: bool) -> Result<WsParsed, serde_json::Error> {
    let m: GmoMsg<'_> = serde_json::from_str(text)?;
    if let Some(e) = m.error {
        return Ok(WsParsed::GmoError(e.get().to_string()));
    }
    let ch = m.channel.unwrap_or("");
    let sym = m.symbol.unwrap_or("");
    match ch {
        "orderbooks" => {
            let bids = m.bids.map(|l| l.0).unwrap_or_default();
            let asks = m.asks.map(|l| l.0).unwrap_or_default();
            let summary = if need_summary {
                gmo::book_summary_from_levels(
                    &bids,
                    &asks,
                    m.symbol,
                    &m.timestamp.to_value(),
                    m.via.unwrap_or("ws"),
                )
            } else {
                None
            };
            let update = FastUpdate {
                channel: Cow::Borrowed("l2Book"),
                coin: sym.into(),
                ex_ts: m.timestamp,
                payload: FastPayload::Book(BookUpdate {
                    bid_deltas: vec![],
                    ask_deltas: vec![],
                    bids,
                    asks,
                    snapshot: true,
                    seq: None,
                    previous: None,
                    first: None,
                }),
            };
            Ok(WsParsed::GmoOrderbook { summary, update })
        }
        "ticker" => {
            let (Some(b), Some(a)) = (m.bid.0, m.ask.0) else {
                return Ok(WsParsed::Updates {
                    updates: vec![],
                    hl_trades_first_coin: None,
                });
            };
            if b <= 0. || a <= 0. {
                return Ok(WsParsed::Updates {
                    updates: vec![],
                    hl_trades_first_coin: None,
                });
            }
            Ok(WsParsed::Updates {
                updates: vec![FastUpdate {
                    channel: Cow::Borrowed("bbo"),
                    coin: sym.into(),
                    ex_ts: m.timestamp,
                    payload: FastPayload::Bbo {
                        bid: Some((b, 0.0)),
                        ask: Some((a, 0.0)),
                        gmo_extra: Some(GmoTickerExtra {
                            last: m.last.0,
                            status_raw: m.status.map(|r| r.get().to_string()),
                            via: m.via.unwrap_or("ws").to_string(),
                        }),
                    },
                }],
                hl_trades_first_coin: None,
            })
        }
        "trades" => Ok(WsParsed::Updates {
            updates: vec![FastUpdate {
                channel: Cow::Borrowed("trades"),
                coin: sym.into(),
                ex_ts: m.timestamp,
                payload: FastPayload::TradeRaw {
                    raw_json: text.to_string(),
                    hl_time: None,
                    hl_tid: None,
                },
            }],
            hl_trades_first_coin: None,
        }),
        _ => Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        }),
    }
}

#[derive(Deserialize)]
struct ExtLevel {
    #[serde(default)]
    p: OptF64,
    #[serde(default)]
    c: OptF64,
    #[serde(default)]
    q: OptF64,
}

#[derive(Deserialize)]
struct ExtBookData {
    #[serde(default)]
    b: Option<Vec<ExtLevel>>,
    #[serde(default)]
    a: Option<Vec<ExtLevel>>,
}

#[derive(Deserialize)]
struct ExtMsg<'a> {
    #[serde(rename = "type", borrow)]
    kind: Option<&'a str>,
    seq: Option<u64>,
    #[serde(default)]
    ts: ExTs,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

type PriceLevels = Vec<(f64, f64)>;

fn split_ext_levels(rows: Vec<ExtLevel>, snapshot: bool) -> (PriceLevels, PriceLevels) {
    let mut absolute = Vec::new();
    let mut relative = Vec::new();
    for row in rows {
        let Some(p) = row.p.0.filter(|p| *p > 0.) else {
            continue;
        };
        if let Some(c) = row.c.0 {
            if c >= 0. {
                absolute.push((p, c));
            }
        } else if let Some(q) = row.q.0 {
            if snapshot {
                if q >= 0. {
                    absolute.push((p, q));
                }
            } else {
                relative.push((p, q));
            }
        }
    }
    (absolute, relative)
}

fn parse_extended(coin: &str, channel: &str, text: &str) -> Result<WsParsed, serde_json::Error> {
    let m: ExtMsg<'_> = serde_json::from_str(text)?;
    if channel == "publicTrades" {
        let mut updates = Vec::new();
        if let Some(d) = m.data {
            if let Ok(arr) = serde_json::from_str::<Vec<&RawValue>>(d.get()) {
                updates.reserve(arr.len());
                for t in arr {
                    updates.push(FastUpdate {
                        channel: Cow::Borrowed("trades"),
                        coin: coin.into(),
                        ex_ts: m.ts.clone(),
                        payload: FastPayload::TradeRaw {
                            raw_json: t.get().to_string(),
                            hl_time: None,
                            hl_tid: None,
                        },
                    });
                }
            }
        }
        return Ok(WsParsed::Updates {
            updates,
            hl_trades_first_coin: None,
        });
    }
    let kind = m.kind.unwrap_or("");
    if kind != "SNAPSHOT" && kind != "DELTA" {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    }
    let snapshot = kind == "SNAPSHOT";
    let d: ExtBookData = match m.data {
        Some(raw) => serde_json::from_str(raw.get()).unwrap_or(ExtBookData { b: None, a: None }),
        None => ExtBookData { b: None, a: None },
    };
    let (bids, bid_deltas) = split_ext_levels(d.b.unwrap_or_default(), snapshot);
    let (asks, ask_deltas) = split_ext_levels(d.a.unwrap_or_default(), snapshot);
    Ok(WsParsed::Updates {
        updates: vec![FastUpdate {
            channel: Cow::Borrowed("l2Book"),
            coin: coin.into(),
            ex_ts: m.ts,
            payload: FastPayload::Book(BookUpdate {
                bids,
                asks,
                bid_deltas,
                ask_deltas,
                snapshot,
                seq: m.seq,
                previous: m.seq.and_then(|s| s.checked_sub(1)),
                first: None,
            }),
        }],
        hl_trades_first_coin: None,
    })
}

#[derive(Deserialize)]
struct BfEnvelope<'a> {
    #[serde(borrow)]
    method: Option<&'a str>,
    #[serde(borrow)]
    params: Option<BfParams<'a>>,
}

#[derive(Deserialize)]
struct BfParams<'a> {
    #[serde(borrow)]
    channel: Option<&'a str>,
    #[serde(borrow)]
    message: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BfBoard {
    #[serde(default)]
    bids: Option<PriceSizeLevels>,
    #[serde(default)]
    asks: Option<PriceSizeLevels>,
}

#[derive(Deserialize)]
struct BfTicker<'a> {
    #[serde(borrow)]
    product_code: Option<&'a str>,
    #[serde(default)]
    timestamp: ExTs,
    #[serde(default)]
    best_bid: OptF64,
    #[serde(default)]
    best_ask: OptF64,
    #[serde(default)]
    best_bid_size: OptF64,
    #[serde(default)]
    best_ask_size: OptF64,
}

#[derive(Deserialize)]
struct BfExecTs {
    #[serde(default)]
    exec_date: ExTs,
}

fn parse_bitflyer(text: &str) -> Result<WsParsed, serde_json::Error> {
    let env: BfEnvelope<'_> = serde_json::from_str(text)?;
    if env.method != Some("channelMessage") {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    }
    let Some(params) = env.params else {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    };
    let (Some(ch), Some(msg_raw)) = (params.channel, params.message) else {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    };
    let ms = msg_raw.get();
    if let Some(coin) = ch.strip_prefix("lightning_board_snapshot_") {
        if coin.is_empty() {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        let b: BfBoard = serde_json::from_str(ms)?;
        return Ok(WsParsed::Updates {
            updates: vec![FastUpdate {
                channel: Cow::Borrowed("l2Book"),
                coin: coin.into(),
                ex_ts: ExTs::Null,
                payload: FastPayload::Book(BookUpdate {
                    bids: b.bids.map(|l| l.0).unwrap_or_default(),
                    asks: b.asks.map(|l| l.0).unwrap_or_default(),
                    bid_deltas: vec![],
                    ask_deltas: vec![],
                    snapshot: true,
                    seq: None,
                    previous: None,
                    first: None,
                }),
            }],
            hl_trades_first_coin: None,
        });
    }
    if let Some(coin) = ch.strip_prefix("lightning_board_") {
        if coin.is_empty() {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        let b: BfBoard = serde_json::from_str(ms)?;
        return Ok(WsParsed::Updates {
            updates: vec![FastUpdate {
                channel: Cow::Borrowed("l2Book"),
                coin: coin.into(),
                ex_ts: ExTs::Null,
                payload: FastPayload::Book(BookUpdate {
                    bids: b.bids.map(|l| l.0).unwrap_or_default(),
                    asks: b.asks.map(|l| l.0).unwrap_or_default(),
                    bid_deltas: vec![],
                    ask_deltas: vec![],
                    snapshot: false,
                    seq: None,
                    previous: None,
                    first: None,
                }),
            }],
            hl_trades_first_coin: None,
        });
    }
    if let Some(coin_from_ch) = ch.strip_prefix("lightning_ticker_") {
        let t: BfTicker<'_> = serde_json::from_str(ms)?;
        let coin = t
            .product_code
            .filter(|s| !s.is_empty())
            .unwrap_or(coin_from_ch);
        if coin.is_empty() {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        let bid = t.best_bid.0.filter(|p| *p > 0.).and_then(|p| {
            t.best_bid_size
                .0
                .or(Some(0.))
                .filter(|q| *q >= 0.)
                .map(|q| (p, q))
        });
        let ask = t.best_ask.0.filter(|p| *p > 0.).and_then(|p| {
            t.best_ask_size
                .0
                .or(Some(0.))
                .filter(|q| *q >= 0.)
                .map(|q| (p, q))
        });
        if bid.is_none() && ask.is_none() {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        return Ok(WsParsed::Updates {
            updates: vec![FastUpdate {
                channel: Cow::Borrowed("bbo"),
                coin: coin.into(),
                ex_ts: t.timestamp,
                payload: FastPayload::Bbo {
                    bid,
                    ask,
                    gmo_extra: None,
                },
            }],
            hl_trades_first_coin: None,
        });
    }
    if let Some(coin) = ch.strip_prefix("lightning_executions_") {
        if coin.is_empty() {
            return Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            });
        }
        let arr: Vec<&RawValue> = match serde_json::from_str(ms) {
            Ok(a) => a,
            Err(_) => {
                return Ok(WsParsed::Updates {
                    updates: vec![],
                    hl_trades_first_coin: None,
                })
            }
        };
        let mut updates = Vec::with_capacity(arr.len());
        for item in arr {
            let raw_s = item.get();
            let meta: BfExecTs = serde_json::from_str(raw_s)?;
            updates.push(FastUpdate {
                channel: Cow::Borrowed("trades"),
                coin: coin.into(),
                ex_ts: meta.exec_date,
                payload: FastPayload::TradeRaw {
                    raw_json: raw_s.to_string(),
                    hl_time: None,
                    hl_tid: None,
                },
            });
        }
        return Ok(WsParsed::Updates {
            updates,
            hl_trades_first_coin: None,
        });
    }
    Ok(WsParsed::Updates {
        updates: vec![],
        hl_trades_first_coin: None,
    })
}

#[derive(Deserialize)]
struct CcBookBody {
    #[serde(default)]
    bids: Option<PairLevels>,
    #[serde(default)]
    asks: Option<PairLevels>,
    #[serde(default)]
    last_update_at: ExTs,
}

fn parse_coincheck(text: &str) -> Result<WsParsed, serde_json::Error> {
    if !text.trim_start().starts_with('[') {
        let _: Value = serde_json::from_str(text)?;
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    }
    let arr: Vec<&RawValue> = serde_json::from_str(text)?;
    let Some(first) = arr.first() else {
        return Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        });
    };
    match first.get().trim_start().as_bytes().first() {
        Some(b'"') => {
            if arr.len() < 2 {
                return Ok(WsParsed::Updates {
                    updates: vec![],
                    hl_trades_first_coin: None,
                });
            }
            let pair: &str = serde_json::from_str(first.get())?;
            let coin = pair.to_lowercase();
            if coin.is_empty() {
                return Ok(WsParsed::Updates {
                    updates: vec![],
                    hl_trades_first_coin: None,
                });
            }
            let body: CcBookBody = serde_json::from_str(arr[1].get())?;
            Ok(WsParsed::Updates {
                updates: vec![FastUpdate {
                    channel: Cow::Borrowed("l2Book"),
                    coin,
                    ex_ts: body.last_update_at,
                    payload: FastPayload::Book(BookUpdate {
                        bids: body.bids.map(|l| l.0).unwrap_or_default(),
                        asks: body.asks.map(|l| l.0).unwrap_or_default(),
                        bid_deltas: vec![],
                        ask_deltas: vec![],
                        snapshot: false,
                        seq: None,
                        previous: None,
                        first: None,
                    }),
                }],
                hl_trades_first_coin: None,
            })
        }
        Some(b'[') => {
            let mut updates = Vec::with_capacity(arr.len());
            for item in arr {
                let cols: Vec<Value> = serde_json::from_str(item.get())?;
                if let Some((pair, data, ts)) = crate::venues::coincheck::normalize_trade_row(&cols)
                {
                    let raw_json = serde_json::to_string(&data).unwrap_or_else(|_| "null".into());
                    updates.push(FastUpdate {
                        channel: Cow::Borrowed("trades"),
                        coin: pair,
                        ex_ts: ExTs::from_value(ts),
                        payload: FastPayload::TradeRaw {
                            raw_json,
                            hl_time: None,
                            hl_tid: None,
                        },
                    });
                }
            }
            Ok(WsParsed::Updates {
                updates,
                hl_trades_first_coin: None,
            })
        }
        _ => Ok(WsParsed::Updates {
            updates: vec![],
            hl_trades_first_coin: None,
        }),
    }
}

pub(crate) fn parse_ws_text(
    venue: &str,
    coin: &str,
    channel: &str,
    text: &str,
    need_gmo_summary: bool,
) -> Result<WsParsed, serde_json::Error> {
    match venue {
        "hyperliquid" => parse_hl(text),
        "binance_spot" | "binance_fut" => parse_binance(text),
        "lighter" => parse_lighter(text),
        "gmo" => parse_gmo(text, need_gmo_summary),
        "bitflyer" => parse_bitflyer(text),
        "coincheck" => parse_coincheck(text),
        "extended" => parse_extended(coin, channel, text),
        _ => {
            let _: Value = serde_json::from_str(text)?;
            Ok(WsParsed::Updates {
                updates: vec![],
                hl_trades_first_coin: None,
            })
        }
    }
}

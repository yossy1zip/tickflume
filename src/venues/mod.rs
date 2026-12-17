pub mod binance;
pub mod bitflyer;
pub mod coincheck;
pub mod extended;
pub(crate) mod fast_parse;
pub mod gmo;
pub mod hyperliquid;
pub mod lighter;
use crate::{
    config::{TickflumeConfig, VenueConfig},
    ws_manager::WsSessionConfig,
};
use serde_json::{json, Value};
#[derive(Clone, Debug)]
pub struct Update {
    pub channel: String,
    pub coin: String,
    pub data: Value,
    pub ex_ts: Value,
    pub book: Option<BookUpdate>,
}
#[derive(Clone, Debug)]
pub struct BookUpdate {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub bid_deltas: Vec<(f64, f64)>,
    pub ask_deltas: Vec<(f64, f64)>,
    pub snapshot: bool,
    pub seq: Option<u64>,
    pub previous: Option<u64>,
    pub first: Option<u64>,
}
pub fn number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str()?.parse().ok())
        .filter(|v| v.is_finite())
}
pub fn levels(v: &Value, price: &str, size: &str) -> Vec<(f64, f64)> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| {
            let (p, q) = if r.is_array() {
                (number(&r[0])?, number(&r[1])?)
            } else {
                (number(&r[price])?, number(&r[size])?)
            };
            (p > 0. && q >= 0.).then_some((p, q))
        })
        .collect()
}
pub fn update(channel: &str, coin: &str, data: Value, ex_ts: Value) -> Update {
    Update {
        channel: channel.into(),
        coin: coin.into(),
        data,
        ex_ts,
        book: None,
    }
}
pub fn normalize(venue: &str, coin: &str, channel: &str, msg: &Value) -> Vec<Update> {
    match venue {
        "hyperliquid" => hyperliquid::normalize(msg),
        "binance_spot" | "binance_fut" => binance::normalize(msg),
        "extended" => extended::normalize(coin, channel, msg),
        "lighter" => lighter::normalize(msg),
        "gmo" => gmo::normalize(msg),
        "bitflyer" => bitflyer::normalize(msg),
        "coincheck" => coincheck::normalize(msg),
        _ => vec![],
    }
}
/// Discover all perp dex names via Hyperliquid's public `perpDexs` info query so `allMids`
/// new-listing detection covers every dex. Falls back to the configured dex list on error/timeout.
async fn hl_perp_dex_names(http: &reqwest::Client, info_url: &str) -> Vec<String> {
    let fut = async {
        let resp = http
            .post(info_url)
            .json(&json!({"type":"perpDexs"}))
            .send()
            .await?
            .error_for_status()?;
        let v: Value = resp.json().await?;
        Ok::<_, reqwest::Error>(v)
    };
    match tokio::time::timeout(std::time::Duration::from_secs(5), fut).await {
        Ok(Ok(v)) => hyperliquid::perp_dex_names(&v),
        _ => vec![],
    }
}

pub async fn sessions(
    cfg: &TickflumeConfig,
) -> Result<Vec<WsSessionConfig>, Box<dyn std::error::Error>> {
    let mut out = vec![];
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    for v in &cfg.venues {
        let url = if v.url.is_empty() {
            match v.venue.as_str() {
                "hyperliquid" => "wss://api.hyperliquid.xyz/ws",
                "binance_spot" => "wss://stream.binance.com:9443/stream",
                "binance_fut" => "wss://fstream.binance.com/stream",
                "extended" => "wss://api.starknet.extended.exchange/stream.extended.exchange/v1",
                "lighter" => "wss://mainnet.zklighter.elliot.ai/stream",
                "gmo" => "wss://api.coin.z.com/ws/public/v1",
                "bitflyer" => bitflyer::WS_URL,
                "coincheck" => coincheck::WS_URL,
                _ => return Err("unknown venue".into()),
            }
            .to_string()
        } else {
            v.url.clone()
        };
        match v.venue.as_str() {
            "hyperliquid" => {
                let mut mids_dexes = v.dexes.clone();
                for d in hl_perp_dex_names(&http, &cfg.hl_info_url).await {
                    if !mids_dexes.contains(&d) {
                        mids_dexes.push(d);
                    }
                }
                let subs =
                    hyperliquid::subscriptions_with_mids_dexes(v, cfg.user.as_deref(), &mids_dexes);
                for group in hyperliquid::distribute(subs, &cfg.hl)? {
                    out.push(WsSessionConfig::new(v, url.clone(), group, &cfg.hl));
                }
            }
            "binance_spot" | "binance_fut" => {
                for coins in v.coins.chunks(66) {
                    let mut part = v.clone();
                    part.coins = coins.to_vec();
                    out.push(WsSessionConfig::new(
                        &part,
                        url.clone(),
                        binance::subscriptions(coins),
                        &cfg.hl,
                    ));
                }
            }
            "extended" => {
                for coin in &v.coins {
                    for channel in ["orderbooks", "publicTrades"] {
                        let mut s = WsSessionConfig::new(
                            v,
                            format!("{url}/{channel}/{coin}"),
                            vec![],
                            &cfg.hl,
                        );
                        s.coin = coin.clone();
                        s.channel = channel.into();
                        out.push(s);
                    }
                }
            }
            "lighter" => {
                let meta_url = if v.metadata_url.is_empty() {
                    "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
                } else {
                    &v.metadata_url
                };
                let meta: Value = http
                    .get(meta_url)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                // Lighter limits subscriptions per connection (100), so split symbols into groups
                // of LIGHTER_COINS_PER_CONN (2 subscriptions each: order_book + trade). Record
                // metadata only once on the first session.
                for (k, (subs, ids, coins)) in
                    lighter::groups(&meta, &v.coins)?.into_iter().enumerate()
                {
                    let mut part = v.clone();
                    part.coins = coins;
                    let mut s = WsSessionConfig::new(&part, url.clone(), subs, &cfg.hl);
                    s.market_ids = ids;
                    if k == 0 {
                        s.metadata = Some(meta.clone());
                    }
                    out.push(s);
                }
            }
            "gmo" => {
                // When `coins` is empty, discover all public symbols; default channel is `ticker`.
                let mut part = v.clone();
                if part.coins.is_empty() {
                    part.coins = gmo::symbols_or_cached(&http).await;
                }
                let chans = gmo::channels(&v.channels);
                let subs = gmo::subscriptions_for(&part.coins, &chans);
                out.push(WsSessionConfig::new(&part, url.clone(), subs, &cfg.hl));
                // Optional redundant orderbook connections (not recorded to avoid duplicate archive frames).
                if chans.iter().any(|c| c == "orderbooks") {
                    for _ in 1..v.book_conns {
                        let mut s = WsSessionConfig::new(
                            &part,
                            url.clone(),
                            gmo::subscriptions_for(&part.coins, &["orderbooks".into()]),
                            &cfg.hl,
                        );
                        s.record = false;
                        out.push(s);
                    }
                }
            }
            "bitflyer" => {
                let chans = bitflyer::channels(&v.channels);
                let subs = bitflyer::subscriptions_for(&v.coins, &chans);
                out.push(WsSessionConfig::new(v, url.clone(), subs, &cfg.hl));
            }
            "coincheck" => {
                let mut part = v.clone();
                part.coins = v.coins.iter().map(|c| c.to_lowercase()).collect();
                let chans = coincheck::channels(&v.channels);
                let subs = coincheck::subscriptions_for(&part.coins, &chans);
                out.push(WsSessionConfig::new(&part, url.clone(), subs, &cfg.hl));
            }
            _ => unreachable!(),
        }
    }
    let hl: Vec<_> = out.iter().filter(|s| s.venue == "hyperliquid").collect();
    if hl.len() > cfg.hl.max_connections
        || hl.iter().map(|s| s.subscriptions.len()).sum::<usize>() > cfg.hl.max_subscriptions
    {
        return Err("aggregate HL limit".into());
    }
    for (i, s) in out.iter_mut().enumerate() {
        s.id = format!("{}:{i}", s.venue);
    }
    Ok(out)
}

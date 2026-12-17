use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
#[derive(Default)]
pub struct HostRateBudget {
    events: VecDeque<(f64, u64)>,
    reservations: HashMap<String, (f64, u64)>,
    cooldown: f64,
    consecutive: u32,
    next: u64,
}
impl HostRateBudget {
    fn trim(&mut self, now: f64) {
        self.events.retain(|e| e.0 + 60. > now);
        self.reservations.retain(|_, e| e.0 + 60. > now);
    }
    pub fn acquire(
        &mut self,
        weight: u64,
        tier: usize,
        reserve: u64,
        now: f64,
    ) -> Result<Value, &'static str> {
        let ceiling = *[1050u64, 900, 780, 600, 420].get(tier).ok_or("priority")?;
        if weight == 0 || weight.saturating_add(reserve) > ceiling {
            return Err("weight");
        }
        self.trim(now);
        let used: u64 = self.events.iter().map(|e| e.1).sum();
        let reserved: u64 = self.reservations.values().map(|e| e.1).sum();
        let cooldown_wait = if self.cooldown > 0. {
            (self.cooldown
                + if tier >= 3 {
                    15.
                } else if tier == 2 {
                    5.
                } else {
                    0.
                }
                - now)
                .max(0.)
        } else {
            0.
        };
        let mut events: Vec<_> = self
            .events
            .iter()
            .chain(self.reservations.values())
            .copied()
            .collect();
        events.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut remaining = used + reserved;
        let mut wait: f64 = 0.;
        for (stamp, charge) in events {
            if remaining + weight + reserve <= ceiling {
                break;
            }
            remaining -= charge;
            wait = (stamp + 60. - now).max(0.);
        }
        let allowed = cooldown_wait == 0. && used + reserved + weight + reserve <= ceiling;
        let mut rid = None;
        if allowed {
            self.events.push_back((now, weight));
            if reserve > 0 {
                self.next += 1;
                let id = self.next.to_string();
                self.reservations.insert(id.clone(), (now, reserve));
                rid = Some(id);
            }
        }
        Ok(
            json!({"allowed":allowed,"wait_s":wait.max(cooldown_wait),"used_1m":used + if allowed {weight} else {0}, "ceiling":ceiling,"reservation_id":rid,"cooldown_until":self.cooldown,"reason":if allowed {"allowed"} else if cooldown_wait>0. {"cooldown"} else {"weight"}}),
        )
    }
    pub fn extra(&mut self, weight: u64, id: Option<&str>, now: f64) -> u64 {
        self.trim(now);
        if let Some(id) = id {
            self.reservations.remove(id);
        }
        if weight > 0 {
            self.events.push_back((now, weight));
        }
        self.events.iter().map(|e| e.1).sum()
    }
    pub fn report_429(&mut self, retry: Option<&Value>, now: f64) -> f64 {
        let delay = retry
            .and_then(|v| {
                v.as_f64().or_else(|| {
                    v.as_str().and_then(|s| {
                        s.parse::<f64>().ok().or_else(|| {
                            httpdate::parse_http_date(s).ok().map(|t| {
                                t.duration_since(std::time::UNIX_EPOCH)
                                    .unwrap_or_default()
                                    .as_secs_f64()
                                    - now
                            })
                        })
                    })
                })
            })
            .filter(|d| d.is_finite())
            .unwrap_or_else(|| {
                let b = (2_f64.powi(self.consecutive.min(5) as i32) * 2.).min(60.);
                b * (1. + rand::random::<f64>() * 0.25)
            })
            .max(0.);
        self.consecutive = self.consecutive.saturating_add(1);
        self.cooldown = self.cooldown.max(now + delay);
        self.cooldown - now
    }
    pub fn success(&mut self) {
        self.consecutive = 0;
    }
    pub fn status(&mut self, now: f64) -> Value {
        self.trim(now);
        json!({"used_1m":self.events.iter().map(|e|e.1).sum::<u64>(),"cooldown_until":self.cooldown,"consecutive_429":self.consecutive,"hard_cap":1050})
    }
}

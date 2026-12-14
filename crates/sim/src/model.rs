//! Reference model and read checker (CLAUDE.md §6.4).
//!
//! Every write puts a value unique to it, so a read tells us exactly which
//! write it saw. Time here is a logical event counter: every invocation and
//! completion gets the next number, so "A finished before B started" is
//! exact.
//!
//! A write's *effective ack* is when it was acknowledged, or when a read
//! first returned its value (it must have happened by then), whichever is
//! first. Writes whose outcome is unknown (crash, error, still in flight)
//! have none: they may take effect late or never ("maybe" writes).
//!
//! **Read rule.** A read of key `k` invoked at `r_inv`, completed at
//! `r_end`, may return the value of write `X` only if
//! - `X` was invoked before `r_end`, and
//! - no write `Y` of `k` that is known to come after `X` was effectively
//!   acked before `r_inv` (that would make `X` definitely overwritten
//!   before the read started). `Y` is known to come after `X` if it was
//!   invoked after `X`'s effective ack (real time), or if a read returned
//!   `X` and ended before another read, which returned `Y`, began (the
//!   observation order).
//!
//! An absent value is the initial state (acked at time 0) or any delete.
//! This is a necessary condition of a linearizable register, so it has no
//! false positives on a correct engine. It catches lost acknowledged
//! writes (an older value or `None` after the ack), phantoms (a value
//! nobody wrote), and a "maybe" write that was observed and later
//! disappears (the observation counts as its ack).

use std::collections::BTreeMap;

pub type Time = u64;

#[derive(Clone, Debug)]
struct Write {
    /// `None`: a delete.
    value: Option<String>,
    invoke: Time,
    /// Effective ack.
    ack: Option<Time>,
    /// Earliest end of a read that returned this write.
    first_seen_end: Option<Time>,
    /// Latest start of a read that returned this write.
    last_seen_start: Option<Time>,
}

#[derive(Default)]
pub struct Model {
    clock: Time,
    /// Per key, every write ever invoked (index 0: the initial absence).
    keys: BTreeMap<String, Vec<Write>>,
    /// value -> (key, index) for writes with values.
    by_value: BTreeMap<String, (String, usize)>,
}

/// Identifies a write for later completion.
#[derive(Clone, Debug)]
pub struct WriteId {
    key: String,
    index: usize,
}

impl Model {
    pub fn tick(&mut self) -> Time {
        self.clock += 1;
        self.clock
    }

    fn writes(&mut self, key: &str) -> &mut Vec<Write> {
        self.keys.entry(key.to_owned()).or_insert_with(|| {
            vec![Write {
                value: None,
                invoke: 0,
                ack: Some(0),
                first_seen_end: None,
                last_seen_start: None,
            }]
        })
    }

    /// A put (`Some`) or delete (`None`) is invoked now.
    pub fn invoke_write(&mut self, key: &str, value: Option<String>) -> WriteId {
        let t = self.tick();
        let w = self.writes(key);
        w.push(Write {
            value: value.clone(),
            invoke: t,
            ack: None,
            first_seen_end: None,
            last_seen_start: None,
        });
        let index = w.len() - 1;
        if let Some(v) = value {
            self.by_value.insert(v, (key.to_owned(), index));
        }
        WriteId {
            key: key.to_owned(),
            index,
        }
    }

    /// The write was acknowledged now.
    pub fn ack_write(&mut self, id: &WriteId) {
        let t = self.tick();
        if let Some(w) = self.keys.get_mut(&id.key).and_then(|v| v.get_mut(id.index)) {
            w.ack = Some(w.ack.map_or(t, |a| a.min(t)));
        }
    }

    /// Checks one read; on success, records what it observed. `r_inv` comes
    /// from [`Model::tick`] at invocation; the completion is ticked here.
    pub fn read(&mut self, key: &str, r_inv: Time, got: Option<&str>) -> Result<(), String> {
        let r_end = self.tick();
        let writes = self.writes(key).clone();
        let candidates: Vec<usize> = match got {
            Some(v) => match self.by_value.get(v) {
                Some((k, i)) if k == key => vec![*i],
                Some((k, _)) => {
                    return Err(format!(
                        "read {key} returned {v:?}, which was written to {k}"
                    ));
                }
                None => {
                    return Err(format!(
                        "read {key} returned {v:?}, which nobody wrote (phantom)"
                    ));
                }
            },
            None => writes
                .iter()
                .enumerate()
                .filter(|(_, w)| w.value.is_none())
                .map(|(i, _)| i)
                .collect(),
        };
        let after = |x: &Write, y: &Write| -> bool {
            x.ack.is_some_and(|xa| y.invoke > xa)
                || x.first_seen_end
                    .zip(y.last_seen_start)
                    .is_some_and(|(xe, ys)| xe < ys)
        };
        let overwritten_before_read = |i: usize| -> Option<usize> {
            let x = &writes[i];
            (0..writes.len()).find(|&j| {
                let y = &writes[j];
                j != i && y.ack.is_some_and(|ya| ya < r_inv) && after(x, y)
            })
        };
        let mut why = Vec::new();
        let mut valid = Vec::new();
        for i in candidates {
            let x = &writes[i];
            if x.invoke >= r_end {
                why.push(format!("write #{i} was invoked after the read ended"));
                continue;
            }
            match overwritten_before_read(i) {
                Some(y) => why.push(format!(
                    "write #{i} ({:?}, acked t{}) was overwritten by #{y} ({:?}, invoked t{}, acked t{}) before the read (t{r_inv})",
                    x.value,
                    x.ack.unwrap_or(0),
                    writes[y].value,
                    writes[y].invoke,
                    writes[y].ack.unwrap_or(0),
                )),
                None => valid.push(i),
            }
        }
        // Record the observation only when it is unambiguous (an absent
        // value may be any of several deletes): a wrong attribution could
        // turn into a false positive later.
        if let [i] = valid[..] {
            if let Some(w) = self.keys.get_mut(key).and_then(|v| v.get_mut(i)) {
                w.ack = Some(w.ack.map_or(r_end, |a| a.min(r_end)));
                w.first_seen_end = Some(w.first_seen_end.map_or(r_end, |e| e.min(r_end)));
                w.last_seen_start = Some(w.last_seen_start.map_or(r_inv, |s| s.max(r_inv)));
            }
        }
        if !valid.is_empty() {
            return Ok(());
        }
        Err(format!(
            "read {key} at t{r_inv}..t{r_end} returned {got:?}: {}",
            if why.is_empty() {
                "no candidate write".to_owned()
            } else {
                why.join("; ")
            }
        ))
    }

    /// Only the "no phantom" part, for reads allowed to be stale (zombie
    /// writers, replicas).
    pub fn read_no_phantom(&self, key: &str, got: Option<&str>) -> Result<(), String> {
        match got {
            None => Ok(()),
            Some(v) => match self.by_value.get(v) {
                Some((k, _)) if k == key => Ok(()),
                Some((k, _)) => Err(format!("read {key} returned {v:?}, written to {k}")),
                None => Err(format!(
                    "read {key} returned {v:?}, which nobody wrote (phantom)"
                )),
            },
        }
    }

    pub fn acked_writes(&self) -> usize {
        self.keys
            .values()
            .flat_map(|v| v.iter().skip(1))
            .filter(|w| w.ack.is_some())
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_acked_write_is_caught() {
        let mut m = Model::default();
        let w = m.invoke_write("k", Some("a".into()));
        m.ack_write(&w);
        let r = m.tick();
        assert!(m.read("k", r, None).is_err(), "acked write lost");
        let r = m.tick();
        assert!(m.read("k", r, Some("a")).is_ok());
    }

    #[test]
    fn concurrent_and_maybe_writes_are_allowed_either_way() {
        let mut m = Model::default();
        let a = m.invoke_write("k", Some("a".into()));
        let _b = m.invoke_write("k", Some("b".into())); // never acked
        m.ack_write(&a);
        let r = m.tick();
        assert!(m.read("k", r, Some("a")).is_ok());
        let r = m.tick();
        assert!(
            m.read("k", r, Some("b")).is_ok(),
            "the maybe write may land"
        );
        // Once b was seen, a must not come back.
        let r = m.tick();
        assert!(m.read("k", r, Some("a")).is_err());
    }

    #[test]
    fn an_observed_maybe_write_must_not_vanish() {
        let mut m = Model::default();
        let a = m.invoke_write("k", Some("a".into()));
        m.ack_write(&a);
        let _b = m.invoke_write("k", Some("b".into()));
        let r = m.tick();
        assert!(m.read("k", r, Some("b")).is_ok());
        let r = m.tick();
        assert!(
            m.read("k", r, Some("a")).is_err(),
            "b was observed, then lost"
        );
    }

    #[test]
    fn phantoms_and_cross_key_values_are_caught() {
        let mut m = Model::default();
        let r = m.tick();
        assert!(m.read("k", r, Some("zzz")).is_err());
        let w = m.invoke_write("j", Some("x".into()));
        m.ack_write(&w);
        let r = m.tick();
        assert!(m.read("k", r, Some("x")).is_err());
        assert!(m.read_no_phantom("k", Some("x")).is_err());
        assert!(m.read_no_phantom("j", Some("x")).is_ok());
    }

    #[test]
    fn a_delete_acked_before_the_read_hides_older_values() {
        let mut m = Model::default();
        let a = m.invoke_write("k", Some("a".into()));
        m.ack_write(&a);
        let d = m.invoke_write("k", None);
        m.ack_write(&d);
        let r = m.tick();
        assert!(m.read("k", r, Some("a")).is_err());
        let r = m.tick();
        assert!(m.read("k", r, None).is_ok());
    }
}

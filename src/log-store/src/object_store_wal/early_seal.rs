// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Decides from the traffic whether durable batches seal before the flush
//! interval ends.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// How often [`EarlySealPolicy::tick`] is called.
pub(crate) const TICK: Duration = Duration::from_millis(100);

/// Ticks in each half of a pair of a test. At two seconds, requests that come
/// in a burst each second do not make one half unlike the other.
const HALF_TICKS: usize = 20;
/// Ticks by which the count of a half lags its sealing. Requests that the
/// sealing of a half held up at the writers arrive after it and count for it.
const LAG_TICKS: usize = 2;
/// The capped count takes each tick for at most this many times the median
/// bytes per second of the ticks of its half that brought bytes.
const LARGE_TICK: f64 = 4.0;
/// A count wins a pair when by it the half with early sealing brought more
/// than this many times the bytes per second of the other half.
const PAIR_GAIN: f64 = 1.15;
/// Lost pairs at which a count is out of a test.
const MAX_LOSSES: u32 = 2;
/// Pairs a count has to win for a test to start early sealing. When the order
/// of the halves changes nothing in what the ticks see, a count gets there
/// with a probability of at most 1/8, and either of the two with at most 1/4.
const START_WINS: u32 = 3;
/// Pairs the count that started early sealing has to win for a test to keep
/// it on.
const KEEP_WINS: u32 = 1;
/// How long early sealing stays on before it is tested again. Each test that
/// keeps it on doubles the time, up to [`MAX_HOLD`].
const HOLD: Duration = Duration::from_secs(8);
const MAX_HOLD: Duration = Duration::from_secs(64);
/// How long after early sealing ended it is tested again. Each test that does
/// not start it doubles the time, up to [`MAX_TEST_PERIOD`].
const TEST_PERIOD: Duration = Duration::from_secs(8);
const MAX_TEST_PERIOD: Duration = Duration::from_secs(64);

/// Watching looks at the last `WATCH_WINDOW` ticks, and at twice as many again
/// and again up to [`MAX_WATCH_WINDOW`], which is also how many ticks it keeps.
const WATCH_WINDOW: usize = 20;
const MAX_WATCH_WINDOW: usize = 160;
/// Watching shows waiting writers when bytes come at less than this many times
/// the rate while sealed entries wait as while none do. Writers that send at
/// times of their own are at one.
const WATCH_RATIO: f64 = 0.85;
/// Standard errors by which the ratio has to be under [`WATCH_RATIO`].
const WATCH_SURE: f64 = 2.0;
/// Ticks' worth of bytes that would have come while sealed entries waited, had
/// they come at the rate they did while none waited. With fewer, watching
/// shows nothing: that none came may be chance.
const WATCH_EVIDENCE: f64 = 9.0;
/// While watching shows waiting writers, the next test comes after this
/// fraction of the test period, but not sooner than [`TEST_PERIOD`].
const WATCH_SOONER: u32 = 4;

/// Time passed and bytes appended, split by whether sealed entries waited for
/// their acknowledgement.
#[derive(Clone, Copy, Default)]
struct WaitSpan {
    waiting: Duration,
    waiting_bytes: u64,
    idle: Duration,
    idle_bytes: u64,
}

impl WaitSpan {
    fn add(&mut self, other: &WaitSpan) {
        self.waiting += other.waiting;
        self.waiting_bytes += other.waiting_bytes;
        self.idle += other.idle;
        self.idle_bytes += other.idle_bytes;
    }

    /// The bytes per second while sealed entries waited over the bytes per
    /// second while none did.
    fn ratio(&self) -> f64 {
        (self.waiting_bytes as f64 * self.idle.as_secs_f64())
            / (self.idle_bytes as f64 * self.waiting.as_secs_f64())
    }
}

/// The time and the bytes of each tick of one half of a pair.
#[derive(Clone, Copy, Default)]
struct Half {
    ticks: [(Duration, u64); HALF_TICKS],
    len: usize,
}

impl Half {
    fn add(&mut self, tick: &WaitSpan) {
        self.ticks[self.len] = (
            tick.waiting + tick.idle,
            tick.waiting_bytes + tick.idle_bytes,
        );
        self.len += 1;
    }

    fn bytes(&self) -> u64 {
        self.ticks.iter().map(|(_, bytes)| bytes).sum()
    }

    /// Returns the bytes per second by both counts of [`Test::tallies`], each
    /// without the time and the bytes of the tick that brought the most bytes.
    fn bytes_per_second(&self) -> [f64; 2] {
        let seconds = |time: Duration| time.as_secs_f64().max(f64::MIN_POSITIVE);
        let mut rates = self.ticks.map(|(time, bytes)| bytes as f64 / seconds(time));
        rates.sort_by(f64::total_cmp);
        let brought = &rates[rates.partition_point(|rate| *rate == 0.0)..];
        let large = match brought.len() {
            0 => f64::INFINITY,
            len => LARGE_TICK * (brought[(len - 1) / 2] + brought[len / 2]) / 2.0,
        };
        let most = (0..HALF_TICKS).max_by_key(|tick| self.ticks[*tick].1);
        let (mut all_time, mut all_bytes, mut capped) = (0.0, 0.0, 0.0);
        for (tick, (time, bytes)) in self.ticks.into_iter().enumerate() {
            if Some(tick) != most {
                all_time += seconds(time);
                all_bytes += bytes as f64;
                capped += (bytes as f64).min(large * seconds(time));
            }
        }
        [all_bytes / all_time, capped / all_time]
    }
}

/// Pairs that one count of a test has won and lost.
#[derive(Clone, Copy, Default)]
struct Tally {
    wins: u32,
    losses: u32,
}

/// A test in progress, at one of its pairs of halves.
#[derive(Clone, Copy)]
struct Test {
    /// Whether early sealing was on before the test.
    keeps: bool,
    /// The tally of the plain count, the bytes as they came, and that of the
    /// capped count, see [`LARGE_TICK`].
    tallies: [Tally; 2],
    /// Whether the first half of this pair seals early.
    early_first: bool,
    /// Ticks of this pair so far.
    ticks: usize,
    early: Half,
    late: Half,
}

#[derive(Clone, Copy)]
enum State {
    Off,
    On {
        until: Instant,
        /// Index in [`Test::tallies`] of the count that started early sealing.
        count: usize,
    },
    Testing(Test),
}

/// Decides whether durable batches seal early, which can create more objects
/// and raises the throughput only while the writers wait for the WAL.
///
/// The policy compares the throughput with and without early sealing in tests.
/// A test is a series of pairs of halves of [`HALF_TICKS`] ticks: batches seal
/// early in one half and not in the other, in an order drawn for each pair.
/// Each half is counted [`LAG_TICKS`] ticks late. A pair is won when the half
/// with early sealing brought more than [`PAIR_GAIN`] times the bytes per
/// second of the other half.
///
/// Two counts judge every pair and keep separate tallies. The plain count takes
/// the bytes as they came. The capped count limits what a tick counts for, so
/// that a few large requests in one half do not decide it, but it misses bytes
/// that early sealing brings in fewer and larger ticks.
///
/// - Without early sealing, a test comes once per test period. It starts early
///   sealing when a count has won [`START_WINS`] pairs. A count is out when it
///   does not win the first pair, when it has lost [`MAX_LOSSES`] pairs, or at a
///   pair in which by it the half without early sealing brought more than
///   [`PAIR_GAIN`] times the bytes per second. The test ends without early
///   sealing when both counts are out.
/// - With early sealing, a test comes after each hold. Only the count that
///   started early sealing judges it: early sealing stays on when that count
///   wins [`KEEP_WINS`] pairs before it loses [`MAX_LOSSES`], and ends
///   otherwise.
/// - A pair without any bytes ends the test and early sealing with it, and
///   leaves the test period as it is. So does a batch that fails during a
///   test: its bytes were counted when they came.
///
/// Between tests without early sealing the policy watches how bytes arrive. A
/// writer that sends its next request once the last one is answered appends
/// nothing while its entries wait for their acknowledgement, so bytes come
/// slower while sealed entries wait than while none do. While they do by more
/// than chance, see [`writers_wait`](Self::writers_wait), the next test comes
/// [`WATCH_SOONER`] times as soon, but not sooner than after [`TEST_PERIOD`].
pub(crate) struct EarlySealPolicy {
    /// Start of the time not counted yet.
    since: Instant,
    /// Whether sealed entries have waited since then.
    waiting: bool,
    tick: WaitSpan,
    last_append: Instant,
    /// The last ticks without early sealing since the last test, up to
    /// [`MAX_WATCH_WINDOW`].
    recent: VecDeque<WaitSpan>,
    state: State,
    hold: Duration,
    test_period: Duration,
    next_test: Instant,
    /// The orders that pairs take in turn in place of a draw, if any.
    #[cfg(test)]
    orders: VecDeque<bool>,
}

impl EarlySealPolicy {
    /// Creates a policy without early sealing whose first test starts with the
    /// first tick.
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            since: now,
            waiting: false,
            tick: WaitSpan::default(),
            last_append: now,
            recent: VecDeque::with_capacity(MAX_WATCH_WINDOW),
            state: State::Off,
            hold: HOLD,
            test_period: TEST_PERIOD,
            next_test: now,
            #[cfg(test)]
            orders: VecDeque::new(),
        }
    }

    /// Counts the time up to `now`, and notes whether sealed entries wait
    /// from now on.
    pub(crate) fn observe(&mut self, now: Instant, waiting: bool) {
        let elapsed = now.saturating_duration_since(self.since);
        if self.waiting {
            self.tick.waiting += elapsed;
        } else {
            self.tick.idle += elapsed;
        }
        self.since = now;
        self.waiting = waiting;
    }

    /// Counts an append at the time last observed. After a silence of
    /// [`MAX_TEST_PERIOD`] the results of earlier tests are out of date: without
    /// early sealing a new test starts with the next tick, in place of one that
    /// would start early sealing and began in the silence. While early sealing
    /// is on or a test that keeps it runs, both go on as they are.
    pub(crate) fn appended(&mut self, bytes: usize) {
        if self.since.saturating_duration_since(self.last_append) >= MAX_TEST_PERIOD {
            self.test_period = TEST_PERIOD;
            self.next_test = self.since;
            if let State::Testing(Test { keeps: false, .. }) = self.state {
                self.state = State::Off;
            }
        }
        self.last_append = self.since;
        if self.waiting {
            self.tick.waiting_bytes += bytes as u64;
        } else {
            self.tick.idle_bytes += bytes as u64;
        }
    }

    /// Ends a running test at `now`, and early sealing with it, because the
    /// batches not indexed yet failed whose bytes the test has counted. What the
    /// unfinished tick counted is dropped too, so that watching does not see it.
    /// The test period stays as it is.
    pub(crate) fn batch_failed(&mut self, now: Instant) {
        if self.is_testing() {
            self.observe(now, false);
            self.tick = WaitSpan::default();
            self.next_test = now + self.test_period;
            self.state = State::Off;
        }
    }

    /// Closes a tick and decides whether batches seal early during the next.
    pub(crate) fn tick(&mut self, now: Instant) {
        self.observe(now, self.waiting);
        let tick = std::mem::take(&mut self.tick);
        self.state = match self.state {
            State::Off => self.watch(now, tick),
            State::On { until, count } if now >= until => {
                let mut tallies = [Tally {
                    wins: 0,
                    losses: MAX_LOSSES,
                }; 2];
                tallies[count] = Tally::default();
                self.pair(true, tallies)
            }
            State::Testing(test) => self.test(now, test, tick),
            on => on,
        };
    }

    /// Keeps a tick without early sealing and starts a test when one is due,
    /// which is sooner while watching shows waiting writers.
    fn watch(&mut self, now: Instant, tick: WaitSpan) -> State {
        if self.recent.len() == MAX_WATCH_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(tick);
        let sooner = (self.test_period / WATCH_SOONER).max(TEST_PERIOD);
        let due = now >= self.next_test
            || (now + self.test_period >= self.next_test + sooner
                && (0..)
                    .map(|doubled| WATCH_WINDOW << doubled)
                    .take_while(|ticks| *ticks <= MAX_WATCH_WINDOW)
                    .any(|ticks| self.writers_wait(ticks)));
        if !due {
            return State::Off;
        }
        self.recent.clear();
        self.pair(false, [Tally::default(); 2])
    }

    /// Draws whether the first half of the next pair seals early.
    fn draw_order(&mut self) -> bool {
        #[cfg(test)]
        if let Some(early_first) = self.orders.pop_front() {
            self.orders.push_back(early_first);
            return early_first;
        }
        rand::random()
    }

    fn pair(&mut self, keeps: bool, tallies: [Tally; 2]) -> State {
        State::Testing(Test {
            keeps,
            tallies,
            early_first: self.draw_order(),
            ticks: 0,
            early: Half::default(),
            late: Half::default(),
        })
    }

    /// Counts a tick of a test for the half that was on [`LAG_TICKS`] ticks
    /// before, and judges the pair at its end.
    fn test(&mut self, now: Instant, mut test: Test, tick: WaitSpan) -> State {
        if test.ticks >= LAG_TICKS {
            if (test.ticks < HALF_TICKS + LAG_TICKS) == test.early_first {
                test.early.add(&tick);
            } else {
                test.late.add(&tick);
            }
        }
        test.ticks += 1;
        if test.ticks < 2 * HALF_TICKS + LAG_TICKS {
            return State::Testing(test);
        }
        let (early, late) = (test.early.bytes_per_second(), test.late.bytes_per_second());
        for (count, tally) in test.tallies.iter_mut().enumerate() {
            let (early, late) = (early[count], late[count]);
            if tally.losses == MAX_LOSSES {
                continue;
            }
            if early > PAIR_GAIN * late {
                tally.wins += 1;
            } else if !test.keeps && (tally.wins == 0 || late > PAIR_GAIN * early) {
                // Early sealing brings no more from the first pair on, or the
                // bytes come and go for another reason than the sealing.
                tally.losses = MAX_LOSSES;
            } else {
                tally.losses += 1;
            }
        }
        let wins = if test.keeps { KEEP_WINS } else { START_WINS };
        // The capped count if both have their wins: large requests in one half
        // of a later pair do not turn it.
        let won = test.tallies.iter().rposition(|tally| tally.wins == wins);
        let lost = test.tallies.iter().all(|tally| tally.losses == MAX_LOSSES);
        // A pair without bytes tells nothing, so the test period stays.
        let empty = test.early.bytes() + test.late.bytes() == 0;
        if empty || lost {
            if !empty && !test.keeps {
                self.test_period = (self.test_period * 2).min(MAX_TEST_PERIOD);
            }
            self.next_test = now + self.test_period;
            State::Off
        } else if let Some(count) = won {
            self.hold = if test.keeps {
                (self.hold * 2).min(MAX_HOLD)
            } else {
                HOLD
            };
            self.test_period = TEST_PERIOD;
            State::On {
                until: now + self.hold,
                count,
            }
        } else {
            self.pair(test.keeps, test.tallies)
        }
    }

    /// Returns whether over the last `ticks` ticks bytes came at less than
    /// [`WATCH_RATIO`] times the rate while sealed entries waited as while none
    /// did, by more than chance. The standard error of the ratio is the
    /// jackknife estimate over the ticks: how far the ratio moves when one tick
    /// is left out.
    fn writers_wait(&self, ticks: usize) -> bool {
        if self.recent.len() < ticks {
            return false;
        }
        let last = || self.recent.iter().rev().take(ticks);
        let mut sum = WaitSpan::default();
        for span in last() {
            sum.add(span);
        }
        let (waiting, idle) = (sum.waiting.as_secs_f64(), sum.idle.as_secs_f64());
        if sum.idle_bytes == 0 || idle < (waiting + idle) / 10.0 {
            return false;
        }
        // Bytes that came in few ticks are few arrivals, however many bytes:
        // the effective number of ticks that brought them.
        let squares: f64 = last().map(|span| (span.idle_bytes as f64).powi(2)).sum();
        let idle_ticks = (sum.idle_bytes as f64).powi(2) / squares;
        if idle_ticks * waiting < WATCH_EVIDENCE * idle {
            return false;
        }
        let (mut total, mut squares) = (0.0, 0.0);
        for span in last() {
            let rest = WaitSpan {
                waiting: sum.waiting - span.waiting,
                waiting_bytes: sum.waiting_bytes - span.waiting_bytes,
                idle: sum.idle - span.idle,
                idle_bytes: sum.idle_bytes - span.idle_bytes,
            };
            total += rest.ratio();
            squares += rest.ratio().powi(2);
        }
        // One tick holds all bytes or all time that the ratio divides by.
        if !total.is_finite() {
            return false;
        }
        let n = ticks as f64;
        let error = ((n - 1.0) / n * (squares - total * total / n).max(0.0)).sqrt();
        sum.ratio() + WATCH_SURE * error < WATCH_RATIO
    }

    pub(crate) fn is_testing(&self) -> bool {
        matches!(self.state, State::Testing(_))
    }

    /// The decision of the policy alone: the actor also checks that the upload
    /// queue has room before a batch seals early.
    pub(crate) fn seals_early(&self) -> bool {
        match self.state {
            State::Off => false,
            State::On { .. } => true,
            // Batches seal as in the first half during the lag after the
            // second, so the sealing changes at the end of both halves.
            State::Testing(test) => {
                (test.ticks < HALF_TICKS || test.ticks >= 2 * HALF_TICKS) == test.early_first
            }
        }
    }
}

/// States and counts that the tests of the store set and read.
#[cfg(test)]
impl EarlySealPolicy {
    /// Creates a policy with early sealing on or off whose next test is
    /// scheduled in ten minutes.
    pub(crate) fn fixed(early: bool) -> Self {
        let now = Instant::now();
        let until = now + Duration::from_secs(600);
        Self {
            state: if early {
                State::On { until, count: 0 }
            } else {
                State::Off
            },
            next_test: until,
            ..Self::new(now)
        }
    }

    /// Creates a policy at the start of a test whose first half seals early if
    /// `early`.
    pub(crate) fn testing(early: bool) -> Self {
        let mut policy = Self::new(Instant::now());
        policy.orders = VecDeque::from([early]);
        policy.state = policy.pair(false, [Tally::default(); 2]);
        policy
    }

    /// Creates a policy in a test that starts early sealing at its next won
    /// pair.
    pub(crate) fn one_pair_short() -> Self {
        let tally = Tally {
            wins: START_WINS - 1,
            losses: 0,
        };
        let mut policy = Self::new(Instant::now());
        policy.state = policy.pair(false, [tally; 2]);
        policy
    }

    /// Returns whether sealed entries waited when last observed.
    pub(crate) fn is_waiting(&self) -> bool {
        self.waiting
    }

    /// Returns the time with waiting entries and the bytes appended with and
    /// without them, over the ticks kept.
    pub(crate) fn counted(&self) -> (Duration, u64, u64) {
        let mut sum = WaitSpan::default();
        for tick in &self.recent {
            sum.add(tick);
        }
        (sum.waiting, sum.waiting_bytes, sum.idle_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One tick of `policy` in two parts, the first without sealed entries
    /// and the second with them: the milliseconds each lasts and the bytes
    /// of the one append in it, if any.
    fn part_tick(
        policy: &mut EarlySealPolicy,
        now: &mut Instant,
        idle: (u64, usize),
        waiting: (u64, usize),
    ) {
        for ((ms, bytes), waits) in [(idle, false), (waiting, true)] {
            policy.observe(*now, waits);
            if bytes > 0 {
                policy.appended(bytes);
            }
            *now += Duration::from_millis(ms);
        }
        policy.observe(*now, false);
        policy.tick(*now);
    }

    /// One tick of 100 ms of which the first `idle_ms` are without sealed
    /// entries, and the bytes appended in each part.
    fn split_tick(
        policy: &mut EarlySealPolicy,
        now: &mut Instant,
        idle_ms: u64,
        idle: usize,
        waiting: usize,
    ) {
        part_tick(policy, now, (idle_ms, idle), (100 - idle_ms, waiting));
    }

    /// One tick of writers that send at times of their own: sealed entries
    /// wait for half of it and as many bytes come in each half.
    fn steady_tick(policy: &mut EarlySealPolicy, now: &mut Instant, bytes: usize) {
        split_tick(policy, now, 50, bytes / 2, bytes / 2);
    }

    /// One tick of writers that wait for the WAL, which early sealing lets
    /// append half as much again.
    fn waiting_tick(policy: &mut EarlySealPolicy, now: &mut Instant) {
        steady_tick(policy, now, if policy.seals_early() { 3000 } else { 2000 });
    }

    /// A new policy whose pairs take `orders` in turn: whether the first half
    /// of each seals early.
    fn ordered(now: Instant, orders: &[bool]) -> EarlySealPolicy {
        EarlySealPolicy {
            orders: orders.iter().copied().collect(),
            ..EarlySealPolicy::new(now)
        }
    }

    /// Runs a new policy for `ticks` ticks, each as `tick` makes it from its
    /// number, and returns its states in order with their lengths in ticks:
    /// without early sealing, with it, in a test that starts it or in a test
    /// that keeps it. They are the same whichever half of a pair comes first,
    /// and whether the next pair has the same order or the other.
    fn states(
        ticks: usize,
        tick: impl Fn(&mut EarlySealPolicy, &mut Instant, usize),
    ) -> Vec<(&'static str, usize)> {
        let expected = states_ordered(&[true], ticks, &tick);
        for orders in [&[false][..], &[true, false], &[false, true]] {
            assert_eq!(
                expected,
                states_ordered(orders, ticks, &tick),
                "{orders:?} instead of [true]"
            );
        }
        expected
    }

    fn states_ordered(
        orders: &[bool],
        ticks: usize,
        tick: impl Fn(&mut EarlySealPolicy, &mut Instant, usize),
    ) -> Vec<(&'static str, usize)> {
        let mut now = Instant::now();
        let mut policy = ordered(now, orders);
        let mut states: Vec<(&'static str, usize)> = Vec::new();
        for at in 0..ticks {
            let state = match policy.state {
                State::Off => "off",
                State::On { .. } => "on",
                State::Testing(Test { keeps: false, .. }) => "starts",
                State::Testing(Test { keeps: true, .. }) => "keeps",
            };
            match states.last_mut() {
                Some((last, length)) if *last == state => *length += 1,
                _ => states.push((state, 1)),
            }
            tick(&mut policy, &mut now, at);
            assert!(policy.recent.len() <= MAX_WATCH_WINDOW);
        }
        states
    }

    /// The ticks without early sealing before each of the first tests.
    fn ticks_before_tests(
        tests: usize,
        tick: impl Fn(&mut EarlySealPolicy, &mut Instant, usize),
    ) -> Vec<usize> {
        let states = states(4500, tick);
        let off = states.iter().filter(|(state, _)| *state == "off");
        off.map(|(_, ticks)| *ticks).take(tests).collect()
    }

    /// Ticks of a pair: two halves, and the ticks after them that still
    /// count for the second.
    const PAIR: usize = 2 * HALF_TICKS + LAG_TICKS;
    /// Ticks of a test that starts early sealing with every pair won.
    const START: usize = 3 * PAIR;

    /// The place in its half of the tick that `states` gives this number.
    /// The two ticks after the second half are the first two of it.
    fn half_tick(at: usize) -> usize {
        (at + PAIR - 1) % PAIR % HALF_TICKS
    }

    /// A tick, from its number in a test, of a pair that the bytes as they
    /// came win, 1.32 times, and the capped ones lose, 1.09 times: with early
    /// sealing six ticks of each half bring six times as much as the others,
    /// and without it two bring over five times as much.
    fn plain_tick(policy: &mut EarlySealPolicy, now: &mut Instant, at: usize) {
        let bytes = match (policy.seals_early(), half_tick(at)) {
            (false, 2 | 12) => 16000,
            (false, _) => 3000,
            (true, 5..11) => 12000,
            (true, _) => 2000,
        };
        steady_tick(policy, now, bytes);
    }

    /// A tick of a pair that the capped bytes win, 1.37 times, and the bytes
    /// as they came lose, 0.90 times: without early sealing four ticks of
    /// each half bring ten times as much as the others, and with it two
    /// bring over five times as much.
    fn capped_tick(policy: &mut EarlySealPolicy, now: &mut Instant, at: usize) {
        let bytes = match (policy.seals_early(), half_tick(at)) {
            (true, 2 | 12) => 20000,
            (true, _) => 3900,
            (false, 5..9) => 20000,
            (false, _) => 2000,
        };
        steady_tick(policy, now, bytes);
    }

    /// A tick of a pair that one count wins while by the other the half
    /// without early sealing brings more. One half brings 3000 bytes in every
    /// tick, the other 20000 in four ticks and 1000 in the others: 1.51 times
    /// as many as they came, and 1.66 times fewer capped. With early sealing
    /// in the `uneven` half the bytes as they came win.
    fn against_tick(policy: &mut EarlySealPolicy, now: &mut Instant, at: usize, uneven: bool) {
        let bytes = match (policy.seals_early() == uneven, half_tick(at)) {
            (true, 5..9) => 20000,
            (true, _) => 1000,
            (false, _) => 3000,
        };
        steady_tick(policy, now, bytes);
    }

    /// A tick of a pair that the bytes as they came win while the capped ones
    /// bring more without early sealing.
    fn plain_against_tick(policy: &mut EarlySealPolicy, now: &mut Instant, at: usize) {
        against_tick(policy, now, at, true);
    }

    /// A tick of a pair that the capped bytes win while the bytes as they came
    /// bring more without early sealing.
    fn capped_against_tick(policy: &mut EarlySealPolicy, now: &mut Instant, at: usize) {
        against_tick(policy, now, at, false);
    }

    /// A tick of a pair that both counts win.
    fn both_tick(policy: &mut EarlySealPolicy, now: &mut Instant, _: usize) {
        waiting_tick(policy, now);
    }

    type Tick = fn(&mut EarlySealPolicy, &mut Instant, usize);

    #[test]
    fn test_policy_keeps_early_sealing_longer_each_time_it_brings_more() {
        // The test that starts it, then 8 s of it, and twice as long after
        // each test of one pair that keeps it, up to 64 s.
        let states = states(START + 2051, |policy, now, _| waiting_tick(policy, now));
        let expected = [
            ("off", 1),
            ("starts", START),
            ("on", 80),
            ("keeps", PAIR),
            ("on", 160),
            ("keeps", PAIR),
            ("on", 320),
            ("keeps", PAIR),
            ("on", 640),
            ("keeps", PAIR),
            ("on", 640),
            ("keeps", PAIR),
        ];
        assert_eq!(expected.as_slice(), states);
    }

    #[test]
    fn test_policy_tests_less_often_while_early_sealing_brings_no_more() {
        // Each test ends at its first pair.
        let states = states(1971, |policy, now, _| steady_tick(policy, now, 2000));
        let expected = [
            ("off", 1),
            ("starts", PAIR),
            ("off", 160),
            ("starts", PAIR),
            ("off", 320),
            ("starts", PAIR),
            ("off", 640),
            ("starts", PAIR),
            ("off", 640),
            ("starts", PAIR),
        ];
        assert_eq!(expected.as_slice(), states);
    }

    #[test]
    fn test_policy_seals_early_for_one_half_of_each_pair() {
        // Nothing is appended, so each test is one pair and the next comes
        // 8 s later. The ticks after the second half seal as the first.
        let orders = [true, true, false, false];
        let mut now = Instant::now();
        let mut policy = ordered(now, &orders);
        let mut pairs = Vec::new();
        let mut pair = Vec::new();
        for _ in 0..orders.len() * (PAIR + 80) {
            if matches!(policy.state, State::Testing(_)) {
                pair.push(policy.seals_early());
            } else {
                assert!(!policy.seals_early());
            }
            if pair.len() == PAIR {
                pairs.push(std::mem::take(&mut pair));
            }
            steady_tick(&mut policy, &mut now, 0);
        }
        let expected = orders.map(|early_first| {
            let mut pair = vec![early_first; HALF_TICKS];
            pair.extend([!early_first; HALF_TICKS]);
            pair.extend([early_first; LAG_TICKS]);
            pair
        });
        assert_eq!(expected.as_slice(), pairs);
    }

    #[test]
    fn test_policy_draws_the_order_of_every_pair() {
        // Early sealing brings more in the tests that start it and no more
        // in those that keep it: three pairs, then 8 s of it, two pairs,
        // 8 s without, and again. In four rounds each of these pairs takes
        // each of the four orders, so two pairs in a row have the same order
        // and the other one in every place.
        let orders = [true, true, false, false];
        let mut now = Instant::now();
        let mut policy = ordered(now, &orders);
        let mut drawn = Vec::new();
        for _ in 0..4 * (START + 2 * PAIR + 160) {
            match policy.state {
                State::Testing(test) => {
                    if test.ticks == 0 {
                        drawn.push((test.keeps, test.early_first));
                    }
                    if test.keeps {
                        steady_tick(&mut policy, &mut now, 2000);
                    } else {
                        waiting_tick(&mut policy, &mut now);
                    }
                }
                _ => steady_tick(&mut policy, &mut now, 2000),
            }
        }
        let keeps = [false, false, false, true, true].into_iter().cycle();
        let expected: Vec<_> = keeps.zip(orders.into_iter().cycle()).take(20).collect();
        assert_eq!(expected, drawn);
    }

    #[test]
    fn test_policy_drops_a_count_at_a_pair_that_brings_more_without_early_sealing() {
        // What a tick of the second pair brings with early sealing and
        // without, where six ticks of each half are `large`.
        type Bytes = fn(bool, bool) -> usize;
        // 1.40 times as many bytes without early sealing as they came, and
        // 1.09 times capped: without it six ticks bring six times as much as
        // the others.
        let plain_out: Bytes = |early, large| match (early, large) {
            (true, _) => 3600,
            (false, true) => 12000,
            (false, false) => 2000,
        };
        // 1.83 times as many without it capped, and 0.91 times as they came:
        // with it six ticks bring twelve times as much as the others.
        let capped_out: Bytes = |early, large| match (early, large) {
            (false, _) => 4200,
            (true, true) => 12000,
            (true, false) => 1000,
        };
        // Each with whether the test ends there. A pair that both counts
        // lose does not end it, and neither does one count out: the other
        // goes on and has its three pairs a pair later.
        let pairs: [(Bytes, bool); 4] = [
            // 1.185 times as many bytes without early sealing, which both
            // count as over 1.15 times.
            (|early, _| if early { 2000 } else { 2370 }, true),
            // 1.175 times as many.
            (|early, _| if early { 2000 } else { 2350 }, false),
            (plain_out, false),
            (capped_out, false),
        ];
        for (pair, (bytes, ends)) in pairs.into_iter().enumerate() {
            let states = states(2 * PAIR + 161, |policy, now, at| {
                if (PAIR + 1..2 * PAIR + 1).contains(&at) {
                    let large = (5..11).contains(&half_tick(at));
                    steady_tick(policy, now, bytes(policy.seals_early(), large));
                } else {
                    waiting_tick(policy, now);
                }
            });
            let expected = if ends {
                [("off", 1), ("starts", 2 * PAIR), ("off", 160)]
            } else {
                [("off", 1), ("starts", START + PAIR), ("on", 76)]
            };
            assert_eq!(expected.as_slice(), states, "{pair}");
        }
        // The same at the third pair, after two pairs won.
        let third = states(START + 161, |policy, now, at| {
            if (2 * PAIR + 1..START + 1).contains(&at) {
                steady_tick(policy, now, if policy.seals_early() { 2000 } else { 2370 });
            } else {
                waiting_tick(policy, now);
            }
        });
        assert_eq!(
            [("off", 1), ("starts", START), ("off", 160)].as_slice(),
            third
        );
        // One count out at the second pair and the other at the third.
        let apart = states(START + 161, |policy, now, at| {
            let large = (5..11).contains(&half_tick(at));
            match at.div_ceil(PAIR) {
                2 => steady_tick(policy, now, plain_out(policy.seals_early(), large)),
                3 => steady_tick(policy, now, capped_out(policy.seals_early(), large)),
                _ => waiting_tick(policy, now),
            }
        });
        assert_eq!(
            [("off", 1), ("starts", START), ("off", 160)].as_slice(),
            apart
        );
        // A count that is out stays out. The pairs that it wins after are
        // not counted, and the test ends once the other has lost two.
        for (out, tick) in [(plain_out, plain_tick as Tick), (capped_out, capped_tick)] {
            let states = states(START + 161, |policy, now, at| {
                let large = (5..11).contains(&half_tick(at));
                match at.div_ceil(PAIR) {
                    1 => waiting_tick(policy, now),
                    2 => steady_tick(policy, now, out(policy.seals_early(), large)),
                    _ => tick(policy, now, at),
                }
            });
            assert_eq!(
                [("off", 1), ("starts", START), ("off", 160)].as_slice(),
                states
            );
        }
    }

    #[test]
    fn test_policy_tallies_each_count_separately() {
        let (plain, capped, both): (Tick, Tick, Tick) = (plain_tick, capped_tick, both_tick);
        let (plain_against, capped_against): (Tick, Tick) =
            (plain_against_tick, capped_against_tick);
        // The pairs of a test, each by the count that wins it, and whether
        // early sealing starts after the last.
        let tests: [(&[Tick], bool); 10] = [
            // The count that does not win the first pair is out.
            (&[plain, plain, plain], true),
            (&[capped, capped, capped], true),
            // A pair that the other count wins is a pair lost.
            (&[plain, capped, capped], false),
            (&[capped, plain, plain], false),
            (&[plain, capped, plain, plain], true),
            (&[capped, plain, capped, capped], true),
            // A count is out at a pair that brings more without early
            // sealing by it, though the other count wins the pair and though
            // it has won two. The other goes on with the pair it lost.
            (&[both, plain, capped_against, capped], true),
            (&[both, plain, capped_against, plain], false),
            (&[both, capped, plain_against, plain], true),
            (&[both, capped, plain_against, capped], false),
        ];
        for (test, (pairs, starts)) in tests.into_iter().enumerate() {
            let states = states(pairs.len() * PAIR + 2, |policy, now, at| {
                // The first test starts at the second tick.
                match at.checked_sub(1).and_then(|tick| pairs.get(tick / PAIR)) {
                    Some(tick) => tick(policy, now, at),
                    None => waiting_tick(policy, now),
                }
            });
            let last = if starts { "on" } else { "off" };
            let expected = [("off", 1), ("starts", pairs.len() * PAIR), (last, 1)];
            assert_eq!(expected.as_slice(), states, "{test}");
        }
    }

    #[test]
    fn test_policy_keeps_early_sealing_by_the_count_that_started_it() {
        let (plain, capped, both): (Tick, Tick, Tick) = (plain_tick, capped_tick, both_tick);
        // A pair that neither count wins.
        let level: Tick = |policy, now, _| steady_tick(policy, now, 2000);
        // The count that wins each pair of the test that starts early
        // sealing, the count that wins those of the test that keeps it, and
        // whether that one keeps it.
        let tests: [(&[Tick], Tick, bool); 11] = [
            (&[plain; 3], plain, true),
            (&[plain; 3], capped, false),
            (&[capped; 3], capped, true),
            (&[capped; 3], plain, false),
            // The capped count where both started it.
            (&[both; 3], capped, true),
            (&[both; 3], plain, false),
            // And where both did with a pair lost.
            (&[both, level, both, both], capped, true),
            (&[both, level, both, both], plain, false),
            // The count with three pairs won, not the one that won the last.
            (&[plain, both, both], plain, true),
            (&[plain, both, both], capped, false),
            (&[capped, both, both], capped, true),
        ];
        for (test, (start, keep, kept)) in tests.into_iter().enumerate() {
            // The test that keeps early sealing starts at this tick.
            let keeps = start.len() * PAIR + 81;
            let states = states(keeps + 2 * PAIR + 1, |policy, now, at| {
                match at.checked_sub(1).and_then(|tick| start.get(tick / PAIR)) {
                    Some(tick) => tick(policy, now, at),
                    None if at >= keeps => keep(policy, now, at - keeps + 1),
                    None => waiting_tick(policy, now),
                }
            });
            let mut expected = vec![("off", 1), ("starts", start.len() * PAIR), ("on", 80)];
            expected.extend(if kept {
                [("keeps", PAIR), ("on", PAIR + 1)]
            } else {
                [("keeps", 2 * PAIR), ("off", 1)]
            });
            assert_eq!(expected, states, "{test}");
        }
        // The same count keeps it the next time.
        let (keeps, again) = (START + 81, START + PAIR + 241);
        for tick in [plain, capped] {
            let states = states(again + PAIR + 1, |policy, now, at| match at {
                1..=START => tick(policy, now, at),
                at if (keeps..keeps + PAIR).contains(&at) => tick(policy, now, at - keeps + 1),
                at if at >= again => tick(policy, now, at - again + 1),
                _ => waiting_tick(policy, now),
            });
            let expected = [
                ("off", 1),
                ("starts", START),
                ("on", 80),
                ("keeps", PAIR),
                ("on", 160),
                ("keeps", PAIR),
                ("on", 1),
            ];
            assert_eq!(expected.as_slice(), states);
        }
    }

    #[test]
    fn test_policy_wins_a_pair_by_the_plain_count_alone() {
        // With early sealing six ticks of twenty bring twelve times as much
        // as the others, which bring a third of a tick without it: 1.47
        // times the bytes, and 0.72 times with each tick counted for four
        // times the middle one at most.
        let dense: Tick = |policy, now, at| {
            let bytes = match (policy.seals_early(), half_tick(at)) {
                (false, _) => 3000,
                (true, 5..11) => 12000,
                (true, _) => 1000,
            };
            steady_tick(policy, now, bytes);
        };
        // The same where bytes come in five ticks of twenty. With early
        // sealing three bring 1000 bytes and two 50000, without it each
        // brings 8000: 1.66 times the bytes, and 0.22 times capped.
        let sparse: Tick = |policy, now, at| {
            let bytes = match (half_tick(at), policy.seals_early()) {
                (4 | 8 | 12, true) => 1000,
                (6 | 14, true) => 50000,
                (4 | 6 | 8 | 12 | 14, false) => 8000,
                _ => 0,
            };
            steady_tick(policy, now, bytes);
        };
        for tick in [dense, sparse] {
            assert_eq!(
                [("off", 1), ("starts", START), ("on", 1)].as_slice(),
                states(START + 2, tick)
            );
        }
    }

    #[test]
    fn test_policy_wins_a_pair_only_above_the_gain() {
        // Two ticks of twenty that count for a half seal as the other, so
        // 1.175 times as much while batches seal early counts as under 1.15
        // times, and 1.185 times as over.
        for (bytes, won) in [(2350, false), (2370, true)] {
            let states = states(PAIR + 2, |policy, now, _| {
                steady_tick(policy, now, if policy.seals_early() { bytes } else { 2000 });
            });
            let expected: &[_] = if won {
                &[("off", 1), ("starts", PAIR + 1)]
            } else {
                &[("off", 1), ("starts", PAIR), ("off", 1)]
            };
            assert_eq!(expected, states, "{bytes}");
        }
        // The same by each count alone, after a first pair that only it
        // wins.
        for (count, first) in [plain_tick as Tick, capped_tick].into_iter().enumerate() {
            for (bytes, won) in [(2350, false), (2370, true)] {
                let states = states(START + 2, |policy, now, at| {
                    if at <= PAIR {
                        first(policy, now, at);
                    } else {
                        steady_tick(policy, now, if policy.seals_early() { bytes } else { 2000 });
                    }
                });
                let last = if won { "on" } else { "off" };
                let expected = [("off", 1), ("starts", START), (last, 1)];
                assert_eq!(expected.as_slice(), states, "{count} {bytes}");
            }
        }
    }

    #[test]
    fn test_policy_leaves_the_largest_tick_out_of_each_half() {
        // One tick of the half without early sealing brings twenty times as
        // much: early sealing still starts.
        let more = states(START + 2, |policy, now, at| {
            if !policy.seals_early() && half_tick(at) == 6 {
                steady_tick(policy, now, 40000);
            } else {
                waiting_tick(policy, now);
            }
        });
        assert_eq!([("off", 1), ("starts", START), ("on", 1)].as_slice(), more);
        // One tick of the half with early sealing does, and it brings no
        // more otherwise: the pair is not won.
        let no_more = states(PAIR + 2, |policy, now, at| {
            if policy.seals_early() && half_tick(at) == 6 {
                steady_tick(policy, now, 40000);
            } else {
                steady_tick(policy, now, 2000);
            }
        });
        let lost = [("off", 1), ("starts", PAIR), ("off", 1)];
        assert_eq!(lost.as_slice(), no_more);
        // Early sealing brings a tenth more. One tick without it comes
        // 300 ms late, with the bytes of four: its time is left out with
        // its bytes, so the pair is not won.
        let late = states(PAIR + 2, |policy, now, at| {
            if policy.seals_early() {
                steady_tick(policy, now, 2200);
            } else if half_tick(at) == 6 {
                part_tick(policy, now, (200, 4000), (200, 4000));
            } else {
                steady_tick(policy, now, 2000);
            }
        });
        assert_eq!(lost.as_slice(), late);
    }

    #[test]
    fn test_policy_caps_a_tick_at_four_times_the_median() {
        // Of the ticks that count for a half without early sealing, ten
        // bring 1000 bytes, four 3000, two what a tick with it brings and
        // four in a row 50000. The middle one is between the tenth and the
        // eleventh, at 2000. One of the four is left out and each of the
        // other three counts as four times the middle one: the pair is won
        // when early sealing brings 1.75 times the middle one, not 1.71
        // times.
        for (early, won) in [(3420, false), (3500, true)] {
            let states = states(PAIR + 2, |policy, now, at| {
                let bytes = match half_tick(at) {
                    _ if policy.seals_early() => early,
                    0..12 => 1000,
                    12..16 => 50000,
                    _ => 3000,
                };
                steady_tick(policy, now, bytes);
            });
            let expected: &[_] = if won {
                &[("off", 1), ("starts", PAIR + 1)]
            } else {
                &[("off", 1), ("starts", PAIR), ("off", 1)]
            };
            assert_eq!(expected, states, "{early}");
        }
        // Where bytes come in five ticks of twenty, the middle one is that
        // of the five. Without early sealing three bring 1000 bytes and two
        // 50000, of which one is left out and one counts as 4000.
        let sparse = states(START + 2, |policy, now, at| {
            let bytes = match (half_tick(at), policy.seals_early()) {
                (4 | 6 | 8 | 12 | 14, true) => 3000,
                (4 | 8 | 12, false) => 1000,
                (6 | 14, false) => 50000,
                _ => 0,
            };
            steady_tick(policy, now, bytes);
        });
        assert_eq!(
            [("off", 1), ("starts", START), ("on", 1)].as_slice(),
            sparse
        );
        // Six ticks of each half bring six times as much as the others,
        // with early sealing as without: no more by either count.
        let alike = states(PAIR + 2, |policy, now, at| {
            let large = (5..11).contains(&half_tick(at));
            steady_tick(policy, now, if large { 12000 } else { 2000 });
        });
        assert_eq!([("off", 1), ("starts", PAIR), ("off", 1)].as_slice(), alike);
    }

    #[test]
    fn test_policy_compares_bytes_per_second() {
        // Ticks without early sealing last twice as long and bring a third
        // more: fewer a second.
        let more = states(PAIR + 2, |policy, now, _| {
            if policy.seals_early() {
                part_tick(policy, now, (50, 1500), (50, 1500));
            } else {
                part_tick(policy, now, (100, 2000), (100, 2000));
            }
        });
        assert_eq!([("off", 1), ("starts", PAIR + 1)].as_slice(), more);
        // With early sealing entries wait for four fifths of each tick, not
        // for half, and as much comes: no more a second.
        let no_more = states(PAIR + 2, |policy, now, _| {
            if policy.seals_early() {
                split_tick(policy, now, 20, 400, 1600);
            } else {
                steady_tick(policy, now, 2000);
            }
        });
        let lost = [("off", 1), ("starts", PAIR), ("off", 1)];
        assert_eq!(lost.as_slice(), no_more);
        // Early sealing brings three tenths more, but one tick of it lasts
        // 300 ms and brings nothing: a tenth more a second.
        let stopped = states(PAIR + 2, |policy, now, at| {
            if policy.seals_early() && half_tick(at) == 6 {
                part_tick(policy, now, (150, 0), (150, 0));
            } else {
                steady_tick(policy, now, if policy.seals_early() { 2600 } else { 2000 });
            }
        });
        assert_eq!(lost.as_slice(), stopped);
        // Without early sealing twelve ticks last five times as long and
        // bring five times as much, so as much a second, and three bring six
        // times as much as the others: one is left out and two count as four
        // times the others. The pair is won when early sealing brings 1.34
        // times as much a tick, not 1.25 times.
        for (early, won) in [(2500, false), (2680, true)] {
            let states = states(PAIR + 2, |policy, now, at| match half_tick(at) {
                _ if policy.seals_early() => steady_tick(policy, now, early),
                2..14 => part_tick(policy, now, (250, 5000), (250, 5000)),
                14..17 => steady_tick(policy, now, 12000),
                _ => steady_tick(policy, now, 2000),
            });
            let expected: &[_] = if won {
                &[("off", 1), ("starts", PAIR + 1)]
            } else {
                &[("off", 1), ("starts", PAIR), ("off", 1)]
            };
            assert_eq!(expected, states, "{early}");
        }
    }

    #[test]
    fn test_policy_counts_held_up_bytes_for_the_half_that_held_them() {
        let lost = [("off", 1), ("starts", PAIR), ("off", 1)];
        // Without early sealing a quarter of the bytes stay with the
        // policy, and come once batches seal early again: no more
        // bytes, only sooner.
        let kept_back = std::cell::Cell::new(0);
        let sooner = states(PAIR + 2, |policy, now, at| {
            if at == 0 {
                kept_back.set(0);
            }
            if policy.seals_early() {
                let back = kept_back.get().min(5000);
                kept_back.set(kept_back.get() - back);
                steady_tick(policy, now, 2000 + back);
            } else {
                kept_back.set(kept_back.get() + 500);
                steady_tick(policy, now, 1500);
            }
        });
        assert_eq!(lost.as_slice(), sooner);
        // What the time before a pair kept back comes in its first two
        // ticks, and counts for neither half.
        let before = states(PAIR + 2, |policy, now, at| {
            let first = at > 0 && (at - 1) % PAIR < LAG_TICKS;
            steady_tick(policy, now, if first { 22000 } else { 2000 });
        });
        assert_eq!(lost.as_slice(), before);
    }

    #[test]
    fn test_policy_ends_a_test_at_the_second_lost_pair() {
        // The second pair of the test that starts early sealing brings no
        // more, or the third, or both. A tenth more without early sealing is
        // a pair lost as well, and no more.
        let (second, third) = (PAIR + 1..2 * PAIR + 1, 2 * PAIR + 1..START + 1);
        for (lost, without) in [
            (&second, 2000),
            (&third, 2000),
            (&second, 2200),
            (&third, 2200),
        ] {
            let states = states(START + PAIR + 81, |policy, now, at| {
                if lost.contains(&at) {
                    steady_tick(
                        policy,
                        now,
                        if policy.seals_early() { 2000 } else { without },
                    );
                } else {
                    waiting_tick(policy, now);
                }
            });
            let expected = [("off", 1), ("starts", START + PAIR), ("on", 80)];
            assert_eq!(expected.as_slice(), states, "{without}");
        }
        let states = states(START + 162, |policy, now, at| {
            if second.contains(&at) || third.contains(&at) {
                steady_tick(policy, now, 2000);
            } else {
                waiting_tick(policy, now);
            }
        });
        assert_eq!(
            [("off", 1), ("starts", START), ("off", 160), ("starts", 1)].as_slice(),
            states
        );
    }

    #[test]
    fn test_policy_ends_a_test_at_a_failed_batch() {
        let fails_at = |failed_at: usize, ticks: usize| {
            states(ticks, move |policy, now, at| {
                waiting_tick(policy, now);
                if at == failed_at {
                    policy.batch_failed(*now);
                }
            })
        };
        // A batch fails in the second pair of the test that would start
        // early sealing. The next test comes one period later, not two.
        let failed_at = PAIR + 5;
        let expected = [
            ("off", 1),
            ("starts", failed_at),
            ("off", 80),
            ("starts", 1),
        ];
        assert_eq!(expected.as_slice(), fails_at(failed_at, failed_at + 82));

        // A batch fails in the test that would keep early sealing.
        let failed_at = START + 85;
        let expected = [
            ("off", 1),
            ("starts", START),
            ("on", 80),
            ("keeps", 5),
            ("off", 80),
            ("starts", 1),
        ];
        assert_eq!(expected.as_slice(), fails_at(failed_at, failed_at + 82));

        // A batch that fails between two tests changes nothing.
        let expected = [("off", 1), ("starts", START), ("on", 80), ("keeps", 1)];
        assert_eq!(expected.as_slice(), fails_at(START + 10, START + 82));
    }

    #[test]
    fn test_watching_does_not_see_the_tick_of_a_failed_batch() {
        let mut now = Instant::now();
        let mut policy = EarlySealPolicy::new(now);
        steady_tick(&mut policy, &mut now, 2000);
        assert!(policy.is_testing());
        // Entries are appended with and without sealed ones, 30 ms and 60 ms
        // into the tick, and the batches fail at 70 ms.
        policy.observe(now + Duration::from_millis(30), false);
        policy.appended(4000);
        policy.observe(now + Duration::from_millis(60), true);
        policy.appended(5000);
        let failed_at = now + Duration::from_millis(70);
        policy.batch_failed(failed_at);
        assert!(!policy.is_testing());
        assert_eq!(failed_at + TEST_PERIOD, policy.next_test);

        // The rest of the tick, 30 ms, is all that watching sees of it.
        policy.observe(now + Duration::from_millis(80), false);
        policy.appended(100);
        policy.tick(now + Duration::from_millis(100));
        assert_eq!(1, policy.recent.len());
        let seen = policy.recent[0];
        assert_eq!(Duration::from_millis(30), seen.idle);
        assert_eq!(100, seen.idle_bytes);
        assert_eq!(Duration::ZERO, seen.waiting);
        assert_eq!(0, seen.waiting_bytes);
    }

    #[test]
    fn test_policy_keeps_early_sealing_at_a_pair_won_before_two_lost() {
        // The test that keeps early sealing starts at this tick. A pair is
        // lost when early sealing brings as much, and no more when it brings
        // half: the store may have stopped for a moment.
        let keeps = START + 81;
        for (lost, early, expected) in [
            (
                vec![],
                2000,
                vec![("keeps", PAIR), ("on", 160), ("keeps", PAIR)],
            ),
            (vec![0], 2000, vec![("keeps", 2 * PAIR), ("on", 160)]),
            (vec![0], 1000, vec![("keeps", 2 * PAIR), ("on", 160)]),
            (
                vec![0, 1],
                2000,
                vec![("keeps", 2 * PAIR), ("off", 80), ("starts", 80)],
            ),
        ] {
            let states = states(keeps + 2 * PAIR + 160, |policy, now, at| {
                let pair = at.checked_sub(keeps).map(|ticks| ticks / PAIR);
                if pair.is_some_and(|pair| lost.contains(&pair)) {
                    steady_tick(policy, now, if policy.seals_early() { early } else { 2000 });
                } else {
                    waiting_tick(policy, now);
                }
            });
            let mut all = vec![("off", 1), ("starts", START), ("on", 80)];
            all.extend(expected);
            assert_eq!(all, states, "{lost:?} {early}");
        }
    }

    #[test]
    fn test_policy_tests_soon_again_after_early_sealing_ends() {
        // Two tests bring nothing, so the next is 32 s away. From then to
        // tick 973 early sealing brings more: it starts, and is kept once.
        // The next test ends it, and a test comes 8 s later, not 32 s. When
        // early sealing brings more again it lasts 8 s at first, not 32 s.
        let states = states(2109, |policy, now, at| {
            if (500..973).contains(&at) || at >= 1650 {
                waiting_tick(policy, now);
            } else {
                steady_tick(policy, now, 2000);
            }
        });
        let expected = [
            ("off", 1),
            ("starts", PAIR),
            ("off", 160),
            ("starts", PAIR),
            ("off", 320),
            ("starts", START),
            ("on", 80),
            ("keeps", PAIR),
            ("on", 160),
            ("keeps", 2 * PAIR),
            ("off", 80),
            ("starts", PAIR),
            ("off", 160),
            ("starts", PAIR),
            ("off", 320),
            ("starts", START),
            ("on", 80),
            ("keeps", PAIR),
            ("on", 160),
        ];
        assert_eq!(expected.as_slice(), states);
    }

    #[test]
    fn test_policy_learns_nothing_from_a_pair_without_bytes() {
        // Each test ends at its first pair, and the next comes as soon.
        let none = states(3 * PAIR + 242, |policy, now, _| steady_tick(policy, now, 0));
        let expected = [
            ("off", 1),
            ("starts", PAIR),
            ("off", 80),
            ("starts", PAIR),
            ("off", 80),
            ("starts", PAIR),
            ("off", 80),
            ("starts", 1),
        ];
        assert_eq!(expected.as_slice(), none);
        // A test that keeps early sealing ends at its first pair without
        // bytes as well.
        let keeps = START + 81;
        let silent = states(keeps + PAIR + 1, |policy, now, at| {
            if at >= keeps {
                steady_tick(policy, now, 0);
            } else {
                waiting_tick(policy, now);
            }
        });
        let ended = [
            ("off", 1),
            ("starts", START),
            ("on", 80),
            ("keeps", PAIR),
            ("off", 1),
        ];
        assert_eq!(ended.as_slice(), silent);
        // Bytes that come in one tick of each half are bytes, though each
        // half leaves that tick out: the next test comes later each time.
        let expected = [
            ("off", 1),
            ("starts", PAIR),
            ("off", 160),
            ("starts", PAIR),
            ("off", 320),
            ("starts", 1),
        ];
        for tick in [5, 6] {
            let one_tick = states(2 * PAIR + 482, |policy, now, at| {
                steady_tick(policy, now, if at % 20 == tick { 40000 } else { 0 });
            });
            assert_eq!(expected.as_slice(), one_tick, "{tick}");
            // After a pair won they make a pair lost, not one that brings
            // more without early sealing: the test goes on.
            let second = states(START + PAIR + 2, |policy, now, at| {
                if (PAIR + 1..2 * PAIR + 1).contains(&at) {
                    steady_tick(policy, now, if at % 20 == tick { 40000 } else { 0 });
                } else {
                    waiting_tick(policy, now);
                }
            });
            let goes_on = [("off", 1), ("starts", START + PAIR), ("on", 1)];
            assert_eq!(goes_on.as_slice(), second, "{tick}");
        }
        // So are bytes that all count for one half. For the half without
        // early sealing: the next test comes later each time.
        let one_half = |early: bool| {
            states(2 * PAIR + 482, |policy, now, _| {
                let counts = match policy.state {
                    State::Testing(test) if test.ticks >= LAG_TICKS => {
                        (test.ticks < HALF_TICKS + LAG_TICKS) == (test.early_first == early)
                    }
                    _ => false,
                };
                steady_tick(policy, now, if counts { 2000 } else { 0 });
            })
        };
        assert_eq!(expected.as_slice(), one_half(false));
        // For the half with early sealing: each pair is won.
        let expected = [("off", 1), ("starts", START), ("on", 80), ("keeps", PAIR)];
        assert_eq!(expected.as_slice(), &one_half(true)[..4]);
    }

    #[test]
    fn test_policy_tests_at_once_after_a_long_silence() {
        // Three tests bring nothing, so the next is 64 s away. The last
        // append comes when the tick before `quiet` starts. Then nothing is
        // appended up to the tick `back`, and from there early sealing
        // brings more, or not.
        let silent = 3 * PAIR + 481;
        let quiet_run = |quiet: usize, back: usize, ticks: usize, more: bool, waits: bool| {
            states(ticks, |policy, now, at| {
                if at == back && waits {
                    // The first append comes while sealed entries wait.
                    split_tick(policy, now, 50, 0, 2000);
                } else if at >= back && more {
                    waiting_tick(policy, now);
                } else if at >= back {
                    steady_tick(policy, now, 2000);
                } else if at + 1 == quiet {
                    part_tick(policy, now, (100, 2000), (0, 0));
                } else {
                    steady_tick(policy, now, if at < quiet { 2000 } else { 0 });
                }
            })
        };
        let run =
            |back: usize, ticks: usize, more: bool| quiet_run(silent, back, ticks, more, false);
        // After 60 s of silence the next test comes when it was due.
        let states = run(silent + 600, silent + 640 + START + 1, true);
        let expected = [("off", 640), ("starts", START), ("on", 1)];
        assert_eq!(expected.as_slice(), &states[states.len() - 3..]);
        // After 85 s of it, in which a test found no bytes, the next test
        // comes with the first append, not 64 s after that test.
        let back = silent + 850;
        let states = run(back, back + START + 2, true);
        let expected = [
            ("off", 640),
            ("starts", PAIR),
            ("off", 850 - 640 - PAIR + 1),
            ("starts", START),
            ("on", 1),
        ];
        assert_eq!(expected.as_slice(), &states[states.len() - 5..]);
        // And when that one brings nothing, the next comes 16 s later.
        let states = run(back, back + PAIR + 162, false);
        let expected = [("starts", PAIR), ("off", 160), ("starts", 1)];
        assert_eq!(expected.as_slice(), &states[states.len() - 3..]);
        // The first append comes ten ticks into the test that found no
        // bytes, thirty, or in its last tick, and while sealed entries wait
        // or not: a new test takes its place with the next tick.
        for (into, waits) in [(10, false), (30, true), (PAIR - 1, false), (PAIR - 1, true)] {
            let back = silent + 640 + into;
            let states = quiet_run(silent, back, back + START + 2, true, waits);
            let expected = [("off", 640), ("starts", into + 1 + START), ("on", 1)];
            assert_eq!(
                expected.as_slice(),
                &states[states.len() - 3..],
                "{into} {waits}"
            );
        }
        // The silence starts 10 s later. After 63.9 s of it the next test
        // comes when it was due, 64 s after the one that found no bytes.
        let quiet = silent + 100;
        let back = quiet + 638;
        let states = quiet_run(quiet, back, silent + 1281 + PAIR + START, true, false);
        let expected = [
            ("off", 640),
            ("starts", PAIR),
            ("off", 640),
            ("starts", START),
            ("on", 1),
        ];
        assert_eq!(expected.as_slice(), &states[states.len() - 5..]);
        // After 64 s of it the next test comes with the first append.
        let back = quiet + 639;
        let states = quiet_run(quiet, back, back + START + 2, true, false);
        let expected = [
            ("off", 640),
            ("starts", PAIR),
            ("off", 100 + 639 - 640 - PAIR + 1),
            ("starts", START),
            ("on", 1),
        ];
        assert_eq!(expected.as_slice(), &states[states.len() - 5..]);
    }

    #[test]
    fn test_policy_sees_no_silence_while_bytes_come_only_with_sealed_entries() {
        // Three tests bring nothing. From then on bytes only come while
        // sealed entries wait: the tests come as with any writers that early
        // sealing brings no more, not one with each append.
        let silent = 3 * PAIR + 481;
        let waiting_only = states(silent + 1400, |policy, now, at| {
            if at < silent {
                steady_tick(policy, now, 2000);
            } else {
                split_tick(policy, now, 50, 0, 2000);
            }
        });
        let steady = states(silent + 1400, |policy, now, _| {
            steady_tick(policy, now, 2000)
        });
        assert_eq!(steady, waiting_only);
    }

    #[test]
    fn test_policy_goes_on_with_a_keeping_test_after_a_silence() {
        // Early sealing is on, for 64 s at a time, when the silence starts.
        // The first append comes five ticks into the test that keeps it,
        // and that test goes on: early sealing stays for as long again.
        let hold = START + 3 * PAIR + 561;
        let states = states(hold + 1281 + PAIR, |policy, now, at| {
            if at < hold || at >= hold + 645 {
                waiting_tick(policy, now);
            } else {
                steady_tick(policy, now, 0);
            }
        });
        let expected = [("on", 640), ("keeps", PAIR), ("on", 640), ("keeps", 1)];
        assert_eq!(expected.as_slice(), &states[states.len() - 4..]);
    }

    #[test]
    fn test_policy_counts_the_append_that_ends_a_silence() {
        // Early sealing is on for 64 s, the test that keeps it is five ticks
        // old and nothing was appended in all that time. Then two ticks of
        // the first half of the pair bring 4000 bytes each and two of the
        // second 2000. With the larger tick of each half left out, the first
        // half brings twice as much only if its first append counts.
        for early_first in [true, false] {
            let mut now = Instant::now();
            let mut policy = ordered(now, &[early_first]);
            for _ in 0..START + 3 * PAIR + 561 {
                waiting_tick(&mut policy, &mut now);
            }
            for _ in 0..645 {
                steady_tick(&mut policy, &mut now, 0);
            }
            for tick in 5..PAIR {
                let bytes = match tick {
                    5 | 6 => 4000,
                    25 | 26 => 2000,
                    _ => 0,
                };
                split_tick(&mut policy, &mut now, 50, bytes, 0);
            }
            // The pair is won where the first half is the one with early
            // sealing, and lost where it is the other.
            let kept = matches!(policy.state, State::On { .. });
            assert_eq!(early_first, kept);
            let again = matches!(policy.state, State::Testing(Test { keeps: true, .. }));
            assert_eq!(!early_first, again);
        }
    }

    #[test]
    fn test_policy_tests_sooner_while_bytes_come_slower_with_sealed_entries() {
        // Under 0.85 times as fast the next test comes after a quarter of
        // the time, and never sooner than after 8 s. Entries wait for half
        // of each tick, then for four fifths.
        let cases = [
            (50, 840, vec![1, 80, 80, 160, 160]),
            (50, 860, vec![1, 160, 320, 640, 640]),
            (20, 3360, vec![1, 80, 80, 160, 160]),
            (20, 3440, vec![1, 160, 320, 640, 640]),
        ];
        for (idle_ms, waiting, expected) in cases {
            let ticks = ticks_before_tests(expected.len(), |policy, now, _| {
                split_tick(policy, now, idle_ms, 1000, waiting);
            });
            assert_eq!(expected, ticks, "{idle_ms} {waiting}");
        }
        // After the first test bytes come faster with sealed entries for 60
        // ticks, and then none do for 20. At the 80th tick only the last 20
        // show waiting writers: over the last 40 the ratio is one.
        let recent = 1 + PAIR + 60;
        let ticks = ticks_before_tests(2, |policy, now, at| {
            let waiting = if (recent..recent + 20).contains(&at) {
                0
            } else {
                2000
            };
            split_tick(policy, now, 50, 1000, waiting);
        });
        assert_eq!(vec![1, 80], ticks);
    }

    #[test]
    fn test_watching_ignores_a_ratio_that_few_ticks_make() {
        // 0.7 times as fast with sealed entries over all, but only because
        // nothing comes with them in three ticks of four.
        let ticks = ticks_before_tests(3, |policy, now, at| {
            split_tick(policy, now, 50, 1000, if at % 4 == 0 { 2800 } else { 0 });
        });
        assert_eq!(vec![1, 160, 320], ticks);
    }

    #[test]
    fn test_watching_ignores_bytes_that_few_ticks_bring() {
        // Nothing comes with sealed entries either way. Spread over the
        // ticks that shows waiting writers. Nearly all in one tick of
        // twenty, which the halves of a test leave out, it does not.
        let ticks = ticks_before_tests(3, |policy, now, _| split_tick(policy, now, 50, 1000, 0));
        assert_eq!(vec![1, 80, 80], ticks);
        let ticks = ticks_before_tests(3, |policy, now, at| {
            split_tick(policy, now, 50, if at % 20 == 1 { 40000 } else { 100 }, 0);
        });
        assert_eq!(vec![1, 160, 320], ticks);
    }

    #[test]
    fn test_watching_ignores_a_ratio_that_one_tick_makes() {
        // All that comes without sealed entries comes in one tick: without
        // that tick the ratio is not a number.
        let ticks = ticks_before_tests(3, |policy, now, at| {
            split_tick(policy, now, 10, if at % 200 == 130 { 1000 } else { 0 }, 100);
        });
        assert_eq!(vec![1, 160, 320], ticks);
    }

    #[test]
    fn test_watching_needs_time_without_sealed_entries() {
        for (idle_ms, expected) in [(15, vec![1, 80, 80]), (5, vec![1, 160, 320])] {
            let ticks = ticks_before_tests(3, |policy, now, _| {
                split_tick(policy, now, idle_ms, 1000, 0)
            });
            assert_eq!(expected, ticks, "{idle_ms}");
        }
    }

    #[test]
    fn test_watching_takes_longer_while_sealed_entries_wait_briefly() {
        // Entries wait for 15% of the time, which takes 80 ticks to show
        // waiting writers, or for a tenth, which takes 160. A twentieth
        // takes more than are kept.
        for (idle_ms, expected) in [
            (85, vec![1, 80, 80, 160]),
            (90, vec![1, 160, 160, 160]),
            (95, vec![1, 160, 320, 640]),
        ] {
            let ticks = ticks_before_tests(4, |policy, now, _| {
                split_tick(policy, now, idle_ms, 1000, 0)
            });
            assert_eq!(expected, ticks, "{idle_ms}");
        }
    }
}

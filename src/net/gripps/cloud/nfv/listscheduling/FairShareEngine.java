package net.gripps.cloud.nfv.listscheduling;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * Timeline of NHEFT's image downloads (design: fair-sharing-notes/FAIR_SHARING_DESIGN_ZH_Candy.md).
 *
 * <p>Every download has a fixed start time and a promise:
 * <ul>
 * <li>The scheduler decides only when a download starts; once started it runs until it is complete.</li>
 * <li>Downloads active at the same moment share every physical link equally (equal-weight max-min fairness,
 *     progressive filling): a download limited by a narrower link leaves the rest of its share to the
 *     others. Rates are never set by the scheduler.</li>
 * <li>A download's promise is the time by which it must be complete (the start of the task that first needs
 *     it, or earlier when a copy depends on it). A timeline is feasible if every download meets its promise;
 *     then no committed task is delayed.</li>
 * </ul>
 * The engine has no scheduler state; NHEFT builds the input for each run.
 */
final class FairShareEngine {

    static final int NONE = -1;
    /** Scale of the rounding margin: a found start may let a download end at most half of this after its promise. */
    static final double PROMISE_TOL = 1.0e-9;
    /** Lateness tolerated when a committed timeline is checked; still far below the validator's 1e-6. */
    static final double CHECK_TOL = 1.0e-7;
    private static final double TIME_EPS = 1.0e-12;
    /** A download counts as complete when it would complete within this time at its current rate. */
    private static final double DONE_TIME = 1.0e-11;

    private FairShareEngine() {
    }

    /** Input of one run. Downloads and links are numbered from 0. */
    static final class Flows {
        /** Capacity of every physical link (MB/s). */
        double[] capacity;
        /** Image size (MB), links, start time and completion promise of every download. */
        double[] size;
        int[][] path;
        double[] start;
        double[] promise;
    }

    /** Output of one run. */
    static final class Timeline {
        /** Completion of every download (NaN after an early stop). */
        double[] finish;
        /** A download that misses its promise, or NONE. */
        int late = NONE;
        /** Largest (completion - promise) over all downloads; meaningful only after a full run. */
        double excess = Double.NEGATIVE_INFINITY;
        /** Rate records when requested: from rateTimes[k] on, downloads rateFlows[k] use rateValues[k]. */
        List<Double> rateTimes;
        List<int[]> rateFlows;
        List<double[]> rateValues;
        /** Bytes each download has received at each record time (filled on first use). */
        double[][] sentAt;
        /** Downloads completed in base before the start of runFrom: not checked against their promises. */
        boolean[] fixed;
    }

    /** Bytes every download of base has received at the start of record k. */
    private static double[] sentAtRecord(Timeline base, int k) {
        if (base.sentAt == null) {
            int records = base.rateTimes.size();
            int m = base.finish.length;
            base.sentAt = new double[records][];
            double[] sent = new double[m];
            base.sentAt[0] = sent.clone();
            for (int j = 0; j + 1 < records; j++) {
                double span = base.rateTimes.get(j + 1) - base.rateTimes.get(j);
                int[] ids = base.rateFlows.get(j);
                double[] values = base.rateValues.get(j);
                for (int q = 0; q < ids.length; q++) {
                    sent[ids[q]] += values[q] * span;
                }
                base.sentAt[j + 1] = sent.clone();
            }
        }
        return base.sentAt[k];
    }

    /**
     * Index of the last record of base that starts at or before time t, or NONE if t is before base's first
     * download starts (an idle period: nothing has been sent yet).
     */
    private static int recordAt(Timeline base, double t) {
        List<Double> times = base.rateTimes;
        if (t < times.get(0)) {
            return NONE;
        }
        int lo = 0;
        int hi = times.size() - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (times.get(mid) <= t) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return lo;
    }

    /** Lateness a found start may add, half of PROMISE_TOL, so later checks never see it late through rounding. */
    private static final double TARGET = 0.5d * PROMISE_TOL;

    /**
     * Earliest start time s >= from of download x (its f.start entry is overwritten; its promise should be
     * infinite) at which every other download still meets its promise; downloads that base completes by s cannot
     * be affected. base is the recorded timeline of the other downloads alone (null if there are none).
     *
     * <p>Exact sweep: on an interval [s0, hi) of start times the run keeps one order of events, so every
     * completion time is an affine function a + b*s of the start time. The sweep goes from "from" piece by piece,
     * solves every promise on each piece and returns the first start that satisfies all of them. A safe window
     * between two unsafe event times is therefore found as well. Returns +infinity if every safe start is later
     * than giveUpAt.
     *
     * <p>Each other download may end at most max(TARGET, its lateness in base) after its promise: x must not make
     * it later than that, and a rounding residue x cannot change never blocks the search.
     */
    static double earliestSafeStart(Flows f, int x, double from, double giveUpAt, Timeline base) {
        return earliestSafeStart(f, x, from, giveUpAt, base, null);
    }

    /**
     * As above; if verified is not null and the start was confirmed by a run of all downloads, verified[0] is that
     * run (every completion time; its lateness check used the search's promises). The caller can reuse its
     * completion times instead of running the same schedule again; see lateIndex. verified[0] stays null when
     * the start needed no run (no other download) or none was found.
     */
    static double earliestSafeStart(Flows f, int x, double from, double giveUpAt, Timeline base, Timeline[] verified) {
        f.start[x] = from;
        if (from > giveUpAt) {
            return Double.POSITIVE_INFINITY;
        }
        if (base == null) {
            return from;
        }
        double[] original = f.promise;
        f.promise = original.clone();
        for (int i = 0; i < base.finish.length; i++) {
            if (i != x) {
                f.promise[i] = original[i] + Math.max(TARGET, base.finish[i] - original[i] + 1.0e-12d);
            }
        }
        try {
            return sweep(f, x, from, giveUpAt, base, verified);
        } finally {
            f.promise = original;
        }
    }

    /** Rounding margin of the checks inside the search. */
    private static final double VERIFY_TOL = 1.0e-12;
    /** Margin of the first, symbolic solve of a piece; the solve is then corrected with simulated times. */
    private static final double PIECE_TOL = 1.0e-9;

    /**
     * The sweep of earliestSafeStart on promises that already include the allowed lateness. On each piece the
     * symbolic solve proposes a start; a normal run checks it, and if rounding in the symbolic run moved a
     * completion time, the intercepts are corrected with the simulated times and the piece is solved again
     * (within a piece the completion times are affine, so this converges in a step or two).
     */
    private static double sweep(Flows f, int x, double from, double giveUpAt, Timeline base, Timeline[] verified) {
        Timeline first = runFrom(f, false, true, base, from, VERIFY_TOL);
        if (first.late == NONE) {
            // not late anywhere, so the run went to the end: every completion time is known
            keep(verified, first);
            return from;
        }
        int n = f.size.length;
        double s0 = from;
        while (true) {
            if (s0 > giveUpAt) {
                return Double.POSITIVE_INFINITY;
            }
            Piece p = piece(f, x, base, s0);
            if (p.infeasible) {
                s0 = p.hi;
                continue;
            }
            double lo = s0;
            double up = Double.POSITIVE_INFINITY;
            boolean ok = true;
            for (int i = 0; i < n && ok; i++) {
                if (i == x || p.fixed[i]) {
                    continue;
                }
                double b = p.finB[i];
                double rhs = f.promise[i] + PIECE_TOL - p.finA[i];   // a + b*s <= promise (allowance included)
                if (b > SLOPE_EPS) {
                    up = Math.min(up, rhs / b);
                } else if (b < -SLOPE_EPS) {
                    lo = Math.max(lo, rhs / b);
                } else if (rhs - b * s0 < 0.0d) {
                    ok = false;
                }
            }
            if (ok && lo <= up && lo < p.hi) {
                double s = lo;
                for (int attempt = 0; attempt < 4; attempt++) {
                    if (s > giveUpAt) {
                        return Double.POSITIVE_INFINITY;
                    }
                    f.start[x] = s;
                    Timeline t = runFrom(f, false, false, base, s, VERIFY_TOL);
                    if (t.late == NONE) {
                        keep(verified, t);
                        return s;
                    }
                    // correct the intercepts with the simulated completion times and solve the piece again
                    double lo2 = s;
                    double up2 = Double.POSITIVE_INFINITY;
                    boolean ok2 = true;
                    for (int i = 0; i < n && ok2; i++) {
                        if (i == x || p.fixed[i] || Double.isNaN(t.finish[i])) {
                            continue;
                        }
                        double b = p.finB[i];
                        double rhs = f.promise[i] - (t.finish[i] - b * s);
                        if (b > SLOPE_EPS) {
                            up2 = Math.min(up2, rhs / b);
                        } else if (b < -SLOPE_EPS) {
                            lo2 = Math.max(lo2, rhs / b);
                        } else if (rhs - b * s < 0.0d) {
                            ok2 = false;
                        }
                    }
                    if (!ok2 || lo2 > up2 || lo2 >= p.hi) {
                        break;
                    }
                    double step = 1.0e-12d * (1.0d + Math.abs(s));
                    s = lo2 > s ? lo2 : s + step;
                }
            }
            s0 = p.hi;
        }
    }

    private static void keep(Timeline[] verified, Timeline t) {
        if (verified != null) {
            verified[0] = t;
        }
    }

    /**
     * The first download of a finished run (all completion times known) that completes later than its promise in f
     * plus tolerance, or NONE: the final check of runFrom, repeated with other promises or another tolerance. The
     * completion times of runFrom do not depend on promises or tolerance unless it stops early.
     */
    static int lateIndex(Flows f, Timeline t, double tolerance) {
        for (int i = 0; i < f.size.length; i++) {
            if (t.fixed[i]) {
                continue;
            }
            if (t.finish[i] > f.promise[i] + tolerance) {
                return i;
            }
        }
        return NONE;
    }

    /** Below this an affine slope counts as zero. */
    private static final double SLOPE_EPS = 1.0e-12;

    /** One piece of start times [s0, hi) with a fixed order of events: affine completion times a + b*s. */
    private static final class Piece {
        double hi;
        boolean[] fixed;     // completed in base before the start: not affected
        double[] finA;
        double[] finB;
        boolean infeasible;  // the downloads completed so far already rule out every start in [s0, hi)
    }

    /**
     * Runs the downloads symbolically for start times s >= s0 of download x: all times and remaining sizes are
     * affine in s, rates are constant within a phase (they depend only on the active set), and the next event of
     * each phase is the earliest candidate at s0, ties broken by the smaller slope. hi is the first s at which
     * a different candidate would come first, or at which base's state at the start changes.
     */
    private static Piece piece(Flows f, int x, Timeline base, double s0) {
        int n = f.size.length;
        int m = base.finish.length;
        List<Double> times = base.rateTimes;
        Piece p = new Piece();
        int k = recordAt(base, s0);
        double tau;
        double[] sent;
        double[] baseRate = new double[m];
        if (k == NONE) {
            // before base's first download: nothing sent yet, the piece ends where that download starts
            tau = s0;
            sent = new double[m];
            p.hi = times.get(0);
        } else {
            tau = times.get(k);
            sent = sentAtRecord(base, k);
            int[] ids = base.rateFlows.get(k);
            double[] values = base.rateValues.get(k);
            for (int q = 0; q < ids.length; q++) {
                baseRate[ids[q]] = values[q];
            }
            p.hi = k + 1 < times.size() ? times.get(k + 1) : Double.POSITIVE_INFINITY;
        }
        p.fixed = new boolean[n];
        p.finA = new double[n];
        p.finB = new double[n];
        int[] state = new int[n];          // 0 waiting, 1 active, 2 done
        double[] ra = new double[n];       // remaining size a + b*s
        double[] rb = new double[n];
        for (int i = 0; i < n; i++) {
            if (i == x) {
                state[i] = 1;
                ra[i] = f.size[i];
            } else if (i < m && base.finish[i] <= tau + TIME_EPS) {
                state[i] = 2;
                p.fixed[i] = true;
            } else if (f.start[i] <= tau + TIME_EPS) {
                state[i] = 1;
                double r = i < m ? baseRate[i] : 0.0d;
                ra[i] = f.size[i] - (i < m ? sent[i] : 0.0d) + r * tau;
                rb[i] = -r;
            }
        }
        double na = 0.0d;                  // current time a + b*s; the run starts at s
        double nb = 1.0d;
        double cutLo = s0;                 // starts allowed by the downloads completed so far
        double cutUp = Double.POSITIVE_INFINITY;
        double[] rate = new double[n];
        double[] spare = new double[f.capacity.length];
        int[] users = new int[f.capacity.length];
        boolean[] open = new boolean[n];
        int[] active = new int[n];
        while (true) {
            int count = 0;
            double nextStart = Double.POSITIVE_INFINITY;
            for (int i = 0; i < n; i++) {
                if (state[i] == 1) {
                    active[count++] = i;
                } else if (state[i] == 0) {
                    nextStart = Math.min(nextStart, f.start[i]);
                }
            }
            if (count == 0 && Double.isInfinite(nextStart)) {
                break;
            }
            maxMinRates(f, active, count, rate, spare, users, open);
            // candidates: completion of each active download, and the next start
            int best = -1;                 // index into active, or count for the start event
            double bestA = 0.0d;
            double bestB = 0.0d;
            double bestV = Double.POSITIVE_INFINITY;
            for (int c = 0; c <= count; c++) {
                double ca;
                double cb;
                if (c < count) {
                    int i = active[c];
                    ca = na + ra[i] / rate[i];
                    cb = nb + rb[i] / rate[i];
                } else {
                    if (Double.isInfinite(nextStart)) {
                        continue;
                    }
                    ca = nextStart;
                    cb = 0.0d;
                }
                double v = ca + cb * s0;
                double tv = 1.0e-12d * Math.max(1.0d, Math.abs(v));
                if (best < 0 || v < bestV - tv || (v <= bestV + tv && cb < bestB - SLOPE_EPS)) {
                    best = c;
                    bestA = ca;
                    bestB = cb;
                    bestV = v;
                }
            }
            // events at the same time for every s of the piece, and the end of the piece
            boolean[] now = new boolean[count + 1];
            for (int c = 0; c <= count; c++) {
                double ca;
                double cb;
                if (c < count) {
                    int i = active[c];
                    ca = na + ra[i] / rate[i];
                    cb = nb + rb[i] / rate[i];
                } else {
                    if (Double.isInfinite(nextStart)) {
                        continue;
                    }
                    ca = nextStart;
                    cb = 0.0d;
                }
                double dv = (ca - bestA) + (cb - bestB) * s0;
                double db = cb - bestB;
                double tv = 1.0e-12d * Math.max(1.0d, Math.abs(bestV));
                if (Math.abs(dv) <= tv && Math.abs(db) <= 1.0e-12d * Math.max(1.0d, Math.abs(bestB))) {
                    now[c] = true;
                } else if (db < -SLOPE_EPS) {
                    p.hi = Math.min(p.hi, s0 + Math.max(dv, 0.0d) / -db);
                }
            }
            // advance to the event
            double da = bestA - na;
            double dbt = bestB - nb;
            for (int c = 0; c < count; c++) {
                int i = active[c];
                ra[i] -= rate[i] * da;
                rb[i] -= rate[i] * dbt;
            }
            na = bestA;
            nb = bestB;
            for (int c = 0; c < count; c++) {
                if (now[c]) {
                    int i = active[c];
                    state[i] = 2;
                    ra[i] = 0.0d;
                    rb[i] = 0.0d;
                    p.finA[i] = na;
                    p.finB[i] = nb;
                    if (i != x) {
                        // this completion time holds on all of [s0, p.hi): its promise may already rule the piece out
                        double rhs = f.promise[i] + PIECE_TOL - na;
                        if (nb > SLOPE_EPS) {
                            cutUp = Math.min(cutUp, rhs / nb);
                        } else if (nb < -SLOPE_EPS) {
                            cutLo = Math.max(cutLo, rhs / nb);
                        } else if (rhs - nb * s0 < 0.0d) {
                            cutLo = Double.POSITIVE_INFINITY;
                        }
                    }
                }
            }
            if (cutLo > cutUp || cutLo >= p.hi) {
                p.infeasible = true;
                break;
            }
            if (now[count]) {
                double tv = 1.0e-12d * Math.max(1.0d, Math.abs(nextStart));
                for (int i = 0; i < n; i++) {
                    if (state[i] == 0 && f.start[i] <= nextStart + tv) {
                        state[i] = 1;
                        ra[i] = f.size[i];
                        rb[i] = 0.0d;
                    }
                }
            }
        }
        double minStep = 1.0e-12d * (1.0d + Math.abs(s0));
        if (!(p.hi > s0 + minStep)) {
            p.hi = s0 + minStep;
        }
        return p;
    }

    /** Equal-weight max-min fair rates of the given active downloads (progressive filling). */
    private static void maxMinRates(Flows f, int[] active, int count, double[] rate, double[] spare, int[] users,
                                    boolean[] open) {
        System.arraycopy(f.capacity, 0, spare, 0, spare.length);
        Arrays.fill(users, 0);
        for (int a = 0; a < count; a++) {
            int i = active[a];
            open[i] = true;
            rate[i] = 0.0d;
            for (int l : f.path[i]) {
                users[l]++;
            }
        }
        int openCount = count;
        while (openCount > 0) {
            int bottleneck = NONE;
            double share = Double.POSITIVE_INFINITY;
            for (int l = 0; l < spare.length; l++) {
                if (users[l] > 0) {
                    double s = Math.max(0.0d, spare[l]) / users[l];
                    if (s < share) {
                        share = s;
                        bottleneck = l;
                    }
                }
            }
            for (int a = 0; a < count; a++) {
                int i = active[a];
                if (!open[i]) {
                    continue;
                }
                boolean uses = false;
                for (int l : f.path[i]) {
                    if (l == bottleneck) {
                        uses = true;
                        break;
                    }
                }
                if (uses) {
                    rate[i] = share;
                    open[i] = false;
                    openCount--;
                    for (int l : f.path[i]) {
                        spare[l] -= share;
                        users[l]--;
                    }
                }
            }
        }
    }

    /** Runs the downloads from their start times until all are complete; lateness beyond tolerance counts as late. */
    static Timeline run(Flows f, boolean record, double tolerance) {
        return runFrom(f, record, false, null, Double.NaN, tolerance);
    }

    /**
     * Runs the downloads until all are complete; a download completing later than promise + tolerance is late.
     * With base != null (the recorded timeline of the first base.finish.length downloads alone) the run starts
     * at time from with the state of base at that moment; this is exact when no other download starts before
     * from. Downloads that base completes by then cannot be affected and are not checked. With stopWhenLate the
     * run stops as soon as a download is known to be late (then only Timeline.late is meaningful).
     */
    static Timeline runFrom(final Flows f, boolean record, boolean stopWhenLate, Timeline base, double from,
                            double tolerance) {
        int n = f.size.length;
        double[] remaining = f.size.clone();
        double[] rate = new double[n];
        int[] state = new int[n];          // 0 waiting, 1 active, 2 done
        boolean[] fixed = new boolean[n];  // completed in base before from: not checked
        Timeline t = new Timeline();
        t.fixed = fixed;
        t.finish = new double[n];
        Arrays.fill(t.finish, Double.NaN);
        if (record) {
            t.rateTimes = new ArrayList<Double>();
            t.rateFlows = new ArrayList<int[]>();
            t.rateValues = new ArrayList<double[]>();
        }
        double now;
        if (base == null) {
            now = Double.POSITIVE_INFINITY;
            for (int i = 0; i < n; i++) {
                now = Math.min(now, f.start[i]);
            }
        } else {
            now = from;
            int m = base.finish.length;
            int kr = recordAt(base, from);
            double[] sent = kr == NONE ? new double[m] : sentAtRecord(base, kr).clone();
            if (kr != NONE && kr + 1 < base.rateTimes.size()) {
                double span = from - base.rateTimes.get(kr);
                int[] ids = base.rateFlows.get(kr);
                double[] values = base.rateValues.get(kr);
                for (int j = 0; j < ids.length; j++) {
                    sent[ids[j]] += values[j] * span;
                }
            }
            for (int i = 0; i < m; i++) {
                if (base.finish[i] <= from + TIME_EPS) {
                    state[i] = 2;
                    fixed[i] = true;
                    remaining[i] = 0.0d;
                    t.finish[i] = base.finish[i];
                } else if (f.start[i] <= from + TIME_EPS) {
                    remaining[i] = Math.max(0.0d, f.size[i] - sent[i]);
                }
            }
        }
        Integer[] boxed = new Integer[n];
        for (int i = 0; i < n; i++) {
            boxed[i] = i;
        }
        Arrays.sort(boxed, new Comparator<Integer>() {
            public int compare(Integer a, Integer b) {
                int c = Double.compare(f.start[a], f.start[b]);
                return c != 0 ? c : Integer.compare(a, b);
            }
        });
        int[] active = new int[n];
        int activeCount = 0;
        int waiting = 0;                   // next index in boxed to look at
        int left = 0;
        for (int i = 0; i < n; i++) {
            if (state[i] != 2) {
                left++;
            }
        }
        double[] spare = new double[f.capacity.length];
        int[] users = new int[f.capacity.length];
        boolean[] open = new boolean[n];
        while (left > 0) {
            while (waiting < n && f.start[boxed[waiting]] <= now + TIME_EPS) {
                int i = boxed[waiting++];
                if (state[i] == 0) {
                    state[i] = 1;
                    active[activeCount++] = i;
                }
            }
            if (activeCount == 0) {
                if (record) {
                    // an idle gap: nothing is transferred until the next download starts
                    t.rateTimes.add(now);
                    t.rateFlows.add(new int[0]);
                    t.rateValues.add(new double[0]);
                }
                now = f.start[boxed[waiting]];
                continue;
            }
            // Equal-weight max-min fair rates of the active downloads (progressive filling).
            System.arraycopy(f.capacity, 0, spare, 0, spare.length);
            Arrays.fill(users, 0);
            for (int a = 0; a < activeCount; a++) {
                int i = active[a];
                open[i] = true;
                for (int l : f.path[i]) {
                    users[l]++;
                }
            }
            int openCount = activeCount;
            while (openCount > 0) {
                int bottleneck = NONE;
                double share = Double.POSITIVE_INFINITY;
                for (int l = 0; l < spare.length; l++) {
                    if (users[l] > 0) {
                        double s = Math.max(0.0d, spare[l]) / users[l];
                        if (s < share) {
                            share = s;
                            bottleneck = l;
                        }
                    }
                }
                for (int a = 0; a < activeCount; a++) {
                    int i = active[a];
                    if (!open[i]) {
                        continue;
                    }
                    boolean uses = false;
                    for (int l : f.path[i]) {
                        if (l == bottleneck) {
                            uses = true;
                            break;
                        }
                    }
                    if (uses) {
                        rate[i] = share;
                        open[i] = false;
                        openCount--;
                        for (int l : f.path[i]) {
                            spare[l] -= share;
                            users[l]--;
                        }
                    }
                }
            }
            if (record) {
                int[] ids = new int[activeCount];
                double[] values = new double[activeCount];
                int[] sorted = Arrays.copyOf(active, activeCount);
                Arrays.sort(sorted);
                for (int j = 0; j < activeCount; j++) {
                    ids[j] = sorted[j];
                    values[j] = rate[sorted[j]];
                }
                t.rateTimes.add(now);
                t.rateFlows.add(ids);
                t.rateValues.add(values);
            }
            // Next event: a start or a completion.
            double next = waiting < n ? f.start[boxed[waiting]] : Double.POSITIVE_INFINITY;
            for (int a = 0; a < activeCount; a++) {
                int i = active[a];
                if (rate[i] > 0.0d) {
                    next = Math.min(next, now + remaining[i] / rate[i]);
                }
            }
            if (Double.isInfinite(next)) {
                throw new IllegalStateException("Image downloads stuck at t=" + now);
            }
            if (stopWhenLate) {
                // an active download completes at the earliest at the next event
                for (int a = 0; a < activeCount; a++) {
                    int i = active[a];
                    if (next > f.promise[i] + tolerance) {
                        t.late = i;
                        return t;
                    }
                }
            }
            for (int a = 0; a < activeCount; a++) {
                int i = active[a];
                remaining[i] -= rate[i] * (next - now);
            }
            now = next;
            for (int a = 0; a < activeCount; ) {
                int i = active[a];
                if (remaining[i] <= Math.max(1.0e-12d, rate[i] * DONE_TIME)) {
                    state[i] = 2;
                    remaining[i] = 0.0d;
                    t.finish[i] = now;
                    left--;
                    active[a] = active[--activeCount];
                } else {
                    a++;
                }
            }
        }
        if (record) {
            t.rateTimes.add(now);
            t.rateFlows.add(new int[0]);
            t.rateValues.add(new double[0]);
        }
        for (int i = 0; i < n; i++) {
            if (fixed[i]) {
                continue;
            }
            t.excess = Math.max(t.excess, t.finish[i] - f.promise[i]);
            if (t.late == NONE && t.finish[i] > f.promise[i] + tolerance) {
                t.late = i;
            }
        }
        return t;
    }
}

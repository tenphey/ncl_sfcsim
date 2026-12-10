package net.gripps.cloud.nfv.listscheduling;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Transfer-level records of NHEFT's image downloads for the slack study (experiments 31s-34s; prepared by Candy,
 * 2026-12-09). Record design: external/paper/AINA2027v2/seminar_reocrd/1209/20261209_缺失数据记录_ZH_Candy.md.
 *
 * <p>Output only. NHEFT calls it after each decision with copies of its state (promises) and with timelines it has
 * already computed; nothing here is read back by the scheduler. Active only when NFVUtil.nheft_slack_log &gt; 0.
 *
 * <p>Lines, all key=value pairs separated by spaces (times in s, sizes in MB, rates in MB/s, exact doubles):
 * <ul>
 * <li>[NHEFT-XFER] one per committed task: how its image arrives (new download, copy within a host, joining the
 *     VM's existing request, or no image), the candidate-search counts and, for a new download, its timeline facts.</li>
 * <li>[NHEFT-SHIFT] one per earlier download whose completion time changed with this commit.</li>
 * <li>[NHEFT-TIGHTEN] one per request whose promise this commit lowered.</li>
 * <li>[NHEFT-FINAL] one per download at the end of scheduling.</li>
 * <li>[NHEFT-SLACK] the per-workflow summary.</li>
 * <li>Level 2 only (witness workflows, for an offline replay): [NHEFT-W-BUSY] the chosen CPU's committed task
 *     intervals before each commit, and [NHEFT-W-LINK] the table of physical links.</li>
 * </ul>
 */
final class NheftSlackLog {

    /** Times closer than this count as equal (the engine's check tolerance). */
    static final double TIME_TOL = FairShareEngine.CHECK_TOL;
    /** Rates closer than this (MB/s, plus a relative part) count as equal. */
    private static final double RATE_TOL = 1.0e-6d;

    /** What NHEFT decided for one task; filled by NHEFT, printed here. NaN or -1: not applicable. */
    static final class Event {
        long task;
        String kind;                    // download, copy, join or none
        String cpu = "-";
        String vm = "-";
        String source = "-";            // registry or the source VM id (download and copy)
        int flow = -1;                  // engine index of a new download
        int root = -1;                  // download that carries the image (copy and join), or the new download
        double size = Double.NaN;
        int[] path = new int[0];
        double peak = Double.NaN;
        double release = Double.NaN;    // rho: the source has the image from here
        double start = Double.NaN;      // t0: the download starts
        double candidateArrival = Double.NaN;  // arrival found when the candidate was evaluated
        double promise = Double.NaN;    // the new request's promise (= the task start)
        double joinPromise = Double.NaN;
        double joinArrival = Double.NaN;
        double dataReady = Double.NaN;  // D
        double taskStart = Double.NaN;  // S
        double exec = Double.NaN;
        double taskFinish = Double.NaN;
        String tighten = "-";           // forward or copy when the commit tightens its source
        List<double[]> busy;            // level 2: the chosen CPU's committed [start, finish] before the commit
    }

    /** NHEFT's download state just before a commit (taken before any promise changes). */
    static final class Snapshot {
        FairShareEngine.Timeline timeline;   // committed downloads (null before the first commit)
        double[] flowPromise;                // promise of every committed download
        double[] requestPromise;             // promise of every committed request (downloads and copies)
    }

    private final int level;
    private long seq;

    // counts of the current task's candidate search
    private int candidates;
    private int evaluated;
    private int searches;
    private int cacheHits;
    private int noStart;
    private int laterStart;

    // per download, by engine index
    private final List<Double> commitArrival = new ArrayList<Double>();
    private final List<Double> commitSlack = new ArrayList<Double>();
    private final List<Boolean> everLater = new ArrayList<Boolean>();
    private final List<Boolean> everEarlier = new ArrayList<Boolean>();

    // per-workflow summary
    private long tasks;
    private long downloads;
    private long copies;
    private long joins;
    private long noImage;
    private long withSlack;
    private long concurrentStart;
    private long usedSpare;
    private long zeroSlackOverlap;
    private long waited;
    private long tightenTriggers;
    private long tightenedRequests;
    private long shiftsLater;
    private long shiftsEarlier;
    private long sumCandidates;
    private long sumEvaluated;
    private long sumSearches;
    private long sumCacheHits;
    private long sumNoStart;
    private long sumLaterStart;

    NheftSlackLog(int level) {
        this.level = level;
    }

    /** Start of a task's candidate evaluation: downloadCandidates pairs need a new network download. */
    void beginTask(int downloadCandidates) {
        this.candidates = downloadCandidates;
        this.evaluated = 0;
        this.searches = 0;
        this.cacheHits = 0;
        this.noStart = 0;
        this.laterStart = 0;
    }

    void evaluated() {
        this.evaluated++;
    }

    void cacheHit() {
        this.cacheHits++;
    }

    void searched(boolean found, boolean laterThanRelease) {
        this.searches++;
        if (!found) {
            this.noStart++;
        } else if (laterThanRelease) {
            this.laterStart++;
        }
    }

    /**
     * One committed task. flows and after describe the committed downloads after the commit (after was recorded
     * with rates); requestPromise, requestRoot and requestCopy describe every committed request after the commit.
     */
    void commit(Event e, Snapshot before, FairShareEngine.Flows flows, FairShareEngine.Timeline after,
                double[] requestPromise, int[] requestRoot, boolean[] requestCopy) {
        this.seq++;
        this.tasks++;
        int base = before.timeline == null ? 0 : before.timeline.finish.length;

        // earlier downloads whose completion moved
        int later = 0;
        int earlier = 0;
        for (int k = 0; k < base; k++) {
            double f0 = before.timeline.finish[k];
            double f1 = after.finish[k];
            double d = f1 - f0;
            if (Math.abs(d) <= TIME_TOL) {
                continue;
            }
            if (d > 0.0d) {
                later++;
                this.everLater.set(k, Boolean.TRUE);
            } else {
                earlier++;
                this.everEarlier.set(k, Boolean.TRUE);
            }
            System.out.println("[NHEFT-SHIFT] seq=" + this.seq + " flow=" + k + " F0=" + f0 + " F1=" + f1
                    + " dF=" + d + " promise0=" + before.flowPromise[k] + " promise1=" + flows.promise[k]);
        }
        this.shiftsLater += later;
        this.shiftsEarlier += earlier;

        // requests whose promise this commit lowered
        int tightened = 0;
        for (int i = 0; i < before.requestPromise.length && i < requestPromise.length; i++) {
            if (requestPromise[i] < before.requestPromise[i] - TIME_TOL) {
                tightened++;
                System.out.println("[NHEFT-TIGHTEN] seq=" + this.seq + " request=" + i + " root=" + requestRoot[i]
                        + " copy=" + (requestCopy[i] ? 1 : 0) + " promise0=" + before.requestPromise[i]
                        + " promise1=" + requestPromise[i] + " reason=" + e.tighten);
            }
        }
        if (!"-".equals(e.tighten)) {
            this.tightenTriggers++;
        }
        this.tightenedRequests += tightened;

        StringBuilder line = new StringBuilder();
        line.append("[NHEFT-XFER] seq=").append(this.seq).append(" task=").append(e.task).append(" kind=").append(e.kind)
                .append(" cpu=").append(e.cpu).append(" vm=").append(e.vm)
                .append(" D=").append(e.dataReady).append(" S=").append(e.taskStart)
                .append(" exec=").append(e.exec).append(" finish=").append(e.taskFinish)
                .append(" cand=").append(this.candidates).append(" evaluated=").append(this.evaluated)
                .append(" searches=").append(this.searches).append(" cacheHits=").append(this.cacheHits)
                .append(" noStart=").append(this.noStart).append(" laterStart=").append(this.laterStart)
                .append(" shiftedLater=").append(later).append(" shiftedEarlier=").append(earlier)
                .append(" tighten=").append(e.tighten).append(" tightened=").append(tightened);
        if ("download".equals(e.kind)) {
            this.downloads++;
            int x = e.flow;
            if (x != base || x >= after.finish.length) {
                throw new IllegalStateException("Slack log: new download " + x + " is not the last of " + base);
            }
            double arrival = after.finish[x];
            double slack = e.promise - arrival;
            this.commitArrival.add(arrival);
            this.commitSlack.add(slack);
            this.everLater.add(Boolean.FALSE);
            this.everEarlier.add(Boolean.FALSE);
            if (slack > TIME_TOL) {
                this.withSlack++;
            }
            if (e.start - e.release > TIME_TOL) {
                this.waited++;
            }
            int[] concurrency = this.concurrencyAtStart(flows, after, x);
            if (concurrency[0] > 0) {
                this.concurrentStart++;
            }
            boolean[] spare = this.spareUse(flows, before, after, x);
            if (spare[0]) {
                this.usedSpare++;
            }
            if (spare[1]) {
                this.zeroSlackOverlap++;
            }
            line.append(" flow=").append(x).append(" source=").append(e.source).append(" size=").append(e.size)
                    .append(" path=").append(join(e.path)).append(" peak=").append(e.peak)
                    .append(" release=").append(e.release).append(" start=").append(e.start)
                    .append(" F=").append(arrival).append(" Fcand=").append(e.candidateArrival)
                    .append(" promise=").append(e.promise).append(" slack=").append(slack)
                    .append(" concurrent=").append(concurrency[0])
                    .append(" rateAtStart=").append(concurrency[1] < 0 ? Double.NaN : rateOf(after, concurrency[1], x))
                    .append(" usedSpare=").append(spare[0] ? 1 : 0)
                    .append(" zeroSlackOverlap=").append(spare[1] ? 1 : 0);
        } else if ("copy".equals(e.kind)) {
            this.copies++;
            line.append(" root=").append(e.root).append(" source=").append(e.source)
                    .append(" F=").append(e.root >= 0 ? after.finish[e.root] : Double.NaN)
                    .append(" promise=").append(e.promise);
        } else if ("join".equals(e.kind)) {
            this.joins++;
            line.append(" root=").append(e.root).append(" joinPromise=").append(e.joinPromise)
                    .append(" joinArrival=").append(e.joinArrival);
        } else {
            this.noImage++;
        }
        System.out.println(line);

        if (this.level >= 2 && e.busy != null) {
            StringBuilder b = new StringBuilder();
            for (double[] interval : e.busy) {
                if (b.length() > 0) {
                    b.append(';');
                }
                b.append(interval[0]).append(',').append(interval[1]);
            }
            System.out.println("[NHEFT-W-BUSY] seq=" + this.seq + " cpu=" + e.cpu + " intervals=" + b);
        }

        this.sumCandidates += this.candidates;
        this.sumEvaluated += this.evaluated;
        this.sumSearches += this.searches;
        this.sumCacheHits += this.cacheHits;
        this.sumNoStart += this.noStart;
        this.sumLaterStart += this.laterStart;
    }

    /** End of scheduling: the final state of every download and the per-workflow summary. */
    void finish(FairShareEngine.Flows flows, FairShareEngine.Timeline last, String[] linkNames) {
        int n = last == null ? 0 : last.finish.length;
        long laterFlows = 0;
        long laterWithSlack = 0;
        long earlierFlows = 0;
        for (int k = 0; k < n; k++) {
            boolean wasLater = this.everLater.get(k);
            boolean wasEarlier = this.everEarlier.get(k);
            laterFlows += wasLater ? 1 : 0;
            earlierFlows += wasEarlier ? 1 : 0;
            if (wasLater && this.commitSlack.get(k) > TIME_TOL) {
                laterWithSlack++;
            }
            System.out.println("[NHEFT-FINAL] flow=" + k + " Fcommit=" + this.commitArrival.get(k)
                    + " Ffinal=" + last.finish[k] + " promise=" + flows.promise[k]
                    + " slackCommit=" + this.commitSlack.get(k) + " slackFinal=" + (flows.promise[k] - last.finish[k])
                    + " everLater=" + (wasLater ? 1 : 0) + " everEarlier=" + (wasEarlier ? 1 : 0));
        }
        if (this.level >= 2 && flows != null) {
            for (int l = 0; l < flows.capacity.length; l++) {
                System.out.println("[NHEFT-W-LINK] id=" + l + " name=" + linkNames[l] + " capacity=" + flows.capacity[l]);
            }
        }
        System.out.println("[NHEFT-SLACK] tasks=" + this.tasks + " downloads=" + this.downloads
                + " copies=" + this.copies + " joins=" + this.joins + " noImage=" + this.noImage
                + " withSlack=" + this.withSlack + " laterFlows=" + laterFlows + " laterWithSlack=" + laterWithSlack
                + " earlierFlows=" + earlierFlows + " shiftsLater=" + this.shiftsLater
                + " shiftsEarlier=" + this.shiftsEarlier + " concurrentStart=" + this.concurrentStart
                + " usedSpare=" + this.usedSpare + " zeroSlackOverlap=" + this.zeroSlackOverlap
                + " waited=" + this.waited + " tightenTriggers=" + this.tightenTriggers
                + " tightenedRequests=" + this.tightenedRequests + " candidates=" + this.sumCandidates
                + " evaluated=" + this.sumEvaluated + " searches=" + this.sumSearches
                + " cacheHits=" + this.sumCacheHits + " noStart=" + this.sumNoStart
                + " laterStart=" + this.sumLaterStart);
    }

    // ----- timeline helpers (read only) -----

    /**
     * {number of other downloads active on a link of x when x starts, record index where x starts or -1}.
     */
    private int[] concurrencyAtStart(FairShareEngine.Flows flows, FairShareEngine.Timeline t, int x) {
        int k = recordAt(t, flows.start[x]);
        if (k < 0) {
            return new int[]{0, -1};
        }
        // the first record from here on in which x is active
        int records = t.rateTimes.size();
        while (k < records && indexOf(t.rateFlows.get(k), x) < 0) {
            if (t.rateTimes.get(k) > flows.start[x] + TIME_TOL) {
                return new int[]{0, -1};
            }
            k++;
        }
        if (k >= records) {
            return new int[]{0, -1};
        }
        int count = 0;
        for (int other : t.rateFlows.get(k)) {
            if (other != x && sharesLink(flows.path[other], flows.path[x])) {
                count++;
            }
        }
        return new int[]{count, k};
    }

    /**
     * {used spare capacity, overlapped a zero-slack download}. x used spare capacity if on some interval of
     * positive length and some link of its path: x has a positive rate, at least one other download uses that
     * link, every download on the link has the same rate as before the commit, and before the commit the link was
     * not full. x overlapped a zero-slack download if on some such link and interval an earlier download whose
     * slack before the commit was zero (within TIME_TOL) was active together with x.
     */
    private boolean[] spareUse(FairShareEngine.Flows flows, Snapshot before, FairShareEngine.Timeline after, int x) {
        boolean spare = false;
        boolean zero = false;
        double from = flows.start[x];
        double to = after.finish[x];
        if (!(to - from > TIME_TOL) || after.rateTimes == null) {
            return new boolean[]{false, false};
        }
        TreeSet<Double> cuts = new TreeSet<Double>();
        cuts.add(from);
        cuts.add(to);
        addCuts(cuts, after, from, to);
        if (before.timeline != null) {
            addCuts(cuts, before.timeline, from, to);
        }
        Double a = null;
        for (Double b : cuts) {
            if (a != null && b - a > TIME_TOL) {
                double mid = 0.5d * (a + b);
                Map<Integer, Double> now = rates(after, mid);
                Double rx = now.get(x);
                if (rx != null && rx > RATE_TOL) {
                    Map<Integer, Double> was = before.timeline == null ? new HashMap<Integer, Double>()
                            : rates(before.timeline, mid);
                    for (int l : flows.path[x]) {
                        boolean others = false;
                        boolean same = true;
                        double usedBefore = 0.0d;
                        for (Map.Entry<Integer, Double> entry : now.entrySet()) {
                            int k = entry.getKey();
                            if (k == x || !contains(flows.path[k], l)) {
                                continue;
                            }
                            others = true;
                            Double r0 = was.get(k);
                            if (!equalRates(entry.getValue(), r0 == null ? 0.0d : r0)) {
                                same = false;
                            }
                            if (entry.getValue() > RATE_TOL && k < before.flowPromise.length
                                    && before.flowPromise[k] - before.timeline.finish[k] <= TIME_TOL) {
                                zero = true;
                            }
                        }
                        for (Map.Entry<Integer, Double> entry : was.entrySet()) {
                            int k = entry.getKey();
                            if (!contains(flows.path[k], l)) {
                                continue;
                            }
                            usedBefore += entry.getValue();
                            if (!now.containsKey(k) && entry.getValue() > RATE_TOL) {
                                same = false;   // active on the link before the commit, not after
                            }
                        }
                        if (others && same && usedBefore < flows.capacity[l] - RATE_TOL) {
                            spare = true;
                        }
                    }
                }
                if (spare && zero) {
                    break;
                }
            }
            a = b;
        }
        return new boolean[]{spare, zero};
    }

    private static void addCuts(TreeSet<Double> cuts, FairShareEngine.Timeline t, double from, double to) {
        if (t.rateTimes == null) {
            return;
        }
        for (Double time : t.rateTimes) {
            if (time > from && time < to) {
                cuts.add(time);
            }
        }
    }

    /** Rates of the downloads active at time t (empty if none). */
    private static Map<Integer, Double> rates(FairShareEngine.Timeline t, double time) {
        Map<Integer, Double> map = new HashMap<Integer, Double>();
        int k = recordAt(t, time);
        if (k < 0 || k + 1 >= t.rateTimes.size()) {
            return map;   // before the first or after the last record: nothing is transferred
        }
        int[] ids = t.rateFlows.get(k);
        double[] values = t.rateValues.get(k);
        for (int j = 0; j < ids.length; j++) {
            map.put(ids[j], values[j]);
        }
        return map;
    }

    private static double rateOf(FairShareEngine.Timeline t, int k, int x) {
        int j = indexOf(t.rateFlows.get(k), x);
        return j < 0 ? Double.NaN : t.rateValues.get(k)[j];
    }

    /** Index of the last record starting at or before time, or -1. */
    private static int recordAt(FairShareEngine.Timeline t, double time) {
        if (t.rateTimes == null || t.rateTimes.isEmpty() || time < t.rateTimes.get(0)) {
            return -1;
        }
        int lo = 0;
        int hi = t.rateTimes.size() - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (t.rateTimes.get(mid) <= time) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return lo;
    }

    private static boolean equalRates(double a, double b) {
        return Math.abs(a - b) <= RATE_TOL + 1.0e-9d * Math.max(Math.abs(a), Math.abs(b));
    }

    private static boolean sharesLink(int[] a, int[] b) {
        for (int l : a) {
            if (contains(b, l)) {
                return true;
            }
        }
        return false;
    }

    private static boolean contains(int[] path, int link) {
        for (int l : path) {
            if (l == link) {
                return true;
            }
        }
        return false;
    }

    private static int indexOf(int[] ids, int x) {
        for (int j = 0; j < ids.length; j++) {
            if (ids[j] == x) {
                return j;
            }
        }
        return -1;
    }

    private static String join(int[] path) {
        StringBuilder b = new StringBuilder();
        for (int l : path) {
            if (b.length() > 0) {
                b.append(';');
            }
            b.append(l);
        }
        return b.length() == 0 ? "-" : b.toString();
    }
}

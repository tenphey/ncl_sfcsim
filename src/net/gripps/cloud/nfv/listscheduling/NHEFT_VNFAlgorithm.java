package net.gripps.cloud.nfv.listscheduling;

import net.gripps.cloud.CloudUtil;
import net.gripps.cloud.core.Cloud;
import net.gripps.cloud.core.CloudEnvironment;
import net.gripps.cloud.core.ComputeHost;
import net.gripps.cloud.core.VCPU;
import net.gripps.cloud.core.VM;
import net.gripps.cloud.nfv.NFVEnvironment;
import net.gripps.cloud.nfv.NFVUtil;
import net.gripps.cloud.nfv.sfc.BandwidthTimeSlot;
import net.gripps.cloud.nfv.sfc.CompositeBandwidthSlot;
import net.gripps.cloud.nfv.sfc.SFC;
import net.gripps.cloud.nfv.sfc.VNF;

import net.gripps.clustering.common.aplmodel.DataDependence;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * NHEFT: DHEFT + bandwidth-aware concurrent image download.
 *
 * Dynamic behavior:
 * - Reuse cached image source when available.
 * - Track link occupancy with slots.
 * - During download simulation, task bandwidth changes over time as other tasks end/start.
 */
public class NHEFT_VNFAlgorithm extends DHEFT_VNFAlgorithm {

    // Policy comparison tolerance; transfer simulation uses exact half-open boundaries.
    private static final double EPS = 0.000001d;
    // NHEFT policy: image download/share must be evaluated by dynamic bandwidth slots only.

    // Keyed by logical link id (DC pair / host pair), value is the time-slot BW occupancy model.
    // 按“逻辑链路ID（DC对/Host对）”索引带宽时隙，用于记录和查询带宽占用。
    private final Map<String, BandwidthTimeSlot> linkSlotMap;

    public NHEFT_VNFAlgorithm(CloudEnvironment env, SFC sfc) {
        super(env, sfc);
        this.linkSlotMap = new HashMap<String, BandwidthTimeSlot>();
        // The fair-sharing model does not model the core utilization cap; with cap 100 it can never bind
        // (two threads per core, one task per thread, task usage at most 80).
        if (this.constrainedMode == 1 && NFVUtil.core_max_usage < 100) {
            throw new IllegalStateException("Fair-sharing NHEFT requires core_max_usage=100, got " + NFVUtil.core_max_usage);
        }
        if (NFVUtil.nheft_vcpu_eft_tolerance > 0.0d
                || NFVUtil.nheft_vcpu_open_requires_comp_advantage == 1
                || NFVUtil.nheft_vcpu_open_requires_drt_advantage == 1
                || NFVUtil.nheft_vcpu_open_requires_irt_advantage == 1) {
            throw new IllegalStateException("Fair-sharing NHEFT has no vCPU tolerance or opening gates; set them to 0");
        }
    }

    //Data:2026-04-14
    /**
     * NHEFT uses absolute-time link simulation, so EST must read absolute DL start/finish.
     * Base getDLInfo() is duration/queue based and can underestimate when plan.startTime > 0.
     */
    @Override
    protected HashMap<String, Double> getDLInfo(VNF vnf, VCPU vcpu) {
        // Return absolute download [start, finish] on the global timeline.
        // 返回全局时间轴上的下载开始/结束时刻（不是单纯时长）。
        HashMap<String, Double> map = new HashMap<String, Double>();
        map.put("start", 0.0d);
        map.put("finish", 0.0d);

        if (NFVUtil.cloud_container_dl_mode != 1) {
            return map;
        }

        VM vm = this.findVM(vcpu);
        if (vm == null) {
            map.put("start", (double) NFVUtil.MAXValue);
            map.put("finish", (double) NFVUtil.MAXValue);
            return map;
        }

        DownloadPlan plan = this.findBestPlan(vnf, vcpu, false);
        if (plan != null) {
            map.put("start", plan.startTime);
            map.put("finish", plan.finishTime);
        } else {
            // No source/path is not the same as an already available image.
            map.put("start", (double) NFVUtil.MAXValue);
            map.put("finish", (double) NFVUtil.MAXValue);
        }
        return map;
    }

    @Override
    public double calcDownloadImageTime(VNF vnf, VCPU vcpu) {
        // Compatibility path for callers that still expect a duration.
        // 兼容旧调用方：这里返回“下载时长”，而不是绝对完成时刻。
        VM vm = this.findVM(vcpu);
        if (vm == null) {
            return NFVUtil.MAXValue;
        }

        DownloadPlan plan = this.findBestPlan(vnf, vcpu, false);
        if (plan == null) {
            return NFVUtil.MAXValue;
        }
        // Base getDLInfo() expects duration, not absolute finish time.
        return Math.max(0.0d, plan.finishTime - plan.startTime);
    }

    // ===== Fair-sharing image transfers (fair-sharing-notes/FAIR_SHARING_DESIGN_ZH_Candy.md) ===============
    //
    // A committed task's start and finish never change. Every image download must be complete by its promise
    // (the start of the task that first needs it, or earlier when a copy depends on it). Active downloads share
    // every link equally; the scheduler only decides when a download starts: as early as possible such that every
    // committed download still meets its promise (FairShareEngine). NHEFT chooses, for the current task, the
    // (CPU, image source) pair that finishes it earliest; only the current task's times are computed.

    /** Printed as [NHEFT-MODEL]; marks outputs of this transfer model. */
    public static final String MODEL_REVISION = "fair-sharing";

    /** One image delivered once to one VM: a network download or a copy between VMs of one host. */
    private static final class FsRequest {
        final String key;
        final String vmId;
        final double size;
        final VM sourceVM;          // null: the image registry
        final FsRequest source;     // request that delivers the source copy; null: the image registry
        final int[] path;           // physical links; empty: copy inside one host (no network time)
        final double peak;          // path peak rate
        double release;             // the download may start from here (registry 0, else the source's arrival)
        double start;               // when the download starts (chosen at commit, then fixed)
        double promise;             // complete by then
        int flow = -1;              // index in the engine input (downloads only)
        final List<VNF> subscribers = new ArrayList<VNF>();   // tasks using this image; the first issued it

        FsRequest(String key, String vmId, double size, VM sourceVM, FsRequest source, int[] path, double peak) {
            this.key = key;
            this.vmId = vmId;
            this.size = size;
            this.sourceVM = sourceVM;
            this.source = source;
            this.path = path;
            this.peak = peak;
        }

        boolean isCopy() {
            return this.path.length == 0;
        }
    }

    /** A (CPU, image source) pair of the current task. */
    private static final class FsCandidate {
        VCPU cpu;
        double exec;
        double dataReady;
        List<double[]> busy;        // committed [start, finish] on the CPU, by start
        FsRequest newRequest;       // a new download or copy to the task's VM
        FsRequest joined;           // the VM's existing request for this image
        String sourceKey = "";      // "" for the registry or no choice, else the source VM id
        double bound;               // lower bound of the finish time
        double start;
        double finish;
        double imageReady;
        double downloadStart;
        boolean evaluated;
    }

    /**
     * Download plan of the current task for one (VM, source): the earliest safe start and the image arrival depend
     * on the committed downloads, the path (source host, VM's host), the size and the release, not on the CPU;
     * only the cutoff giveUpAt differs between the CPUs of one VM. Cleared for every task.
     */
    private static final class FsPlan {
        double start = Double.NaN;                         // safe start found (NaN: none found yet)
        double imageReady;                                 // image arrival when starting at start
        double noStartUpTo = Double.NEGATIVE_INFINITY;     // no safe start up to this cutoff
    }

    private final Map<String, FsPlan> fsPlans = new HashMap<String, FsPlan>();
    private final List<FsRequest> fsRequests = new ArrayList<FsRequest>();
    private final List<FsRequest> fsFlows = new ArrayList<FsRequest>();
    private final Map<String, FsRequest> fsRequestByKey = new HashMap<String, FsRequest>();
    private final Map<String, Integer> fsLinkIndex = new HashMap<String, Integer>();
    private final List<Double> fsLinkCapacity = new ArrayList<Double>();
    /** Committed downloads on the current timeline. */
    private FairShareEngine.Timeline fsTimeline;
    /** Start and finish of every task when it was committed; they must never change. */
    private final Map<Long, double[]> fsCommitted = new HashMap<Long, double[]>();
    /** Transfer-level records for the slack study (NFVUtil.nheft_slack_log > 0); output only, never read back. */
    private final NheftSlackLog fsLog = NFVUtil.nheft_slack_log > 0 ? new NheftSlackLog(NFVUtil.nheft_slack_log) : null;

    @Override
    public void scheduleVNF(VNF vnf, HashMap<String, VCPU> map) {
        if (this.scheduleVirtualBoundary(vnf, map)) {
            this.fsCommitted.put(vnf.getIDVector().get(1), new double[]{vnf.getStartTime(), vnf.getFinishTime()});
            return;
        }
        List<FsCandidate> candidates = new ArrayList<FsCandidate>();
        List<String> prefixes = new ArrayList<String>(map.keySet());
        Collections.sort(prefixes);
        for (String prefix : prefixes) {
            VCPU cpu = map.get(prefix);
            if (cpu.getVMID() == null || this.env.getGlobal_vmMap().get(cpu.getVMID()) == null) {
                continue;
            }
            this.fsAddCandidates(vnf, cpu, candidates);
        }
        // Exact candidates first; new downloads are simulated in order of their lower bound, and one whose bound
        // is later than the best finish found so far cannot win.
        FsCandidate best = null;
        List<FsCandidate> downloads = new ArrayList<FsCandidate>();
        for (FsCandidate c : candidates) {
            if (c.evaluated) {
                best = this.fsBetter(c, best) ? c : best;
            } else {
                downloads.add(c);
            }
        }
        Collections.sort(downloads, new Comparator<FsCandidate>() {
            public int compare(FsCandidate a, FsCandidate b) {
                return Double.compare(a.bound, b.bound);
            }
        });
        this.fsPlans.clear();
        if (this.fsLog != null) {
            this.fsLog.beginTask(downloads.size());
        }
        for (FsCandidate c : downloads) {
            if (best != null && c.bound > best.finish + EPS) {
                break;
            }
            if (this.fsEvaluateDownload(c, best == null ? Double.POSITIVE_INFINITY : best.finish)) {
                best = this.fsBetter(c, best) ? c : best;
            }
        }
        if (best == null) {
            throw new IllegalStateException("No feasible VM-bound vCPU candidate for VNF " + vnf.getIDVector().get(1));
        }
        if (NFVUtil.debug_nheft == 1) {
            this.trace("[NHEFT-SELECT]", this.formatVNF(vnf) + " -> " + this.formatVCPU(best.cpu)
                    + ", source=" + (best.sourceKey.isEmpty() ? "registry/none" : best.sourceKey)
                    + ", start=" + best.start + ", finish=" + best.finish + ", imageReady=" + best.imageReady);
        }
        this.fsCommit(vnf, best);
    }

    private static boolean fsNeedsImage(VNF vnf) {
        return NFVUtil.cloud_container_dl_mode == 1 && vnf.getImageSize() > 0L;
    }

    /** Adds every (CPU, image source) pair of vnf on cpu; pairs without a new network download are exact. */
    private void fsAddCandidates(VNF vnf, VCPU cpu, List<FsCandidate> list) {
        double exec = this.calcExecTime(vnf.getWorkLoad(), cpu);
        double dataReady = this.calcDeadLine(vnf, cpu).get("arrival_time");
        List<double[]> busy = this.fsBusy(cpu);
        if (!fsNeedsImage(vnf)) {
            list.add(this.fsExact(cpu, exec, dataReady, busy, null, null, "", 0.0d));
            return;
        }
        VM vm = this.findVM(cpu);
        String key = vm.getVMID() + NFVUtil.DELIMITER + vnf.getType();
        FsRequest existing = this.fsRequestByKey.get(key);
        if (existing != null) {
            // One request per (VM, image): the task waits for the existing request's promise.
            list.add(this.fsExact(cpu, exec, dataReady, busy, null, existing, "", existing.promise));
            return;
        }
        ComputeHost dst = this.getHostByVCPU(cpu);
        ComputeHost registry = ((NFVEnvironment) this.env).getDockerRepository();
        list.add(this.fsDownload(cpu, exec, dataReady, busy,
                this.fsNewRequest(key, vm, vnf, null, null, registry, dst, 0.0d), ""));
        List<FsRequest> peers = new ArrayList<FsRequest>();
        String suffix = NFVUtil.DELIMITER + vnf.getType();
        for (FsRequest q : this.fsRequests) {
            if (q.key.equals(q.vmId + suffix) && !q.vmId.equals(vm.getVMID())) {
                peers.add(q);
            }
        }
        Collections.sort(peers, new Comparator<FsRequest>() {
            public int compare(FsRequest a, FsRequest b) {
                return a.vmId.compareTo(b.vmId);
            }
        });
        for (FsRequest q : peers) {
            VM srcVM = this.env.getGlobal_vmMap().get(q.vmId);
            ComputeHost src = this.getHostByPrefix(srcVM.getHostID());
            if (src == null) {
                continue;
            }
            // Variant B: the copy relies on the source's current arrival, which becomes the source's promise.
            double arrival = this.fsArrival(q);
            FsRequest copy = this.fsNewRequest(key, vm, vnf, srcVM, q, src, dst, arrival);
            if (copy.isCopy()) {
                list.add(this.fsExact(cpu, exec, dataReady, busy, copy, null, q.vmId, arrival));
            } else {
                list.add(this.fsDownload(cpu, exec, dataReady, busy, copy, q.vmId));
            }
        }
    }

    /** A pair whose image readiness is already known: no download, the VM's request, or a copy inside a host. */
    private FsCandidate fsExact(VCPU cpu, double exec, double dataReady, List<double[]> busy,
                                FsRequest copy, FsRequest joined, String sourceKey, double imageReady) {
        FsCandidate c = new FsCandidate();
        c.cpu = cpu;
        c.exec = exec;
        c.dataReady = dataReady;
        c.busy = busy;
        c.newRequest = copy;
        c.joined = joined;
        c.sourceKey = sourceKey;
        c.imageReady = imageReady;
        c.start = this.fsEarliestFit(busy, Math.max(dataReady, imageReady), exec);
        c.finish = c.start + exec;
        c.bound = c.finish;
        c.evaluated = true;
        return c;
    }

    /** A pair with a new network download; evaluated later with the engine. */
    private FsCandidate fsDownload(VCPU cpu, double exec, double dataReady, List<double[]> busy,
                                   FsRequest q, String sourceKey) {
        FsCandidate c = new FsCandidate();
        c.cpu = cpu;
        c.exec = exec;
        c.dataReady = dataReady;
        c.busy = busy;
        c.newRequest = q;
        c.sourceKey = sourceKey;
        c.bound = this.fsEarliestFit(busy, Math.max(dataReady, q.release + q.size / q.peak), exec) + exec;
        return c;
    }

    private FsRequest fsNewRequest(String key, VM vm, VNF vnf, VM sourceVM, FsRequest source,
                                   ComputeHost src, ComputeHost dst, double release) {
        int[] path = this.fsPath(src, dst);
        double peak = Double.POSITIVE_INFINITY;
        for (int l : path) {
            peak = Math.min(peak, this.fsLinkCapacity.get(l));
        }
        FsRequest q = new FsRequest(key, vm.getVMID(), (double) vnf.getImageSize(), sourceVM, source, path, peak);
        q.release = release;
        return q;
    }

    /**
     * Physical links of a transfer: NICs (full duplex) and, across data centers, both external links. The image
     * registry sends through its own NIC (repository_bw); within one host a copy needs no link.
     */
    private int[] fsPath(ComputeHost src, ComputeHost dst) {
        boolean sameDC = src.getDcID().longValue() == dst.getDcID().longValue();
        if (sameDC && src.getMachineID() == dst.getMachineID()) {
            return new int[0];
        }
        List<Integer> links = new ArrayList<Integer>();
        links.add(this.fsLink("NicOut^" + src.getPrefix(), src.getBw()));
        if (!sameDC) {
            links.add(this.fsLink("DCExtOut^" + src.getDcID(), this.env.getDcMap().get(src.getDcID()).getBw()));
            links.add(this.fsLink("DCExtIn^" + dst.getDcID(), this.env.getDcMap().get(dst.getDcID()).getBw()));
        }
        links.add(this.fsLink("NicIn^" + dst.getPrefix(), dst.getBw()));
        int[] path = new int[links.size()];
        for (int k = 0; k < path.length; k++) {
            path[k] = links.get(k);
        }
        return path;
    }

    private int fsLink(String name, long capacity) {
        Integer index = this.fsLinkIndex.get(name);
        if (index == null) {
            if (capacity <= 0L) {
                throw new IllegalStateException("Link " + name + " has no capacity");
            }
            index = this.fsLinkCapacity.size();
            this.fsLinkIndex.put(name, index);
            this.fsLinkCapacity.add((double) capacity);
        }
        return index;
    }

    /** Committed [start, finish] intervals of the CPU's tasks, by start time. */
    private List<double[]> fsBusy(VCPU cpu) {
        List<double[]> busy = new ArrayList<double[]>();
        for (VNF f : cpu.getVnfQueue()) {
            busy.add(new double[]{f.getStartTime(), f.getFinishTime()});
        }
        Collections.sort(busy, new Comparator<double[]>() {
            public int compare(double[] a, double[] b) {
                return Double.compare(a[0], b[0]);
            }
        });
        return busy;
    }

    /** Earliest start >= ready at which the task fits on the CPU without moving a committed task (HEFT insertion). */
    private double fsEarliestFit(List<double[]> busy, double ready, double exec) {
        double previousFinish = 0.0d;
        for (double[] b : busy) {
            double s = Math.max(ready, previousFinish);
            if (s + exec <= b[0]) {
                return s;
            }
            previousFinish = Math.max(previousFinish, b[1]);
        }
        return Math.max(ready, previousFinish);
    }

    /** Current arrival of a request's image on its VM. */
    private double fsArrival(FsRequest q) {
        return q.isCopy() ? this.fsArrival(q.source) : this.fsTimeline.finish[q.flow];
    }

    /** First moment the image of a request moves (a copy: when its source copy is complete). */
    private double fsStartOf(FsRequest q) {
        return q.isCopy() ? this.fsArrival(q.source) : q.start;
    }

    /** The download that actually carries a request's image over the network. */
    private static FsRequest fsRoot(FsRequest q) {
        return q.isCopy() ? fsRoot(q.source) : q;
    }

    /** Lowers a request's promise, and those of the copies it relies on, to time t. */
    private static void fsTighten(FsRequest q, double t) {
        q.promise = Math.min(q.promise, t);
        if (q.isCopy()) {
            fsTighten(q.source, t);
        }
    }

    /**
     * Earliest start of a task with a new download q. The download starts at the earliest time at which every
     * committed download still meets its promise under equal sharing; the task starts when the image and the
     * data have arrived and the CPU has room. Returns false if the task cannot finish by bestFinish.
     */
    private boolean fsEvaluateDownload(FsCandidate c, double bestFinish) {
        if (this.fsLog != null) {
            this.fsLog.evaluated();
        }
        FsRequest q = c.newRequest;
        // a download starting later than this cannot finish the task by bestFinish even at the path peak rate
        double giveUpAt = bestFinish + EPS - c.exec - q.size / q.peak;
        // Another CPU of the same VM may already have searched this (VM, source). The search scans start times
        // upward and gives up at the first one beyond giveUpAt, so a found start beyond this CPU's cutoff, or a
        // failure up to a cutoff at least as late, gives the same answer as searching again.
        String planKey = q.vmId + NFVUtil.DELIMITER + c.sourceKey;
        FsPlan plan = this.fsPlans.get(planKey);
        if (plan == null) {
            plan = new FsPlan();
            this.fsPlans.put(planKey, plan);
        } else if (!Double.isNaN(plan.start)) {
            if (this.fsLog != null) {
                this.fsLog.cacheHit();
            }
            return plan.start <= giveUpAt && this.fsPlace(c, plan.start, plan.imageReady);
        } else if (giveUpAt <= plan.noStartUpTo) {
            if (this.fsLog != null) {
                this.fsLog.cacheHit();
            }
            return false;
        }
        FsRequest sourceRoot = q.source == null ? null : fsRoot(q.source);
        FairShareEngine.Flows flows = this.fsFlowsInput(q, q.release, sourceRoot, q.release);
        int x = this.fsFlows.size();
        FairShareEngine.Timeline[] verified = new FairShareEngine.Timeline[1];
        double start = FairShareEngine.earliestSafeStart(flows, x, q.release, giveUpAt, this.fsTimeline, verified);
        if (this.fsLog != null) {
            this.fsLog.searched(!Double.isInfinite(start), start > q.release + NheftSlackLog.TIME_TOL);
        }
        if (Double.isInfinite(start)) {
            plan.noStartUpTo = Math.max(plan.noStartUpTo, giveUpAt);
            return false;
        }
        flows.start[x] = start;
        FairShareEngine.Timeline t = verified[0];
        int late;
        if (t != null) {
            // the search already ran exactly this schedule; repeat only its check, on the original promises
            late = FairShareEngine.lateIndex(flows, t, FairShareEngine.CHECK_TOL);
        } else {
            t = FairShareEngine.runFrom(flows, false, false, this.fsTimeline, start, FairShareEngine.CHECK_TOL);
            late = t.late;
        }
        if (late != FairShareEngine.NONE) {
            throw new IllegalStateException("Safe start breaks the promise of download " + late);
        }
        plan.start = start;
        plan.imageReady = t.finish[x];
        return this.fsPlace(c, start, t.finish[x]);
    }

    /** Times of a download candidate whose download starts at start and delivers the image at imageReady. */
    private boolean fsPlace(FsCandidate c, double start, double imageReady) {
        c.downloadStart = start;
        c.imageReady = imageReady;
        c.start = this.fsEarliestFit(c.busy, Math.max(c.dataReady, c.imageReady), c.exec);
        c.finish = c.start + c.exec;
        c.evaluated = true;
        return true;
    }

    /**
     * Engine input of the committed downloads, plus extra (if not null) starting at extraStart with no promise of
     * its own (it is checked by the caller), and with root's promise lowered to rootPromise (if root is not null).
     */
    private FairShareEngine.Flows fsFlowsInput(FsRequest extra, double extraStart, FsRequest root, double rootPromise) {
        int base = this.fsFlows.size();
        int n = base + (extra == null ? 0 : 1);
        FairShareEngine.Flows f = new FairShareEngine.Flows();
        f.capacity = new double[this.fsLinkCapacity.size()];
        for (int l = 0; l < f.capacity.length; l++) {
            f.capacity[l] = this.fsLinkCapacity.get(l);
        }
        f.size = new double[n];
        f.path = new int[n][];
        f.start = new double[n];
        f.promise = new double[n];
        for (int i = 0; i < base; i++) {
            FsRequest q = this.fsFlows.get(i);
            f.size[i] = q.size;
            f.path[i] = q.path;
            f.start[i] = q.start;
            f.promise[i] = q == root ? Math.min(q.promise, rootPromise) : q.promise;
        }
        if (extra != null) {
            f.size[base] = extra.size;
            f.path[base] = extra.path;
            f.start[base] = extraStart;
            f.promise[base] = Double.POSITIVE_INFINITY;
        }
        return f;
    }

    /** Earlier finish first; ties by image arrival, CPU and source (registry first, then VM id). */
    private boolean fsBetter(FsCandidate a, FsCandidate b) {
        if (b == null) {
            return true;
        }
        if (Math.abs(a.finish - b.finish) > EPS) {
            return a.finish < b.finish;
        }
        if (Math.abs(a.imageReady - b.imageReady) > EPS) {
            return a.imageReady < b.imageReady;
        }
        int cpu = a.cpu.getPrefix().compareTo(b.cpu.getPrefix());
        if (cpu != 0) {
            return cpu < 0;
        }
        return a.sourceKey.compareTo(b.sourceKey) < 0;
    }

    /** Commits the chosen pair: the task's times are fixed; downloads are re-run and their times written back. */
    private void fsCommit(VNF vnf, FsCandidate c) {
        // slack study: the download state before this commit changes any promise (null when the log is off)
        NheftSlackLog.Snapshot logBefore = this.fsLog == null ? null : this.fsLogSnapshot();
        VCPU cpu = c.cpu;
        FsRequest q = c.newRequest;
        if (q != null) {
            if (q.isCopy()) {
                // A copy inside a host is ready when its source is; the source must arrive before the task starts.
                fsTighten(q.source, c.start);
            } else if (q.source != null) {
                fsTighten(q.source, q.release);
            }
            if (!q.isCopy()) {
                q.start = c.downloadStart;
            }
            q.promise = c.start;
            if (!q.isCopy()) {
                q.flow = this.fsFlows.size();
                this.fsFlows.add(q);
            }
            this.fsRequests.add(q);
            this.fsRequestByKey.put(q.key, q);
            q.subscribers.add(vnf);
        } else if (c.joined != null) {
            c.joined.subscribers.add(vnf);
        }
        vnf.setStartTime(c.start);
        vnf.setFinishTime(c.finish);
        vnf.setEST(c.start);
        vnf.setvCPUID(cpu.getPrefix());
        vnf.setDlStartTime(0.0d);
        vnf.setDlFinishTime(0.0d);
        this.addVNFQueue(cpu, vnf);
        cpu.setFinishTimeAtClusteringPhase(this.calcCT(cpu));
        this.assignedVCPUMap.put(cpu.getPrefix(), cpu);
        Long dcID = NFVUtil.getIns().getDCID(cpu.getPrefix());
        Long hostID = NFVUtil.getIns().getHostID(cpu.getPrefix());
        ComputeHost host = this.env.getDcMap().get(dcID).getComputeHostMap().get(hostID);
        this.hostSet.put(dcID + NFVUtil.DELIMITER + hostID, host);
        this.unScheduledVNFSet.remove(vnf.getIDVector().get(1));
        this.updateFreeList(vnf);
        this.fsCommitted.put(vnf.getIDVector().get(1), new double[]{c.start, c.finish});

        this.fsTimeline = FairShareEngine.run(this.fsFlowsInput(null, 0.0d, null, 0.0d), true, FairShareEngine.CHECK_TOL);
        if (this.fsTimeline.late != FairShareEngine.NONE) {
            throw new IllegalStateException("Image download " + this.fsTimeline.late + " misses its promise");
        }
        for (FsRequest r : this.fsRequests) {
            double start = this.fsStartOf(r);
            double arrival = this.fsArrival(r);
            for (int k = 0; k < r.subscribers.size(); k++) {
                // The task that issued the request carries its transfer. Later tasks on the VM reuse the image:
                // their download window is empty, at the image's arrival.
                VNF s = r.subscribers.get(k);
                s.setDlStartTime(k == 0 ? start : arrival);
                s.setDlFinishTime(arrival);
            }
        }
        if (q != null && !q.isCopy()) {
            boolean fromRepo = q.sourceVM == null;
            this.recordImageDownload(fromRepo, this.fsStartOf(q), this.fsArrival(q));
            this.recordImageDownloadSource(vnf, true, fromRepo, q.sourceVM);
        } else {
            this.recordImageDownloadSource(vnf, false, false, null);
        }
        if (this.fsLog != null) {
            this.fsLogCommit(vnf, c, logBefore);
        }
    }

    // ----- Slack study (NFVUtil.nheft_slack_log > 0): output only; nothing below is read by the scheduler -----

    /** Copies of the promises and the current timeline, taken before a commit changes anything. */
    private NheftSlackLog.Snapshot fsLogSnapshot() {
        NheftSlackLog.Snapshot s = new NheftSlackLog.Snapshot();
        s.timeline = this.fsTimeline;
        s.flowPromise = new double[this.fsFlows.size()];
        for (int i = 0; i < s.flowPromise.length; i++) {
            s.flowPromise[i] = this.fsFlows.get(i).promise;
        }
        s.requestPromise = new double[this.fsRequests.size()];
        for (int i = 0; i < s.requestPromise.length; i++) {
            s.requestPromise[i] = this.fsRequests.get(i).promise;
        }
        return s;
    }

    /** Hands the committed decision of vnf, and the state after the commit, to the slack log. */
    private void fsLogCommit(VNF vnf, FsCandidate c, NheftSlackLog.Snapshot before) {
        NheftSlackLog.Event e = new NheftSlackLog.Event();
        FsRequest q = c.newRequest;
        e.task = vnf.getIDVector().get(1);
        e.cpu = c.cpu.getPrefix();
        e.vm = String.valueOf(c.cpu.getVMID());
        e.dataReady = c.dataReady;
        e.taskStart = c.start;
        e.exec = c.exec;
        e.taskFinish = c.finish;
        e.busy = c.busy;
        if (q != null) {
            e.source = q.sourceVM == null ? "registry" : q.sourceVM.getVMID();
            e.promise = q.promise;
            if (q.isCopy()) {
                e.kind = "copy";
                e.root = fsRoot(q).flow;
                e.tighten = "copy";
            } else {
                e.kind = "download";
                e.flow = q.flow;
                e.root = q.flow;
                e.size = q.size;
                e.path = q.path;
                e.peak = q.peak;
                e.release = q.release;
                e.start = q.start;
                e.candidateArrival = c.imageReady;
                e.tighten = q.source != null ? "forward" : "-";
            }
        } else if (c.joined != null) {
            e.kind = "join";
            e.root = fsRoot(c.joined).flow;
            e.joinPromise = c.joined.promise;
            e.joinArrival = this.fsArrival(c.joined);
        } else {
            e.kind = "none";
        }
        int n = this.fsRequests.size();
        double[] promise = new double[n];
        int[] root = new int[n];
        boolean[] copy = new boolean[n];
        for (int i = 0; i < n; i++) {
            FsRequest r = this.fsRequests.get(i);
            promise[i] = r.promise;
            root[i] = fsRoot(r).flow;
            copy[i] = r.isCopy();
        }
        this.fsLog.commit(e, before, this.fsFlowsInput(null, 0.0d, null, 0.0d), this.fsTimeline, promise, root, copy);
    }

    /** Names of the physical links by engine index. */
    private String[] fsLinkNames() {
        String[] names = new String[this.fsLinkCapacity.size()];
        for (Map.Entry<String, Integer> entry : this.fsLinkIndex.entrySet()) {
            names[entry.getValue()] = entry.getKey();
        }
        return names;
    }

    /**
     * Checks the committed downloads: every physical link stays within capacity, every download delivers its
     * whole image and meets its promise, and no task's start or finish changed after it was committed.
     */
    private void fsValidateTimeline() {
        FairShareEngine.Flows flows = this.fsFlowsInput(null, 0.0d, null, 0.0d);
        FairShareEngine.Timeline t = FairShareEngine.run(flows, true, FairShareEngine.CHECK_TOL);
        if (t.late != FairShareEngine.NONE) {
            throw new IllegalStateException("Image download " + t.late + " misses its promise");
        }
        int records = t.rateTimes.size();
        double[] bytes = new double[flows.size.length];
        for (int k = 0; k + 1 < records; k++) {
            double[] use = new double[flows.capacity.length];
            int[] ids = t.rateFlows.get(k);
            double[] values = t.rateValues.get(k);
            double span = t.rateTimes.get(k + 1) - t.rateTimes.get(k);
            for (int j = 0; j < ids.length; j++) {
                for (int l : flows.path[ids[j]]) {
                    use[l] += values[j];
                }
                bytes[ids[j]] += values[j] * span;
            }
            for (int l = 0; l < use.length; l++) {
                if (use[l] > flows.capacity[l] * (1.0d + 1.0e-9d) + 1.0e-6d) {
                    throw new IllegalStateException("Link capacity exceeded at t=" + t.rateTimes.get(k));
                }
            }
        }
        for (int i = 0; i < bytes.length; i++) {
            if (Math.abs(bytes[i] - flows.size[i]) > Math.max(1.0e-6d, flows.size[i] * 1.0e-6d)) {
                throw new IllegalStateException("Download " + i + " delivered " + bytes[i] + " of " + flows.size[i] + " MB");
            }
        }
        for (Map.Entry<Long, double[]> e : this.fsCommitted.entrySet()) {
            VNF v = this.sfc.findVNFByLastID(e.getKey());
            if (v.getStartTime() != e.getValue()[0] || v.getFinishTime() != e.getValue()[1]) {
                throw new IllegalStateException("Task " + e.getKey() + " moved after it was committed");
            }
        }
        if (this.fsCommitted.size() != this.sfc.getVnfMap().size()) {
            throw new IllegalStateException("Not every task was committed");
        }
    }

    private DownloadPlan findBestPlan(VNF vnf, VCPU targetVCPU, boolean commit) {
        // Find the fastest source plan for this target:
        // 1) repo as candidate A
        // 2) every cache-eligible VM as candidate B
        // choose the one with minimum finishTime.
        // 为目标vCPU选择最快下载方案：
        // 先评估repo，再评估所有可复用缓存VM，最终选择finishTime最小的方案。
        VM targetVM = this.findVM(targetVCPU);
        if (targetVM == null) {
            return null;
        }

        if (NFVUtil.cloud_container_dl_mode != 1 || vnf.getImageSize() <= 0L) {
            // Zero-size image means no transfer is needed regardless of source choice.
            DownloadPlan zero = new DownloadPlan();
            zero.startTime = 0.0d;
            zero.finishTime = 0.0d;
            zero.fromRepo = false;
            zero.sourceVM = targetVM;
            return zero;
        }

        double targetReady = this.getImageReadyTimeOnVM(targetVM, vnf.getType());
        if (targetReady == 0.0d) {
            DownloadPlan zero = new DownloadPlan();
            zero.startTime = 0.0d;
            zero.finishTime = 0.0d;
            zero.fromRepo = false;
            zero.sourceVM = targetVM;
            return zero;
        }

        // Candidate A: Docker repository
        DownloadPlan best = this.buildPlanFromRepo(vnf, targetVCPU, 0.0d);

        // Candidate B: cache VMs that have this image type in typeSet.
        // Keep this optimistic enough for the dynamic model: if typeSet says the image exists,
        // let the plan builder evaluate it directly instead of applying extra ready-time pruning.
        Iterator<VM> vmIte = this.env.getGlobal_vmMap().values().iterator();
        while (vmIte.hasNext()) {
            VM srcVM = vmIte.next();
            if (srcVM == null) {
                continue;
            }
            double srcReady = this.getImageReadyTimeOnVM(srcVM, vnf.getType());
            if (srcReady >= NFVUtil.MAXValue) {
                continue;
            }
            ComputeHost srcHost = this.getHostByPrefix(srcVM.getHostID());
            if (srcHost == null) {
                continue;
            }
            DownloadPlan candidate = this.buildPlanFromHost(vnf, targetVCPU, srcHost, false, srcReady);
            if (candidate != null) {
                candidate.sourceVM = srcVM;
            }
            if (candidate != null && (best == null || candidate.finishTime < best.finishTime)) {
                best = candidate;
            }
        }

        // NHEFT policy: keep image transfer planning fully dynamic.
        // Do not fallback to DHEFT-style static queue estimation here.

        // Optional debug output: when enabled print chosen plan details
        if (best != null) {
            try {
                if (NFVUtil.debug_nheft == 1) {
                    System.out.println("[NHEFT-DEBUG] VNF=" + vnf.getIDVector().get(1)
                            + " target=" + (targetVCPU != null ? targetVCPU.getPrefix() : "null")
                            + " planStart=" + best.startTime
                            + " planFinish=" + best.finishTime
                            + " fromRepo=" + best.fromRepo);
                    if (best.dynamicResult != null) {
                        double dynDur = Math.max(0.0d, best.finishTime - best.startTime);
                        double statDur = this.calcImageComTimeFromRepo(vnf, targetVCPU);
                        System.out.println("[NHEFT-DEBUG] dynDur=" + dynDur + " statDur=" + statDur);
                    }
                }
            } catch (Exception _e) {
                // ignore
            }
        }

        // Persist the selected dynamic reservation so later VNFs see real link occupancy.
        // 将选中的动态预留写回，确保后续VNF能够看到真实的链路占用。
        if (commit && best != null && best.dynamicResult != null) {
            double transferred = best.dynamicResult.transferredBytes();
            if (Math.abs(transferred - vnf.getImageSize()) > imageTransferByteTolerance(vnf.getImageSize()))
                throw new IllegalStateException("Incomplete image transfer for VNF " + vnf.getIDVector().get(1));
            String taskId = this.makeTaskId(vnf, targetVCPU, best.fromRepo);
            this.commitDynamicReservation(taskId, best.dcSlot, best.hostSlot, best.dynamicResult);
        } else if (commit && best != null) {
            // No dynamic segment means either local cache hit (duration ~= 0)
            // or no transfer reservation is needed for this plan.
            if (NFVUtil.debug_nheft == 1 && (best.finishTime - best.startTime) > EPS) {
                System.out.println("[NHEFT-WARN] Non-zero image transfer plan without dynamic segments: VNF="
                        + vnf.getIDVector().get(1)
                        + ", target=" + targetVCPU.getPrefix()
                        + ", fromRepo=" + best.fromRepo
                        + ", planStart=" + best.startTime
                        + ", planFinish=" + best.finishTime);
            }
        }

        return best;
    }

    private DownloadPlan chooseStableBestPlan(VNF vnf, VCPU targetVCPU, DownloadPlan dynamicBest) {
        DownloadPlan best = this.applyPessimismGuard(vnf, targetVCPU, dynamicBest);
        DownloadPlan staticBest = this.findBestStaticPlan(vnf, targetVCPU);

        if (best == null) {
            return staticBest;
        }
        if (staticBest == null) {
            return best;
        }
        if (staticBest.finishTime <= best.finishTime + EPS) {
            return staticBest;
        }
        return best;
    }

    private DownloadPlan findBestStaticPlan(VNF vnf, VCPU targetVCPU) {
        VM targetVM = this.findVM(targetVCPU);
        if (targetVM == null) {
            return null;
        }

        double targetReady = this.getStaticImageReadyTimeOnVM(targetVM, vnf.getType());
        if (targetVM.containsType(vnf.getType()) && targetReady <= EPS) {
            DownloadPlan zero = new DownloadPlan();
            zero.startTime = 0.0d;
            zero.finishTime = 0.0d;
            zero.fromRepo = false;
            zero.sourceVM = targetVM;
            return zero;
        }

        DownloadPlan best = this.buildStaticRepoPlan(vnf, targetVCPU);
        Iterator<VM> vmIte = this.env.getGlobal_vmMap().values().iterator();
        while (vmIte.hasNext()) {
            VM vm = vmIte.next();
            if (vm == null) {
                continue;
            }
            double srcReady = this.getStaticImageReadyTimeOnVM(vm, vnf.getType());
            if (srcReady >= NFVUtil.MAXValue) {
                continue;
            }
            DownloadPlan candidate = this.buildStaticVmSourcePlan(vnf, targetVCPU, vm);
            if (candidate == null) {
                continue;
            }
            if (best == null || candidate.finishTime < best.finishTime) {
                best = candidate;
            }
        }
        return best;
    }

    private DownloadPlan buildStaticRepoPlan(VNF vnf, VCPU targetVCPU) {
        DownloadPlan plan = new DownloadPlan();
        plan.fromRepo = true;
        plan.sourceVM = null;

        double queueTail = 0.0d;
        if (targetVCPU.getDlQueue() != null && !targetVCPU.getDlQueue().isEmpty()) {
            queueTail = targetVCPU.getDlQueue().getLast().getDlFinishTime();
        }
        double duration = this.calcImageComTimeFromRepo(vnf, targetVCPU);
        if (duration >= NFVUtil.MAXValue) {
            return null;
        }

        plan.startTime = queueTail;
        plan.finishTime = queueTail + duration;
        return plan;
    }

    private DownloadPlan buildStaticVmSourcePlan(VNF vnf, VCPU targetVCPU, VM sourceVM) {
        if (sourceVM == null) {
            return null;
        }

        VM targetVM = this.findVM(targetVCPU);
        if (targetVM == null) {
            return null;
        }

        double readyTime = this.getStaticImageReadyTimeOnVM(sourceVM, vnf.getType());
        if (readyTime >= NFVUtil.MAXValue) {
            return null;
        }

        double sourceBusyUntil = sourceVM.getDlQueueFinishTime();
        double start = Math.max(readyTime, sourceBusyUntil);
        double duration;

        if (sourceVM.getVMID().equals(targetVM.getVMID())) {
            duration = 0.0d;
        } else {
            ComputeHost srcHost = this.env.getGlobal_hostMap().get(sourceVM.getHostID());
            ComputeHost dstHost = this.env.getGlobal_hostMap().get(targetVM.getHostID());
            if (srcHost == null || dstHost == null) {
                return null;
            }

            long dataSize = vnf.getImageSize();
            long bw = Math.min(srcHost.getBw(), dstHost.getBw());
            if (bw <= 0) {
                return null;
            }
            duration = CloudUtil.getRoundedValue((double) dataSize / (double) bw);
        }

        DownloadPlan plan = new DownloadPlan();
        plan.sourceVM = sourceVM;
        plan.fromRepo = false;
        plan.startTime = start;
        plan.finishTime = start + duration;
        return plan;
    }

    private double getStaticImageReadyTimeOnVM(VM vm, int type) {
        if (vm == null) {
            return NFVUtil.MAXValue;
        }

        double readyFromRegistry = vm.getImageReadyTime(type);
        if (readyFromRegistry < NFVUtil.MAXValue) {
            return readyFromRegistry;
        }

        if (!vm.containsType(type)) {
            return NFVUtil.MAXValue;
        }

        boolean foundProducer = false;
        double readyTime = 0.0d;
        Iterator<VCPU> vmVcpuIte = vm.getvCPUMap().values().iterator();
        while (vmVcpuIte.hasNext()) {
            VCPU vmVcpu = vmVcpuIte.next();
            Iterator<VNF> qIte = vmVcpu.getVnfQueue().iterator();
            while (qIte.hasNext()) {
                VNF qVnf = qIte.next();
                if (qVnf.getType() != type) {
                    continue;
                }
                foundProducer = true;
                double cachedReady = qVnf.getDlFinishTime();
                if (cachedReady <= 0.0d) {
                    cachedReady = qVnf.getFinishTime();
                }
                if (cachedReady > readyTime) {
                    readyTime = cachedReady;
                }
            }
        }

        return foundProducer ? readyTime : 0.0d;
    }

    private DownloadPlan applyDHEFTUpperBound(VNF vnf, VCPU targetVCPU, DownloadPlan best) {
        if (best == null) {
            return null;
        }
        HashMap<String, Double> staticInfo = super.getDLInfo(vnf, targetVCPU);
        if (staticInfo == null) {
            return best;
        }
        Double staticStartObj = staticInfo.get("start");
        Double staticFinishObj = staticInfo.get("finish");
        if (staticStartObj == null || staticFinishObj == null) {
            return best;
        }
        double staticStart = staticStartObj.doubleValue();
        double staticFinish = staticFinishObj.doubleValue();
        if (staticStart >= NFVUtil.MAXValue || staticFinish >= NFVUtil.MAXValue) {
            return best;
        }
        if (staticFinish + EPS >= best.finishTime) {
            return best;
        }

        DownloadPlan bounded = new DownloadPlan();
        bounded.startTime = staticStart;
        bounded.finishTime = staticFinish;
        // Static bounded fallback should be treated conservatively as a repo-based plan
        // since we don't have source VM id from super.getDLInfo().
        bounded.fromRepo = true;
        bounded.sourceVM = null;
        return bounded;
    }

    private DownloadPlan applyPessimismGuard(VNF vnf, VCPU targetVCPU, DownloadPlan best) {
        if (best == null) {
            return null;
        }
        if (!best.fromRepo) {
            return best;
        }
        double dynamicDur = Math.max(0.0d, best.finishTime - best.startTime);
        double staticDur = this.calcImageComTimeFromRepo(vnf, targetVCPU);
        if (staticDur <= 0.0d || staticDur >= NFVUtil.MAXValue) {
            return best;
        }
        if (dynamicDur <= staticDur) {
            return best;
        }

        // Anchor bounded pre-download near arrival to avoid huge early pessimistic tails.
        double arrival = this.calcDeadLine(vnf, targetVCPU).get("arrival_time");
        double start = Math.max(0.0d, arrival - staticDur);

        DownloadPlan bounded = new DownloadPlan();
        bounded.startTime = start;
        bounded.finishTime = start + staticDur;
        bounded.fromRepo = best.fromRepo;
        bounded.sourceVM = best.sourceVM;
        bounded.dcSlot = best.dcSlot;
        bounded.hostSlot = best.hostSlot;
        bounded.dynamicResult = best.dynamicResult;
        return bounded;
    }

    private DownloadPlan buildPlanFromRepo(VNF vnf, VCPU targetVCPU, double earliestStart) {
        NFVEnvironment nEnv = (NFVEnvironment) this.env;
        ComputeHost repo = nEnv.getDockerRepository();
        return this.buildPlanFromHost(vnf, targetVCPU, repo, true, earliestStart);
    }

    private DownloadPlan buildPlanFromHost(VNF vnf, VCPU targetVCPU, ComputeHost srcHost, boolean fromRepo, double earliestStart) {
        // Build one concrete plan from a fixed source host to the target host.
        // 从一个固定源主机构建到目标主机的具体下载计划。
        ComputeHost dstHost = this.getHostByVCPU(targetVCPU);
        if (dstHost == null || srcHost == null) {
            return null;
        }

        // Same physical host within the same DC => no download needed.
        // 仅在“同一个DC里的同一台物理机”时，才把下载时间视为 0。
        if (srcHost.getDcID().longValue() == dstHost.getDcID().longValue()
                && srcHost.getMachineID() == dstHost.getMachineID()) {
            DownloadPlan p = new DownloadPlan();
            p.startTime = Math.max(0.0d, earliestStart);
            p.finishTime = p.startTime;
            p.fromRepo = fromRepo;
            return p;
        }

        long dataSize = vnf.getImageSize();
        long srcDCID = srcHost.getDcID();
        long dstDCID = dstHost.getDcID();

        Cloud srcCloud = this.env.getDcMap().get(srcDCID);
        Cloud dstCloud = this.env.getDcMap().get(dstDCID);
        if (srcCloud == null || dstCloud == null) {
            return null;
        }

        long dcCap = NFVUtil.MAXValue;
        if (srcDCID != dstDCID) {
            dcCap = Math.min(srcCloud.getBw(), dstCloud.getBw());
        }

        long hostCap = Math.min(srcHost.getBw(), dstHost.getBw());
        long maxTransferBW = Math.min(dcCap, hostCap);
        if (maxTransferBW <= 0) {
            return null;
        }

        BandwidthTimeSlot dcSlot = null;
        if (srcDCID != dstDCID) {
            dcSlot = this.dcPathSlot(srcDCID, dstDCID, dcCap, srcCloud, dstCloud);
        }

        BandwidthTimeSlot hostSlot = this.hostPathSlot(srcHost, dstHost, hostCap);

        // Keep pre-download close to execution demand to avoid excessive early reservations.
        double arrival = this.calcDeadLine(vnf, targetVCPU).get("arrival_time");
        double roughDuration = (double) dataSize / (double) maxTransferBW;
        double searchFrom = Math.max(Math.max(0.0d, earliestStart), arrival - roughDuration);
        double baselineStart = this.findEarliestPositiveStart(dcSlot, hostSlot, searchFrom);
        double start = this.adjustDownloadStartForVariant(
                vnf,
                targetVCPU,
                dcSlot,
                hostSlot,
                maxTransferBW,
                dataSize,
                baselineStart
        );
        start = Math.max(start, earliestStart);
        DynamicResult res = this.simulateDynamicDownload(start, dataSize, maxTransferBW, dcSlot, hostSlot);

        DownloadPlan p = new DownloadPlan();
        p.startTime = start;
        p.finishTime = res.finishTime;
        p.fromRepo = fromRepo;
        p.dynamicResult = res;
        p.dcSlot = dcSlot;
        p.hostSlot = hostSlot;
        return p;
    }

    private double getImageReadyTimeOnVM(VM vm, int type) {
        if (vm == null) {
            return NFVUtil.MAXValue;
        }

        double readyFromRegistry = vm.getImageReadyTime(type);
        if (readyFromRegistry < NFVUtil.MAXValue) {
            return readyFromRegistry;
        }

        if (!vm.containsType(type)) {
            return NFVUtil.MAXValue;
        }

        boolean foundProducer = false;
        double readyTime = NFVUtil.MAXValue;
        Iterator<VCPU> vmVcpuIte = vm.getvCPUMap().values().iterator();
        while (vmVcpuIte.hasNext()) {
            VCPU vmVcpu = vmVcpuIte.next();
            Iterator<VNF> qIte = vmVcpu.getVnfQueue().iterator();
            while (qIte.hasNext()) {
                VNF qVnf = qIte.next();
                if (qVnf.getType() != type) {
                    continue;
                }
                foundProducer = true;
                double cachedReady = qVnf.getDlFinishTime();
                if (cachedReady == 0.0d) {
                    return 0.0d;
                }
                if (cachedReady < readyTime) {
                    readyTime = cachedReady;
                }
            }
        }

        return foundProducer ? readyTime : 0.0d;
    }

    /**
     * Extension hook for variants (for example NPHEFT) that only want to adjust
     * the planned download start time while reusing all baseline NHEFT logic.
     */
    protected double adjustDownloadStartForVariant(VNF vnf,
                                                   VCPU targetVCPU,
                                                   BandwidthTimeSlot dcSlot,
                                                   BandwidthTimeSlot hostSlot,
                                                   long maxTransferBW,
                                                   long dataSize,
                                                   double baselineStart) {
        return baselineStart;
    }

    private double findEarliestPositiveStart(BandwidthTimeSlot dcSlot, BandwidthTimeSlot hostSlot, double fromTime) {
        // Scan timeline to find the first time point with strictly positive available BW.
        // 扫描时间轴，找到“可用带宽>0”的最早时刻作为下载起点候选。
        double t = Math.max(0.0d, fromTime);
        while (true) {
            long dcAvail = (dcSlot == null) ? NFVUtil.MAXValue : dcSlot.getAvailableBWAt(t);
            long hostAvail = (hostSlot == null) ? NFVUtil.MAXValue : hostSlot.getAvailableBWAt(t);
            if (Math.min(dcAvail, hostAvail) > 0) {
                return t;
            }

            double nextDc = (dcSlot == null) ? Double.MAX_VALUE : dcSlot.getNextChangeTime(t);
            double nextHost = (hostSlot == null) ? Double.MAX_VALUE : hostSlot.getNextChangeTime(t);
            double next = Math.min(nextDc, nextHost);
            if (next == Double.MAX_VALUE) {
                throw new IllegalStateException("No positive bandwidth available after " + t);
            }
            t = next;
        }
    }

    protected DynamicResult simulateDynamicDownload(double startTime,
                                                    long dataSize,
                                                    long maxTransferBW,
                                                    BandwidthTimeSlot dcSlot,
                                                    BandwidthTimeSlot hostSlot) {
        // Core NHEFT simulation:
        // advance on each BW-change boundary, allocate min(maxTransferBW, link-available),
        // and accumulate segments until all image bytes are transferred.
        // NHEFT核心：
        // 在每个带宽变化边界推进时间，按 min(链路可用, 最大传输带宽) 分配带宽，
        // 持续累积分段，直到镜像全部传完。
        DynamicResult result = new DynamicResult();
        if (!Double.isFinite(startTime) || startTime < 0 || dataSize < 0 || (dataSize > 0 && maxTransferBW <= 0))
            throw new IllegalArgumentException("Invalid dynamic transfer input");
        double t = startTime;
        double remaining = (double) dataSize;

        while (remaining > 0.0d) {
            long dcAvail = (dcSlot == null) ? NFVUtil.MAXValue : dcSlot.getAvailableBWAt(t);
            long hostAvail = (hostSlot == null) ? NFVUtil.MAXValue : hostSlot.getAvailableBWAt(t);
            long allocBW = Math.min(maxTransferBW, Math.min(dcAvail, hostAvail));

            double nextDc = (dcSlot == null) ? Double.MAX_VALUE : dcSlot.getNextChangeTime(t);
            double nextHost = (hostSlot == null) ? Double.MAX_VALUE : hostSlot.getNextChangeTime(t);
            double nextChange = Math.min(nextDc, nextHost);

            if (allocBW <= 0L) {
                if (nextChange == Double.MAX_VALUE) {
                    throw new IllegalStateException("Image transfer cannot make progress at " + t);
                }
                t = nextChange;
                continue;
            }

            if (nextChange == Double.MAX_VALUE) {
                double dur = remaining / (double) allocBW;
                double end = t + dur;
                this.addFinalTransferSegment(result, t, end, allocBW, dataSize);
                t = end;
                remaining = 0.0d;
                break;
            }

            double dur = nextChange - t;
            double transferable = dur * (double) allocBW;
            if (transferable >= remaining) {
                double needDur = remaining / (double) allocBW;
                double end = this.boundSegmentEnd(t + needDur, nextChange, allocBW, dcSlot, hostSlot);
                this.addFinalTransferSegment(result, t, end, allocBW, dataSize);
                t = end;
                remaining = 0.0d;
                break;
            } else {
                double end = this.boundSegmentEnd(t + dur, nextChange, allocBW, dcSlot, hostSlot);
                result.addSegment(t, end, allocBW);
                remaining -= transferable;
                t = end;
            }
        }

        result.finishTime = t;
        return result;
    }

    /**
     * t + (nextChange - t) can round one ULP past nextChange. The overshoot is harmless
     * while at least allocBW stays free from nextChange on, so that arithmetic is kept and
     * earlier results reproduce bit for bit. Only when less bandwidth is free there would
     * the segment become infeasible at commit, and it is cut exactly at nextChange.
     * t + (nextChange - t) 可能因舍入越过 nextChange 一个 ULP；只有越过后带宽不足时才截断。
     */
    private double boundSegmentEnd(double end, double nextChange, long allocBW,
                                   BandwidthTimeSlot dcSlot, BandwidthTimeSlot hostSlot) {
        if (end <= nextChange) {
            return end;
        }
        long dcAvail = (dcSlot == null) ? NFVUtil.MAXValue : dcSlot.getAvailableBWAt(nextChange);
        long hostAvail = (hostSlot == null) ? NFVUtil.MAXValue : hostSlot.getAvailableBWAt(nextChange);
        return (Math.min(dcAvail, hostAvail) < allocBW) ? nextChange : end;
    }

    private static double imageTransferByteTolerance(long dataSize) {
        return Math.max(1.0e-7, dataSize * 1.0e-9);
    }

    private void addFinalTransferSegment(DynamicResult result, double start, double end,
                                         long bandwidth, long dataSize) {
        // Subtraction at an event boundary can leave a sub-ULP remainder. Accept it
        // only when actual segments already satisfy the same byte check as commit.
        if (end == start && result.segmentCount > 0
                && Math.abs(result.transferredBytes() - dataSize) <= imageTransferByteTolerance(dataSize)) {
            return;
        }
        result.addSegment(start, end, bandwidth);
    }

    private void commitDynamicReservation(String taskId,
                                          BandwidthTimeSlot dcSlot,
                                          BandwidthTimeSlot hostSlot,
                                          DynamicResult result) {
        // Persist each simulated segment into slot occupancy to affect later tasks.
        // 将模拟出的每个分段写入带宽占用表，影响后续任务的可用带宽判断。
        // Check the whole trace before mutating either path resource.
        for (int i = 0; i < result.segmentCount; i++) {
            double s = result.startTimes[i], e = result.endTimes[i];
            long bw = result.bandwidths[i];
            if ((i > 0 && s < result.endTimes[i - 1])
                    || (dcSlot != null && dcSlot.getAvailableBW(s, e) < bw)
                    || (hostSlot != null && hostSlot.getAvailableBW(s, e) < bw))
                throw new IllegalStateException("Infeasible image reservation: " + taskId);
        }
        try {
            for (int i = 0; i < result.segmentCount; i++) {
                double s = result.startTimes[i];
                double e = result.endTimes[i];
                long bw = result.bandwidths[i];
                String segTaskId = taskId + "#seg" + i;
                if (dcSlot != null) {
                    if (!dcSlot.reserveBW(s, e, bw, segTaskId + "#dc"))
                        throw new IllegalStateException("DC reservation rejected: " + taskId);
                }
                if (hostSlot != null) {
                    if (!hostSlot.reserveBW(s, e, bw, segTaskId + "#host"))
                        throw new IllegalStateException("Host reservation rejected: " + taskId);
                }
            }
        } catch (RuntimeException failure) {
            for (int i = 0; i < result.segmentCount; i++) {
                if (dcSlot != null) dcSlot.releaseBWExact(taskId + "#seg" + i + "#dc");
                if (hostSlot != null) hostSlot.releaseBWExact(taskId + "#seg" + i + "#host");
            }
            throw failure;
        }
    }

    @Override
    public void validateSchedule() {
        super.validateSchedule();
        this.fsValidateTimeline();
        if (this.fsLog != null) {
            this.fsLog.finish(this.fsFlowsInput(null, 0.0d, null, 0.0d), this.fsTimeline, this.fsLinkNames());
        }
    }

    private void commitStaticReservation(String taskId,
                                         VNF vnf,
                                         VCPU targetVCPU,
                                         DownloadPlan plan) {
        if (plan == null) {
            return;
        }
        double duration = plan.finishTime - plan.startTime;
        if (duration <= EPS) {
            return;
        }

        ComputeHost dstHost = this.getHostByVCPU(targetVCPU);
        if (dstHost == null) {
            return;
        }

        ComputeHost srcHost = null;
        if (plan.fromRepo) {
            NFVEnvironment nEnv = (NFVEnvironment) this.env;
            srcHost = nEnv.getDockerRepository();
        } else if (plan.sourceVM != null) {
            srcHost = this.getHostByPrefix(plan.sourceVM.getHostID());
        }
        if (srcHost == null) {
            return;
        }

        // Same physical host inside same DC: zero-transfer case (already filtered by duration check).
        if (srcHost.getDcID().longValue() == dstHost.getDcID().longValue()
                && srcHost.getMachineID() == dstHost.getMachineID()) {
            return;
        }

        long srcDCID = srcHost.getDcID();
        long dstDCID = dstHost.getDcID();
        Cloud srcCloud = this.env.getDcMap().get(srcDCID);
        Cloud dstCloud = this.env.getDcMap().get(dstDCID);
        if (srcCloud == null || dstCloud == null) {
            return;
        }

        long dcCap = NFVUtil.MAXValue;
        BandwidthTimeSlot dcSlot = null;
        if (srcDCID != dstDCID) {
            dcCap = Math.min(srcCloud.getBw(), dstCloud.getBw());
            dcSlot = this.dcPathSlot(srcDCID, dstDCID, dcCap, srcCloud, dstCloud);
        }

        long hostCap = Math.min(srcHost.getBw(), dstHost.getBw());
        BandwidthTimeSlot hostSlot = this.hostPathSlot(srcHost, dstHost, hostCap);

        long maxTransferBW = Math.min(dcCap, hostCap);
        if (maxTransferBW <= 0L) {
            return;
        }

        // Static plan duration may include rounding; derive a safe BW and clamp to link max.
        long requiredBW = (long) Math.ceil((double) vnf.getImageSize() / duration);
        if (requiredBW <= 0L) {
            requiredBW = 1L;
        }
        long reserveBW = Math.min(maxTransferBW, requiredBW);

        DynamicResult synthetic = new DynamicResult();
        synthetic.addSegment(plan.startTime, plan.finishTime, reserveBW);
        synthetic.finishTime = plan.finishTime;

        this.commitDynamicReservation(taskId + "#static", dcSlot, hostSlot, synthetic);
    }

    private BandwidthTimeSlot getOrCreateSlot(String key, long capacity) {
        BandwidthTimeSlot slot = this.linkSlotMap.get(key);
        if (slot == null) {
            slot = new BandwidthTimeSlot(key, Math.max(1L, capacity));
            this.linkSlotMap.put(key, slot);
        }
        return slot;
    }

    private ComputeHost getHostByVCPU(VCPU vcpu) {
        long dcID = CloudUtil.getInstance().getDCID(vcpu.getPrefix());
        long hostID = CloudUtil.getInstance().getHostID(vcpu.getPrefix());
        Cloud c = this.env.getDcMap().get(dcID);
        return c == null ? null : c.getComputeHostMap().get(hostID);
    }

    private ComputeHost getHostByPrefix(String hostPrefix) {
        return this.env.getGlobal_hostMap().get(hostPrefix);
    }

    /**
     * Bandwidth record for an inter-DC transfer. Every link is full duplex (one capacity per
     * direction): the DC pair in the transfer direction, the source DC's outbound external link
     * and the destination DC's inbound external link, each shared by every inter-DC transfer
     * using it.
     */
    private BandwidthTimeSlot dcPathSlot(long srcDCID, long dstDCID, long dcCap, Cloud srcCloud, Cloud dstCloud) {
        return new CompositeBandwidthSlot("DCPath^" + srcDCID + "^" + dstDCID, Arrays.asList(
                this.getOrCreateSlot("DCDir^" + srcDCID + "^" + dstDCID, dcCap),
                this.getOrCreateSlot("DCExtOut^" + srcDCID, srcCloud.getBw()),
                this.getOrCreateSlot("DCExtIn^" + dstDCID, dstCloud.getBw())));
    }

    /**
     * Bandwidth record for the host part of a transfer, full duplex: the host pair in the transfer
     * direction, the sending host's outbound NIC and the receiving host's inbound NIC, each shared
     * by every transfer using it. The repository is a sending host with repository_bw.
     */
    private BandwidthTimeSlot hostPathSlot(ComputeHost srcHost, ComputeHost dstHost, long hostCap) {
        return new CompositeBandwidthSlot("HostPath^" + srcHost.getPrefix() + "^" + dstHost.getPrefix(), Arrays.asList(
                this.getOrCreateSlot("HostDir^" + srcHost.getPrefix() + "^" + dstHost.getPrefix(), hostCap),
                this.getOrCreateSlot("NicOut^" + srcHost.getPrefix(), srcHost.getBw()),
                this.getOrCreateSlot("NicIn^" + dstHost.getPrefix(), dstHost.getBw())));
    }

    private String makeTaskId(VNF vnf, VCPU vcpu, boolean fromRepo) {
        return "NHEFT^" + vnf.getIDVector().get(0) + "^" + vnf.getIDVector().get(1) + "^" + vcpu.getPrefix() + "^" + (fromRepo ? "repo" : "cache");
    }



    private static class CandidateTiming {
        double est;
        double finishTime;
        double execTime;
        double drt;
        double irt;
    }

    private static class DownloadPlan {
        // Absolute timeline fields for one selected source plan.
        // 单个已选下载方案的绝对时间字段。
        double startTime;
        double finishTime;
        boolean fromRepo;
        VM sourceVM;
        BandwidthTimeSlot dcSlot;
        BandwidthTimeSlot hostSlot;
        DynamicResult dynamicResult;
    }

    protected static class DynamicResult {
        // Piecewise transfer trace generated by dynamic simulation.
        // 动态仿真得到的分段传输轨迹。
        int segmentCount = 0;
        double finishTime = 0.0d;
        double[] startTimes = new double[64];
        double[] endTimes = new double[64];
        long[] bandwidths = new long[64];

        void addSegment(double s, double e, long bw) {
            if (!Double.isFinite(s) || !Double.isFinite(e) || e <= s || bw <= 0)
                throw new IllegalStateException("Unrepresentable image transfer segment: start="
                        + s + ", end=" + e + ", bandwidth=" + bw);
            if (segmentCount >= startTimes.length) {
                int size = Math.multiplyExact(startTimes.length, 2);
                startTimes = Arrays.copyOf(startTimes, size);
                endTimes = Arrays.copyOf(endTimes, size);
                bandwidths = Arrays.copyOf(bandwidths, size);
            }
            startTimes[segmentCount] = s;
            endTimes[segmentCount] = e;
            bandwidths[segmentCount] = bw;
            segmentCount++;
        }

        double transferredBytes() {
            double bytes = 0.0d;
            for (int i = 0; i < segmentCount; i++) bytes += (endTimes[i] - startTimes[i]) * bandwidths[i];
            return bytes;
        }
    }
}

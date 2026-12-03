import java.util.*;
import java.util.function.Supplier;

/**
 * Lagrange - proof of concept.
 * Crash-safe, exactly-once execution for multi-agent workflows.
 *
 * Runs the same RFP workflow many times under injected faults (lost replies,
 * worker crashes, a legal rejection) with two executors:
 *   - Naive:    retry the failed call with a fresh request, restart from scratch after a crash
 *   - Lagrange: stable idempotency keys + write-ahead journal + newest-first compensation
 *
 * Run it:   java Lagrange.java        (JDK 17 or newer, no build step)
 */
public class Lagrange {

    // ===== Fault model: change these and run again =====
    static final int    RUNS = 1000;
    static final long   SEED = 350;
    static final double ACK_LOSS = 0.05;   // a call takes effect but its reply is lost (timeout)
    static final double CRASH = 0.003;     // worker dies after a call, before recording it
    static final double REJECT = 0.08;     // legal check rejects the drafted RFP
    static final int    VENDORS = 40, BUDGET = 250_000, MAX_ATTEMPTS = 10;

    // ===== 1. Failures: the exception type decides the reaction =====
    static class TransientFailure extends RuntimeException { TransientFailure(String m) { super(m); } }
    static class PermanentFailure extends RuntimeException { PermanentFailure(String m) { super(m); } }
    static class Crash extends RuntimeException { Crash() { super("worker crashed"); } }

    // ===== 2. The outside world: ERP, case system, model API, email (with faults) =====
    /** Immutable snapshot of business state; equals() is what the contract checks compare. */
    record State(int budgetReserved, int openCases, int emailsDelivered, int modelCalls) {}

    static final class World {
        final Random rnd;
        final double ackLoss;
        final boolean draftRejected;
        int budgetReserved, openCases, modelCalls;
        final Map<String, Integer> inbox = new HashMap<>();   // vendor -> copies received
        private final Set<String> seenKeys = new HashSet<>(); // tools remember the keys they processed

        World(Random rnd, double ackLoss, Boolean forceReject) {
            this.rnd = rnd;
            this.ackLoss = ackLoss;
            boolean roll = rnd.nextDouble() < REJECT;
            this.draftRejected = (forceReject != null) ? forceReject : roll;
        }
        World(Random rnd) { this(rnd, ACK_LOSS, null); }

        /** Every external call honours idempotency keys, and may lose its reply AFTER acting. */
        void call(String key, Runnable sideEffect) {
            if (!seenKeys.add(key)) return;                    // key seen before: already done
            sideEffect.run();
            if (rnd.nextDouble() < ackLoss) throw new TransientFailure("timeout (done, reply lost)");
        }
        int duplicateEmails() { int d = 0; for (int c : inbox.values()) d += Math.max(0, c - 1); return d; }
        State snapshot() {
            int sent = inbox.values().stream().mapToInt(Integer::intValue).sum();
            return new State(budgetReserved, openCases, sent, modelCalls);
        }
    }

    // ===== 3. Action contracts: the algebra each tool declares =====
    interface Action { String name(); void apply(World w, String key); }
    /** f(f(x)) = f(x) for the same key: safe to retry. */
    interface Idempotent extends Action {}
    /** Has an inverse on business state: inverse(f(x)) = x. */
    interface Compensable extends Idempotent { Action inverse(); }
    /** No inverse: needs a human approval and must run last. */
    interface Irreversible extends Action {}

    record ReserveBudget() implements Compensable {
        public String name() { return "reserveBudget"; }
        public void apply(World w, String key) { w.call(key, () -> w.budgetReserved += BUDGET); }
        public Action inverse() { return new ReleaseBudget(); }
    }
    record ReleaseBudget() implements Idempotent {
        public String name() { return "releaseBudget"; }
        public void apply(World w, String key) { w.call(key, () -> w.budgetReserved -= BUDGET); }
    }
    record OpenCase() implements Compensable {
        public String name() { return "openProcurementCase"; }
        public void apply(World w, String key) { w.call(key, () -> w.openCases++); }
        public Action inverse() { return new CloseCase(); }
    }
    record CloseCase() implements Idempotent {
        public String name() { return "closeProcurementCase"; }
        public void apply(World w, String key) { w.call(key, () -> w.openCases--); }
    }
    record DraftRfp() implements Idempotent {
        public String name() { return "draftRfp"; }
        public void apply(World w, String key) {
            w.call(key, () -> w.modelCalls++);                       // the expensive model call
            if (w.draftRejected) throw new PermanentFailure("legal check rejected the draft");
        }
    }
    record SendEmail(String vendor) implements Irreversible {
        public String name() { return "sendEmail(" + vendor + ")"; }
        public void apply(World w, String key) { w.call(key, () -> w.inbox.merge(vendor, 1, Integer::sum)); }
    }

    // ===== 4. Workflow builder: the type system places the human checkpoint =====
    static final class Workflow {
        final List<Action> steps = new ArrayList<>();
        private boolean irreversibleStarted = false;
        Workflow undoable(Compensable a) { beforeIrreversible(a); steps.add(a); return this; }
        Workflow retryable(Idempotent a) { beforeIrreversible(a); steps.add(a); return this; }
        /** The ONLY way in for an irreversible action: it will wait for approval. */
        Workflow gated(Irreversible a)   { irreversibleStarted = true; steps.add(a); return this; }
        private void beforeIrreversible(Action a) {
            if (irreversibleStarted) throw new IllegalStateException(a.name() + ": irreversible steps run last");
        }
    }

    // ===== 5. Executors =====
    enum Outcome { COMPLETED, ROLLED_BACK, FAILED_HALF_DONE, ESCALATED }

    static final class Stats {
        int completed, rolledBack, halfDone, escalated, cleanup, duplicates, leaked, repeatedModel, crashes, approvals;
    }

    /** Retry transient failures; the supplier decides whether each attempt reuses its key. */
    static void attempt(World w, Action a, Supplier<String> key) {
        for (int i = 1; i <= MAX_ATTEMPTS; i++) {
            try { a.apply(w, key.get()); return; }
            catch (TransientFailure t) { /* back off and retry (no real sleep in a simulation) */ }
        }
        throw new PermanentFailure(a.name() + ": gave up after " + MAX_ATTEMPTS + " attempts");
    }

    static void maybeCrash(World w) { if (w.rnd.nextDouble() < CRASH) throw new Crash(); }

    static int requestCounter = 0;

    /** 5a. What most agent loops do: retry the call as a new request; a crash restarts the run. */
    static Outcome runNaive(World w, Workflow wf, Stats s) {
        while (true) {
            try {
                for (Action a : wf.steps) {
                    attempt(w, a, () -> "request-" + (requestCounter++));   // fresh id every attempt
                    maybeCrash(w);
                }
                return Outcome.COMPLETED;
            } catch (Crash c) {
                s.crashes++;                                                 // no journal: start over
            } catch (PermanentFailure f) {
                return Outcome.FAILED_HALF_DONE;                             // nothing is undone
            }
        }
    }

    /** 5b. Lagrange: same key on every retry and replay, a journal, and newest-first undo. */
    static Outcome runLagrange(World w, Workflow wf, String runId, Stats s, boolean trace) {
        List<Integer> journal = new ArrayList<>();       // write-ahead log: survives a crash
        boolean approved = false;
        while (true) {
            try {
                for (int i = 0; i < wf.steps.size(); i++) {
                    if (journal.contains(i)) continue;   // replay: committed steps are skipped
                    Action a = wf.steps.get(i);
                    if (a instanceof Irreversible && !approved) {
                        approved = true; s.approvals++;
                        log(trace, "WAIT approval for the irreversible steps -> granted");
                    }
                    String key = runId + "/" + i + "/" + a.name();
                    attempt(w, a, () -> key);
                    maybeCrash(w);                       // crash after the call, before the journal write
                    journal.add(i);
                    log(trace, "OK   " + a.name());
                }
                return Outcome.COMPLETED;
            } catch (Crash c) {
                s.crashes++;
                log(trace, "CRASH -> restart and replay the journal");
            } catch (PermanentFailure f) {
                for (int i : journal) if (wf.steps.get(i) instanceof Irreversible) return Outcome.ESCALATED;
                log(trace, "FAIL " + f.getMessage() + " -> compensate, newest first");
                // (a_n o ... o a_1)^-1 = a_1^-1 o ... o a_n^-1 : undo in reverse commit order
                for (int j = journal.size() - 1; j >= 0; j--) {
                    int i = journal.get(j);
                    if (wf.steps.get(i) instanceof Compensable c) {
                        Action inv = c.inverse();
                        String key = "undo/" + runId + "/" + i + "/" + inv.name();
                        attempt(w, inv, () -> key);
                        log(trace, "     undo " + c.name() + " with " + inv.name());
                    }
                }
                return Outcome.ROLLED_BACK;
            }
        }
    }

    static void log(boolean on, String msg) { if (on) System.out.println("   " + msg); }

    // ===== 6. Scoring: what an operations lead would have to clean up =====
    static void score(World w, Outcome o, Stats s) {
        switch (o) {
            case COMPLETED -> s.completed++;
            case ROLLED_BACK -> s.rolledBack++;
            case FAILED_HALF_DONE -> s.halfDone++;
            case ESCALATED -> s.escalated++;
        }
        boolean done = (o == Outcome.COMPLETED);
        int expBudget = done ? BUDGET : 0, expCases = done ? 1 : 0;
        if (w.budgetReserved != expBudget || w.openCases != expCases) s.cleanup++;
        s.leaked += (w.budgetReserved - expBudget) / BUDGET;
        s.duplicates += w.duplicateEmails();
        s.repeatedModel += Math.max(0, w.modelCalls - 1);
    }

    // ===== 7. Sandbox contract checks: verify the declared algebra before trusting it =====
    static World sandbox() { return new World(new Random(0), 0.0, false); }

    static void verifyContracts() {
        List<Action> tools = List.of(new ReserveBudget(), new OpenCase(), new DraftRfp(), new SendEmail("vendor1"));
        for (Action a : tools) {
            if (a instanceof Idempotent) {
                World once = sandbox(), twice = sandbox();
                a.apply(once, "k");
                a.apply(twice, "k"); a.apply(twice, "k");
                check(once.snapshot().equals(twice.snapshot()), a.name() + ": f(f(x)) = f(x) with the same key");
            }
            if (a instanceof Compensable c) {
                World w = sandbox();
                State before = w.snapshot();
                a.apply(w, "k");
                c.inverse().apply(w, "undo/k");
                State after = new State(w.budgetReserved, w.openCases, 0, 0);
                check(after.equals(new State(before.budgetReserved(), before.openCases(), 0, 0)),
                      a.name() + ": inverse(f(x)) = x using " + c.inverse().name());
            }
            if (a instanceof Irreversible) {
                System.out.println("   [GATE] " + a.name() + ": no inverse -> marked irreversible, needs approval, runs last");
            }
        }
    }

    static void check(boolean ok, String what) { System.out.println("   [" + (ok ? "PASS" : "FAIL") + "] " + what); }

    // ===== Main =====
    public static void main(String[] args) {
        Workflow rfp = new Workflow()
                .undoable(new ReserveBudget())
                .undoable(new OpenCase())
                .retryable(new DraftRfp());
        for (int v = 1; v <= VENDORS; v++) rfp.gated(new SendEmail("vendor" + v));
        // rfp.undoable(new SendEmail("vendor1"));   // does not compile: irreversible actions cannot skip the gate

        System.out.println("LAGRANGE proof of concept: RFP workflow, " + rfp.steps.size() + " steps\n");

        System.out.println("1) Contract checks in a sandbox");
        verifyContracts();

        System.out.println("\n2) One traced run where the legal check rejects the draft");
        World demo = new World(new Random(SEED), 0.0, true);
        runLagrange(demo, rfp, "demo", new Stats(), true);
        System.out.printf("   Final state: budget reserved = %d, open cases = %d, emails sent = %d -> fully compensated%n",
                demo.budgetReserved, demo.openCases, demo.snapshot().emailsDelivered());

        System.out.printf("%n3) %d runs under faults: %.0f%% lost replies, %.1f%% crash chance per call, %.0f%% legal rejections%n",
                RUNS, ACK_LOSS * 100, CRASH * 100, REJECT * 100);
        Stats naive = new Stats(), lag = new Stats();
        Random master = new Random(SEED);
        for (int r = 0; r < RUNS; r++) {
            long runSeed = master.nextLong();            // both executors face the same run setup
            World w1 = new World(new Random(runSeed));
            score(w1, runNaive(w1, rfp, naive), naive);
            World w2 = new World(new Random(runSeed));
            score(w2, runLagrange(w2, rfp, "run" + r, lag, false), lag);
        }
        String f = "   %-34s %12s %10s%n";
        System.out.printf(f, "", "Naive retry", "Lagrange");
        System.out.printf(f, "Completed", naive.completed, lag.completed);
        System.out.printf(f, "Rolled back cleanly", naive.rolledBack, lag.rolledBack);
        System.out.printf(f, "Failed and left half-done", naive.halfDone, lag.halfDone);
        System.out.printf(f, "Escalated to a person", naive.escalated, lag.escalated);
        System.out.printf(f, "Runs needing manual cleanup", naive.cleanup, lag.cleanup);
        System.out.printf(f, "Duplicate vendor emails", naive.duplicates, lag.duplicates);
        System.out.printf(f, "Leaked budget reservations", naive.leaked, lag.leaked);
        System.out.printf(f, "Repeated (wasted) model calls", naive.repeatedModel, lag.repeatedModel);
        System.out.printf(f, "Crashes survived", naive.crashes, lag.crashes);
        System.out.printf(f, "Approval requests", "none", lag.approvals);
    }
}

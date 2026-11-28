package org.savonitar.flink.stability.core.execution;

import org.savonitar.flink.stability.core.flink.FlinkJobHandle;
import org.savonitar.flink.stability.core.flink.FlinkJobObservation;
import org.savonitar.flink.stability.core.flink.FlinkJobState;
import org.savonitar.flink.stability.core.flink.FlinkRestTimeoutException;
import org.savonitar.flink.stability.core.flink.FlinkScenarioControl;
import org.savonitar.flink.stability.core.execution.plan.ExecutableScenarioPlan;
import org.savonitar.flink.stability.runtime.api.TaskManagerActionTimeoutException;
import org.savonitar.flink.stability.runtime.api.TaskManagerControl;
import org.savonitar.flink.stability.runtime.api.FlinkHaControl;
import org.savonitar.flink.stability.runtime.api.MonotonicDeadline;
import org.savonitar.flink.stability.runtime.api.V1AttemptRuntime;

import org.savonitar.flink.stability.runtime.api.TokenServiceControl;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongSupplier;

/** Executes the compiler-approved v1 phase subset in exact document order. */
public final class ExecutablePhaseExecutor {
    public static final Duration TASKMANAGER_ACTION_TIMEOUT = Duration.ofMinutes(2);
    public static final String AWAIT_JOB_STATE_TIMEOUT = "await.job-state.timeout";
    public static final String AWAIT_CHECKPOINT_TIMEOUT =
            "await.checkpoint-completed.timeout";
    public static final String AWAIT_JOB_STATE_INFRASTRUCTURE =
            "await.job-state.infrastructure";
    public static final String AWAIT_CHECKPOINT_INFRASTRUCTURE =
            "await.checkpoint-completed.infrastructure";
    public static final String CHECKPOINT_WINDOW_MISSED = "checkpoint-window.missed";
    public static final String AWAIT_CHECKPOINT_IN_PROGRESS_INFRASTRUCTURE =
            "await.checkpoint-in-progress.infrastructure";
    public static final String CHECKPOINT_OBSERVATION_INFRASTRUCTURE =
            "checkpoint-window.observation-infrastructure";
    public static final String WAIT_INFRASTRUCTURE = "wait.infrastructure";
    public static final String TASKMANAGER_KILL_INFRASTRUCTURE =
            "taskmanager.kill.infrastructure";
    public static final String TASKMANAGER_KILL_TIMEOUT = "taskmanager.kill.timeout";
    /** A passing oracle, but a kill that did not observably disrupt the job (R6.12a). */
    public static final String TASKMANAGER_KILL_EFFECT_UNCONFIRMED =
            "taskmanager.kill.effect-unconfirmed";
    public static final String TASKMANAGER_RESTART_INFRASTRUCTURE =
            "taskmanager.restart.infrastructure";
    public static final String TASKMANAGER_RESTART_TIMEOUT = "taskmanager.restart.timeout";
    /** The proxy could not arm or heal a network fault, or its evidence was unreadable. */
    public static final String NETWORK_FAULT_INFRASTRUCTURE = "network-fault.infrastructure";
    /** A passing oracle, but a network fault missed occurrences by its trigger deadline. */
    public static final String NETWORK_FAULT_TRIGGER_MISSED = "network-fault.trigger-missed";

    private final FlinkScenarioControl flink;
    private final V1AttemptRuntime runtime;
    private final NetworkFaults networkFaults;
    private final PhaseSleeper sleeper;
    private final LongSupplier nanoTime;
    private org.savonitar.flink.stability.core.flink.FlinkJobSubmission restoreSubmission;
    private String savepointDirectory;
    private StateRecoveryGate stateRecoveryGate;
    private boolean keyedPrefix;
    private Optional<ExecutableScenarioPlan.CheckpointControls> checkpointControls = Optional.empty();

    ExecutablePhaseExecutor withStateRecoveryGate(StateRecoveryGate gate) {
        this.stateRecoveryGate = gate;
        return this;
    }

    ExecutablePhaseExecutor withSavepointSubmission(org.savonitar.flink.stability.core.flink.FlinkJobSubmission submission, String directory) {
        this.restoreSubmission = Objects.requireNonNull(submission); this.savepointDirectory = Objects.requireNonNull(directory); return this;
    }

    public ExecutablePhaseExecutor(
            FlinkScenarioControl flink,
            V1AttemptRuntime runtime,
            NetworkFaults networkFaults) {
        this(flink, runtime, networkFaults, ExecutablePhaseExecutor::sleep);
    }

    public ExecutablePhaseExecutor(
            FlinkScenarioControl flink,
            V1AttemptRuntime runtime,
            NetworkFaults networkFaults,
            PhaseSleeper sleeper) {
        this(flink, runtime, networkFaults, sleeper, System::nanoTime);
    }

    ExecutablePhaseExecutor(
            FlinkScenarioControl flink,
            V1AttemptRuntime runtime,
            NetworkFaults networkFaults,
            PhaseSleeper sleeper,
            LongSupplier nanoTime) {
        this.flink = Objects.requireNonNull(flink, "flink");
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.networkFaults = Objects.requireNonNull(networkFaults, "networkFaults");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    /** Injects one EndTxn fault at the proxy and reports what it did. */
    @FunctionalInterface
    public interface NetworkFaults {
        /** For plans without a proxy, which the compiler never gives a network fault step. */
        NetworkFaults NONE = (path, fault) -> {
            throw new IllegalStateException("The plan declares no Kafka proxy");
        };

        PhaseExecutionEvidence.NetworkFault inject(
                String path,
                ExecutableScenarioPlan.ProtocolFault fault) throws IOException, InterruptedException;

        @FunctionalInterface
        interface ArmedAction {
            void run() throws Exception;

            /** If the requested action was skipped, heal immediately and retain the proxy's observations. */
            default boolean skipped() { return false; }
        }

        default PhaseExecutionEvidence.NetworkFault inject(String path,
                ExecutableScenarioPlan.ProtocolFault fault, ArmedAction afterArmed) throws Exception {
            throw new UnsupportedOperationException("This fault provider cannot synchronize recovery with arming");
        }

        /** Completes a fault's evidence once no client can send again (SPEC-004 K6.12). */
        default PhaseExecutionEvidence.NetworkFault withObservedRetries(
                PhaseExecutionEvidence.NetworkFault fault) throws IOException {
            return fault;
        }
    }

    public PhaseExecutionEvidence execute(
            ExecutableScenarioPlan plan,
            FlinkJobHandle job) throws PhaseExecutionException {
        return execute(plan, job, plan.flink().tokenProvider().flatMap(provider -> provider.proofScope())
                .map(TokenScopeProof.Requirement::new));
    }

    PhaseExecutionEvidence execute(ExecutableScenarioPlan plan, FlinkJobHandle job,
                                   Optional<TokenScopeProof.Requirement> tokenProof) throws PhaseExecutionException {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(job, "job");
        keyedPrefix = plan.job().workloadConfiguration().behavior().isPresent();
        checkpointControls = plan.job().checkpointing().controls();
        if (!tokenProof.map(TokenScopeProof.Requirement::scope)
                .equals(plan.flink().tokenProvider().flatMap(provider -> provider.proofScope()))
                || tokenProof.flatMap(TokenScopeProof.Requirement::submission).filter(binding ->
                    !binding.jobId().equals(job.jobId()) || !binding.jobAlias().equals(plan.job().alias())).isPresent()) {
            throw new IllegalArgumentException("Token proof does not match the declared scope and submitted job");
        }
        Recorder evidence = new Recorder(plan.flink().taskmanagers(), tokenProof, plan.kafka(), plan.job().sink());
        for (int phaseIndex = 0; phaseIndex < plan.phases().size(); phaseIndex++) {
            if (evidence.stopped()) break;
            ExecutableScenarioPlan.Phase phase = plan.phases().get(phaseIndex);
            executeSteps(
                    phaseIndex,
                    phase.name(),
                    "$/phases/" + phaseIndex + "/steps",
                    phase.steps(),
                    List.of(),
                    job,
                    evidence);
        }
        return evidence.snapshot();
    }

    private void executeSteps(
            int phaseIndex,
            String phaseName,
            String stepsPath,
            List<ExecutableScenarioPlan.Step> steps,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            FlinkJobHandle job,
            Recorder evidence)
            throws PhaseExecutionException {
        for (int stepIndex = 0; stepIndex < steps.size(); stepIndex++) {
            if (evidence.stopped()) return;
            ExecutableScenarioPlan.Step step = steps.get(stepIndex);
            String path = stepsPath + "/" + stepIndex;
            if (step instanceof ExecutableScenarioPlan.AwaitJobState await) {
                awaitJobState(
                        phaseIndex, phaseName, path, loopIterations, job, await, evidence);
            } else if (step instanceof ExecutableScenarioPlan.AwaitCheckpoints await) {
                awaitCheckpoints(
                        phaseIndex, phaseName, path, loopIterations, job, await, evidence);
            } else if (step instanceof ExecutableScenarioPlan.AwaitCheckpointInProgress await) {
                awaitCheckpointInProgress(phaseIndex, phaseName, path, loopIterations, job, await, evidence);
            } else if (step instanceof ExecutableScenarioPlan.Wait wait) {
                wait(phaseIndex, phaseName, path, loopIterations, wait, evidence);
            } else if (step instanceof ExecutableScenarioPlan.KillTaskManager kill) {
                killTaskManager(
                        phaseIndex, phaseName, path, loopIterations, job, kill, evidence);
            } else if (step instanceof ExecutableScenarioPlan.RestartTaskManager restart) {
                restartTaskManager(
                        phaseIndex, phaseName, path, loopIterations, restart, evidence);
            } else if (step instanceof ExecutableScenarioPlan.CheckpointStorageFault storage) {
                var observed = new CheckpointStorageFault(flink, runtime,
                        stateRecoveryGate == null ? null : stateRecoveryGate::awaitReady, nanoTime, sleeper)
                        .execute(path, loopIterations, job, storage, checkpointControls.orElseThrow());
                evidence.storageFaults.add(observed);
                if (observed.kill() != null) evidence.kills.add(observed.kill());
                if (observed.restart() != null) evidence.restarts.add(observed.restart());
                evidence.recordFaultEffect(phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.CHECKPOINT_STORAGE_FAULT, observed.confirmed());
            } else if (step instanceof ExecutableScenarioPlan.SavepointRestore restore) {
                var observation = SavepointLifecycle.execute(path, flink, job, restoreSubmission, savepointDirectory, restore, sleeper, nanoTime);
                evidence.savepoints.add(observation);
                if (!observation.confirmed()) throw failed(evidence, phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.SAVEPOINT_RESTORE, PhaseExecutionException.Outcome.INCONCLUSIVE,
                        "savepoint.restore.unconfirmed", new IOException(observation.error() == null ? "Incomplete lifecycle evidence" : observation.error()));
                succeeded(evidence, phaseIndex, phaseName, path, loopIterations, PhaseExecutionEvidence.StepKind.SAVEPOINT_RESTORE,
                        "restoredJobId=" + observation.restoredJobId());
            } else if (step instanceof ExecutableScenarioPlan.PacketFault fault) {
                FlinkJobObservation.Attempt before = null, after = null;
                org.savonitar.flink.stability.runtime.api.PacketFaultControl.Evidence raw;
                try {
                    before = observe(job, Duration.ofSeconds(10));
                    if (before.observation().map(value -> value.state() != FlinkJobState.RUNNING).orElse(true))
                        throw new IllegalStateException("Packet fault requires a running job");
                    raw = runtime.packetFault(fault.request());
                    after = observe(job, Duration.ofSeconds(10));
                } catch (RuntimeException failure) {
                    raw = org.savonitar.flink.stability.runtime.api.PacketFaultControl.unconfirmed(fault.request(), failure.toString());
                }
                var observed = new PhaseExecutionEvidence.PacketFault(path, loopIterations, raw, before, after);
                evidence.packets.add(observed);
                evidence.recordFaultEffect(phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.PACKET_FAULT, observed.confirmed());
            } else if (step instanceof ExecutableScenarioPlan.BrokerFault fault) {
                java.util.List<org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Evidence> observations;
                boolean rolling = fault.request().action() == org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Action.ROLLING_RESTART;
                FlinkJobObservation.Attempt beforeRolling = null, afterRolling = null;
                try {
                    if (rolling) beforeRolling = observe(job, Duration.ofSeconds(10));
                    if (rolling && beforeRolling.observation().map(value -> value.state() != FlinkJobState.RUNNING).orElse(true))
                        throw new IllegalStateException("Rolling restart requires an observed running EOS job");
                    observations = runtime.brokerFault(fault.request(), evidence.kafkaPartitions);
                    if (rolling) afterRolling = observe(job, Duration.ofSeconds(10));
                    if (rolling && !observations.isEmpty() && (observations.size() != 6
                            || observations.stream().anyMatch(value -> value.rolling() == null)
                            || afterRolling.observation().map(value -> value.state() != FlinkJobState.RUNNING).orElse(true))) {
                        observations = new java.util.ArrayList<>(observations);
                        observations.set(0, observations.getFirst().withError("Rolling restart incomplete or EOS job no longer observed running"));
                    }
                }
                catch (RuntimeException failure) {
                    observations = List.of(new org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Evidence(
                            "unresolved", false, null, null, List.of(), List.of(), failure.toString(), fault.request().action(), null));
                }
                if (observations.isEmpty()) observations = List.of(new org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Evidence(
                        "unresolved", false, null, null, List.of(), List.of(), "No broker observations", fault.request().action(), null));
                if (fault.request().commitTransactionVersion() != null) {
                    var first = observations.getFirst();
                    var window = first.commitWindow();
                    if (window == null || window.transactionVersion() != fault.request().commitTransactionVersion()
                            || !window.confirmed(first.selection()) || first.selection() == null
                            || !first.selection().requested().equals(fault.request().target())
                            || window.committed().elapsedAfterFaultNanos() >= fault.request().duration().toNanos()) {
                        observations = new java.util.ArrayList<>(observations);
                        observations.set(0, first.withError("Required coordinator commit window not confirmed"));
                    }
                }
                for (var observation : observations) evidence.brokers.add(new PhaseExecutionEvidence.BrokerOperation(path, loopIterations, observation, beforeRolling, afterRolling));
                boolean confirmed = observations.size() == (rolling ? 6 : 2) && observations.stream().allMatch(value -> value.confirmed());
                evidence.recordFaultEffect(phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.BROKER_FAULT, confirmed);
            } else if (step instanceof ExecutableScenarioPlan.BrokerOperation operation) {
                org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Evidence raw;
                try {
                    raw = runtime.brokerOperation(operation.targetName(), operation.restart(),
                            evidence.kafkaPartitions, TASKMANAGER_ACTION_TIMEOUT);
                } catch (RuntimeException failure) {
                    raw = new org.savonitar.flink.stability.runtime.api.KafkaBrokerControl.Evidence(
                            operation.targetName(), operation.restart(), null, null, List.of(), List.of(), failure.toString());
                }
                evidence.brokers.add(new PhaseExecutionEvidence.BrokerOperation(path, loopIterations, raw));
                succeeded(evidence, phaseIndex, phaseName, path, loopIterations,
                        operation.restart() ? PhaseExecutionEvidence.StepKind.RESTART_BROKER : PhaseExecutionEvidence.StepKind.KILL_BROKER,
                        "target=" + operation.targetName() + ", effectConfirmed=" + raw.confirmed());
            } else if (step instanceof ExecutableScenarioPlan.ProtocolFault fault) {
                injectNetworkFault(
                        phaseIndex, phaseName, path, loopIterations, job, fault, evidence);
            } else if (step instanceof ExecutableScenarioPlan.LeaderFault fault) {
                faultLeader(phaseIndex, phaseName, path, loopIterations, job, fault, evidence);
            } else if (step instanceof ExecutableScenarioPlan.Loop loop) {
                executeLoop(
                        phaseIndex,
                        phaseName,
                        path,
                        loopIterations,
                        loop,
                        job,
                        evidence);
            } else {
                throw new IllegalStateException(
                        "Unsupported typed phase step " + step.getClass().getName());
            }
        }
    }

    private void awaitJobState(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            FlinkJobHandle job,
            ExecutableScenarioPlan.AwaitJobState await,
            Recorder evidence)
            throws PhaseExecutionException {
        try {
            FlinkJobState observed = flink.awaitState(
                    job, FlinkJobState.RUNNING, await.timeout());
            if (observed != FlinkJobState.RUNNING) {
                throw new IOException("Flink returned " + observed + " while awaiting RUNNING");
            }
            succeeded(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_JOB_STATE,
                    "state=" + observed);
        } catch (FlinkRestTimeoutException timeout) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_JOB_STATE,
                    timeoutOutcome(await.onTimeout()),
                    AWAIT_JOB_STATE_TIMEOUT,
                    timeout);
        } catch (Exception failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_JOB_STATE,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    AWAIT_JOB_STATE_INFRASTRUCTURE,
                    failure);
        }
    }

    private void awaitCheckpointInProgress(int phaseIndex, String phaseName, String path,
            List<PhaseExecutionEvidence.LoopIteration> iterations, FlinkJobHandle job,
            ExecutableScenarioPlan.AwaitCheckpointInProgress await, Recorder evidence) throws PhaseExecutionException {
        var deadline = org.savonitar.flink.stability.runtime.api.MonotonicDeadline.start(await.timeout(), nanoTime);
        try {
            while (!deadline.remaining().isZero()) {
                var observation = flink.checkpointOverview(job, deadline.remaining());
                long checkpoint = CheckpointKillWindow.eligibleCheckpoint(observation);
                if (checkpoint > 1) {
                    evidence.armedCheckpoint = observation;
                    evidence.armedCheckpointId = checkpoint;
                    succeeded(evidence, phaseIndex, phaseName, path, iterations,
                            PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINT_IN_PROGRESS, "checkpoint=" + checkpoint);
                    return;
                }
                sleeper.sleep(Duration.ofMillis(Math.min(100, deadline.remaining().toMillis())));
            }
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            // A failed request is not an observed absence of an eligible checkpoint.
            // This includes HTTP retries exhausting the shared REST deadline.
            throw failed(evidence, phaseIndex, phaseName, path, iterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINT_IN_PROGRESS, PhaseExecutionException.Outcome.INCONCLUSIVE,
                    AWAIT_CHECKPOINT_IN_PROGRESS_INFRASTRUCTURE, failure);
        }
        throw failed(evidence, phaseIndex, phaseName, path, iterations,
                PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINT_IN_PROGRESS, timeoutOutcome(await.onTimeout()),
                CHECKPOINT_WINDOW_MISSED, new IOException("No eligible checkpoint observed before deadline"));
    }

    private void awaitCheckpoints(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            FlinkJobHandle job,
            ExecutableScenarioPlan.AwaitCheckpoints await,
            Recorder evidence)
            throws PhaseExecutionException {
        try {
            long completed = flink.awaitCompletedCheckpoints(
                    job, await.completedCount(), await.timeout());
            if (completed < await.completedCount()) {
                throw new IOException("Flink returned " + completed + " completed checkpoints; "
                        + "expected at least " + await.completedCount());
            }
            succeeded(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINTS,
                    "completed=" + completed);
        } catch (FlinkRestTimeoutException timeout) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINTS,
                    timeoutOutcome(await.onTimeout()),
                    AWAIT_CHECKPOINT_TIMEOUT,
                    timeout);
        } catch (Exception failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.AWAIT_CHECKPOINTS,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    AWAIT_CHECKPOINT_INFRASTRUCTURE,
                    failure);
        }
    }

    private void wait(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            ExecutableScenarioPlan.Wait wait,
            Recorder evidence)
            throws PhaseExecutionException {
        try {
            sleeper.sleep(wait.duration());
            succeeded(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.WAIT,
                    "duration=" + wait.duration());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.WAIT,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    WAIT_INFRASTRUCTURE,
                    interrupted);
        } catch (RuntimeException failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.WAIT,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    WAIT_INFRASTRUCTURE,
                    failure);
        }
    }

    private List<org.savonitar.flink.stability.runtime.api.KafkaProducerSnapshot> observeSinkProducers(
            Recorder evidence) throws Exception {
        var deadline = org.savonitar.flink.stability.runtime.api.MonotonicDeadline.start(Duration.ofSeconds(5), nanoTime);
        var observations = new ArrayList<org.savonitar.flink.stability.runtime.api.KafkaProducerSnapshot>();
        for (int partition = 0; partition < evidence.sinkPartitions; partition++) {
            observations.add(runtime.observeKafkaProducers(evidence.sink.topic().cluster(),
                    evidence.sink.topic().topic(), partition,
                    evidence.sink.transactionalIdPrefix().orElseThrow(), deadline.remaining()));
        }
        return List.copyOf(observations);
    }

    private void killTaskManager(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            FlinkJobHandle job,
            ExecutableScenarioPlan.KillTaskManager kill,
            Recorder evidence)
            throws PhaseExecutionException {
        Optional<StateRecoveryEvidence.Readiness> stateReadiness = Optional.empty();
        // For keyed jobs the final readiness observation supplies the bound baseline.
        FlinkJobObservation.Attempt jobBeforeKill = keyedPrefix ? null : FlinkJobObservation.Attempt.of(flink, job);
        IdentityObservation identity = keyedPrefix ? null : taskManagerIdentity(kill.targetName());
        // The baseline spans multiple REST calls; its initial timestamp is not the kill boundary.
        com.fasterxml.jackson.databind.JsonNode checkpointBefore = null;
        String checkpointFailure = null;
        List<org.savonitar.flink.stability.runtime.api.KafkaProducerSnapshot> brokerBefore = List.of(), brokerAfter = List.of();
        if (evidence.armedCheckpoint != null) {
            try {
                checkpointBefore = flink.checkpointOverview(job, Duration.ofSeconds(5));
                brokerBefore = observeSinkProducers(evidence);
            }
            catch (Exception failure) { checkpointFailure = failure.toString(); }
        }
        if (keyedPrefix) {
            if (stateRecoveryGate == null) throw failed(evidence, phaseIndex, phaseName, path, loopIterations,
                    PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER, PhaseExecutionException.Outcome.INCONCLUSIVE,
                    StateRecoveryReport.UNCONFIRMED, new IllegalStateException("State recovery readiness gate is unavailable"));
            try {
                stateReadiness = stateRecoveryGate.awaitReady(job, kill.targetName());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw failed(evidence, phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER, PhaseExecutionException.Outcome.INCONCLUSIVE,
                        StateRecoveryReport.UNCONFIRMED, interrupted);
            } catch (Exception failure) {
                stateRecoveryGate.recordFailure(failure);
            }
            if (stateReadiness.isEmpty() || !stateReadiness.orElseThrow().ready()) {
                evidence.stopAfter(new PhaseExecutionEvidence.StepEvidence(phaseIndex, phaseName, path, loopIterations,
                        PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER, PhaseExecutionEvidence.StepStatus.SKIPPED,
                        "State recovery readiness unconfirmed; kill not injected"));
                return;
            }
        }
        if (stateReadiness.isPresent()) {
            var readiness = stateReadiness.orElseThrow();
            jobBeforeKill = new FlinkJobObservation.Attempt(Optional.of(readiness.jobObservation()), Optional.empty());
            identity = new IdentityObservation(Optional.of(readiness.target()), Optional.empty());
        }
        OptionalLong beforeInjection = jobManagerTimeForKill(job);
        try {
            runtime.killTaskManager(kill.targetName(), TASKMANAGER_ACTION_TIMEOUT);
            OptionalLong afterInjection = jobManagerTimeForKill(job);
            Optional<CheckpointKillWindow> checkpointWindow = Optional.empty();
            if (evidence.armedCheckpoint != null) {
                com.fasterxml.jackson.databind.JsonNode checkpointAfter = null;
                try {
                    checkpointAfter = flink.checkpointOverview(job, Duration.ofSeconds(5));
                    brokerAfter = observeSinkProducers(evidence);
                }
                catch (Exception failure) { checkpointFailure = checkpointFailure == null ? failure.toString() : checkpointFailure + "; " + failure; }
                checkpointWindow = Optional.of(new CheckpointKillWindow(evidence.armedCheckpointId,
                        evidence.armedCheckpoint, checkpointBefore, checkpointAfter, checkpointFailure, brokerBefore, brokerAfter));
                evidence.armedCheckpoint = null;
            }
            evidence.kills.add(new PhaseExecutionEvidence.TaskManagerKill(
                    path, loopIterations, kill.targetName(), jobBeforeKill,
                    beforeInjection, afterInjection, identity.identity(), identity.failure(), checkpointWindow, stateReadiness));
            succeeded(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER,
                    "target=" + kill.targetName());
        } catch (TaskManagerActionTimeoutException timeout) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    TASKMANAGER_KILL_TIMEOUT,
                    timeout);
        } catch (Exception failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.KILL_TASKMANAGER,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    TASKMANAGER_KILL_INFRASTRUCTURE,
                    failure);
        }
    }

    private IdentityObservation taskManagerIdentity(String target) {
        try {
            return new IdentityObservation(Objects.requireNonNull(
                    runtime.taskManagerIdentity(target), "identity"), Optional.empty());
        } catch (RuntimeException unavailable) {
            // Missing identity cannot prove the fault, but must not prevent healing or fencing.
            return new IdentityObservation(Optional.empty(), Optional.of(
                    String.join("; caused by ", V1ScenarioExecutor.diagnostics(unavailable))));
        }
    }

    private record IdentityObservation(
            Optional<TaskManagerControl.Identity> identity, Optional<String> failure) {}

    private OptionalLong jobManagerTimeForKill(FlinkJobHandle job) {
        try {
            return OptionalLong.of(flink.jobManagerTimeMillis(job));
        } catch (IOException | RuntimeException unavailable) {
            // Missing timing evidence must not prevent injection or skip a later restart,
            // but it cannot confirm that a failure or restore belongs to this injection.
            return OptionalLong.empty();
        }
    }

    private void restartTaskManager(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            ExecutableScenarioPlan.RestartTaskManager restart,
            Recorder evidence)
            throws PhaseExecutionException {
        try {
            Optional<PhaseExecutionEvidence.TaskManagerKill> previous = evidence.kills.reversed().stream()
                    .filter(kill -> kill.target().equals(restart.targetName()))
                    .findFirst();
            runtime.restartTaskManager(restart.targetName(), TASKMANAGER_ACTION_TIMEOUT);
            IdentityObservation replacement = taskManagerIdentity(restart.targetName());
            evidence.restarts.add(new PhaseExecutionEvidence.TaskManagerRestart(
                    path, loopIterations, restart.targetName(),
                    previous.flatMap(PhaseExecutionEvidence.TaskManagerKill::identity),
                    replacement.identity(),
                    previous.flatMap(PhaseExecutionEvidence.TaskManagerKill::identityFailure),
                    replacement.failure()));
            succeeded(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.RESTART_TASKMANAGER,
                    "target=" + restart.targetName());
        } catch (TaskManagerActionTimeoutException timeout) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.RESTART_TASKMANAGER,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    TASKMANAGER_RESTART_TIMEOUT,
                    timeout);
        } catch (Exception failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.RESTART_TASKMANAGER,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    TASKMANAGER_RESTART_INFRASTRUCTURE,
                    failure);
        }
    }

    private void injectNetworkFault(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            FlinkJobHandle job,
            ExecutableScenarioPlan.ProtocolFault fault,
            Recorder evidence)
            throws PhaseExecutionException {
        try {
            PhaseExecutionEvidence.NetworkFault observed = fault.restartTaskManager().isEmpty()
                    ? networkFaults.inject(path, fault)
                    : networkFaults.inject(path, fault, new NetworkFaults.ArmedAction() {
                        @Override public void run() throws PhaseExecutionException {
                            String name = fault.restartTaskManager().orElseThrow();
                            killTaskManager(phaseIndex, phaseName, path + "/restart/kill", loopIterations, job,
                                    new ExecutableScenarioPlan.KillTaskManager(name), evidence);
                            if (!skipped()) {
                                restartTaskManager(phaseIndex, phaseName, path + "/restart", loopIterations,
                                        new ExecutableScenarioPlan.RestartTaskManager(name), evidence);
                            }
                        }

                        @Override public boolean skipped() { return evidence.stopped(); }
                    });
            evidence.networkFaults.add(observed);
            // An armed proxy can finish healing even if its requested TaskManager restart was skipped.
            evidence.steps.add(new PhaseExecutionEvidence.StepEvidence(phaseIndex, phaseName, path, loopIterations,
                    PhaseExecutionEvidence.StepKind.NETWORK_FAULT, evidence.stopped()
                            ? PhaseExecutionEvidence.StepStatus.UNCONFIRMED : PhaseExecutionEvidence.StepStatus.SUCCEEDED,
                    "fault=" + observed.faultId() + " dropped=" + observed.dropped().size() + "/" + observed.occurrences()));
        } catch (PhaseExecutionException failure) {
            throw failure;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.NETWORK_FAULT,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    NETWORK_FAULT_INFRASTRUCTURE,
                    interrupted);
        } catch (Exception failure) {
            throw failed(
                    evidence,
                    phaseIndex,
                    phaseName,
                    path,
                    loopIterations,
                    PhaseExecutionEvidence.StepKind.NETWORK_FAULT,
                    PhaseExecutionException.Outcome.INCONCLUSIVE,
                    NETWORK_FAULT_INFRASTRUCTURE,
                    failure);
        }
    }

    private void faultLeader(
            int phaseIndex, String phaseName, String path,
            List<PhaseExecutionEvidence.LoopIteration> iterations,
            FlinkJobHandle job, ExecutableScenarioPlan.LeaderFault fault, Recorder evidence) {
        var request = fault.request();
        MonotonicDeadline deadline = MonotonicDeadline.start(request.timeout(), nanoTime);
        FlinkJobObservation.Attempt before = observe(job, deadline.remaining());
        FlinkHaControl.LeaderFaultEvidence raw;
        TokenCheckpointBarrier.Operation barrier = fault.recoveryBarrier().isPresent()
                ? new TokenCheckpointBarrier.Operation(runtime, flink, job,
                    evidence.expectedTaskManagers, deadline, sleeper, evidence.tokenProof) : null;
        try {
            if (fault.recoveryBarrier().isPresent() && (barrier == null || !barrier.beforeFault())) {
                throw new IllegalStateException("Pre-fault token-checkpoint readiness is unconfirmed");
            }
            if (barrier != null) before = observe(job, deadline.remaining());
            if (before.observation().filter(observed -> observed.state() == FlinkJobState.RUNNING
                    && observed.completedCheckpoints() > 0).isEmpty()) {
                throw new IllegalStateException(
                        "Leader fault requires a RUNNING job with a completed checkpoint");
            }
            Duration remainingBudget = deadline.remainingOrThrow(() -> new IllegalStateException(
                    "Leader fault exhausted its deadline during the pre-fault job observation"));
            raw = Objects.requireNonNull(request.tokenFault().filter(FlinkHaControl.TokenFault::submittedJob).isPresent()
                    ? runtime.faultLeader(request, remainingBudget, new TokenServiceControl.JobTarget(job.jobId(),
                        evidence.tokenProof.orElseThrow().submission().orElseThrow().jobAlias()))
                    : runtime.faultLeader(request, remainingBudget), "leader fault evidence");
        } catch (RuntimeException failure) {
            raw = new FlinkHaControl.LeaderFaultEvidence(request,
                    Optional.empty(), Optional.empty(), Optional.empty(), false, false,
                    Optional.empty(), Optional.empty(), 0, 0, 0, 0, false,
                    Optional.empty(), Optional.empty(), Optional.empty(),
                    V1ScenarioExecutor.diagnostics(failure));
        }
        List<String> observationErrors = new ArrayList<>();
        FlinkJobObservation.Attempt after = new FlinkJobObservation.Attempt(Optional.empty(),
                Optional.of("Leader fault exhausted its recovery deadline"));
        while (!deadline.remaining().isZero()) {
            after = observe(job, deadline.remaining());
            after.failure().ifPresent(observationErrors::add);
            if (!raw.applied() || !raw.healed() || !raw.errors().isEmpty()
                    || recoveredAfterLeadership(before, after)
                    || after.observation().filter(observed -> observed.state().terminal()).isPresent()) {
                break;
            }
            Duration remaining = deadline.remaining();
            if (remaining.isZero()) {
                break;
            }
            try {
                sleeper.sleep(remaining.compareTo(Duration.ofMillis(250)) < 0
                        ? remaining : Duration.ofMillis(250));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                observationErrors.add("InterruptedException: leader recovery observation interrupted");
                after = new FlinkJobObservation.Attempt(Optional.empty(),
                        Optional.of("Leader recovery observation interrupted"));
                break;
            }
        }
        if (barrier != null && raw.errors().isEmpty() && raw.applied() && raw.healed()
                && recoveredAfterLeadership(before, after)) {
            barrier.afterHeal(raw);
        }
        Optional<TokenCheckpointBarrier.Evidence> barrierEvidence = Optional.ofNullable(barrier)
                .map(TokenCheckpointBarrier.Operation::evidence);
        boolean barrierFailed = fault.recoveryBarrier().isPresent() && (barrierEvidence.isEmpty()
                || !barrierEvidence.orElseThrow().errors().isEmpty()
                || barrierEvidence.orElseThrow().afterCheckpoint().isEmpty());
        evidence.leaderFaults.add(new PhaseExecutionEvidence.LeaderFault(
                path, iterations, job.jobId(), before, after, raw, observationErrors, barrierEvidence));
        // Missing effect evidence is evaluated after the data oracle, never used to skip it.
        var step = new PhaseExecutionEvidence.StepEvidence(
                phaseIndex, phaseName, path, iterations, PhaseExecutionEvidence.StepKind.LEADER_FAULT,
                raw.errors().isEmpty() && !barrierFailed
                        ? PhaseExecutionEvidence.StepStatus.SUCCEEDED : PhaseExecutionEvidence.StepStatus.FAILED,
                "mode=" + request.mode() + " applied=" + raw.applied() + " healed=" + raw.healed());
        if (barrierFailed) evidence.stopAfter(step);
        else evidence.steps.add(step);
    }

    private FlinkJobObservation.Attempt observe(FlinkJobHandle job, Duration timeout) {
        try {
            return new FlinkJobObservation.Attempt(
                    Optional.of(flink.observe(job, timeout)), Optional.empty());
        } catch (IOException | RuntimeException failure) {
            return new FlinkJobObservation.Attempt(Optional.empty(), Optional.of(
                    String.join("; caused by ", V1ScenarioExecutor.diagnostics(failure))));
        }
    }

    private static boolean recoveredAfterLeadership(
            FlinkJobObservation.Attempt before, FlinkJobObservation.Attempt after) {
        return after.observation().filter(observed ->
                (observed.state() == FlinkJobState.RUNNING || observed.state() == FlinkJobState.FINISHED)
                        && observed.restoredCheckpoints() > 0
                        && observed.latestRestore().isPresent()
                        && !observed.latestRestore().equals(before.observation()
                                .flatMap(FlinkJobObservation::latestRestore))).isPresent();
    }

    private void executeLoop(
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> outerIterations,
            ExecutableScenarioPlan.Loop loop,
            FlinkJobHandle job,
            Recorder evidence)
            throws PhaseExecutionException {
        for (int iteration = 1; iteration <= loop.times(); iteration++) {
            if (evidence.stopped()) return;
            List<PhaseExecutionEvidence.LoopIteration> iterations =
                    new ArrayList<>(outerIterations);
            iterations.add(new PhaseExecutionEvidence.LoopIteration(
                    path, iteration, loop.times()));
            executeSteps(
                    phaseIndex,
                    phaseName,
                    path + "/loop/steps",
                    loop.steps(),
                    List.copyOf(iterations),
                    job,
                    evidence);
        }
    }

    private static void succeeded(
            Recorder evidence,
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            PhaseExecutionEvidence.StepKind kind,
            String detail) {
        evidence.steps.add(new PhaseExecutionEvidence.StepEvidence(
                phaseIndex,
                phaseName,
                path,
                loopIterations,
                kind,
                PhaseExecutionEvidence.StepStatus.SUCCEEDED,
                detail));
    }

    private static PhaseExecutionException failed(
            Recorder evidence,
            int phaseIndex,
            String phaseName,
            String path,
            List<PhaseExecutionEvidence.LoopIteration> loopIterations,
            PhaseExecutionEvidence.StepKind kind,
            PhaseExecutionException.Outcome outcome,
            String reason,
            Throwable cause) {
        evidence.steps.add(new PhaseExecutionEvidence.StepEvidence(
                phaseIndex,
                phaseName,
                path,
                loopIterations,
                kind,
                PhaseExecutionEvidence.StepStatus.FAILED,
                reason));
        return new PhaseExecutionException(
                outcome,
                reason,
                path,
                loopIterations,
                evidence.snapshot(),
                cause);
    }

    private static PhaseExecutionException.Outcome timeoutOutcome(
            ExecutableScenarioPlan.TimeoutOutcome outcome) {
        return switch (outcome) {
            case FAIL -> PhaseExecutionException.Outcome.FAIL;
            case INCONCLUSIVE -> PhaseExecutionException.Outcome.INCONCLUSIVE;
        };
    }

    static void sleep(Duration duration) throws InterruptedException {
        Thread.sleep(duration.toMillis(), duration.toNanosPart() % 1_000_000);
    }

    /** Evidence accumulated by one {@link #execute} call. */
    private static final class Recorder {
        private final List<PhaseExecutionEvidence.StepEvidence> steps = new ArrayList<>();
        private final List<PhaseExecutionEvidence.TaskManagerKill> kills = new ArrayList<>();
        private final List<PhaseExecutionEvidence.NetworkFault> networkFaults = new ArrayList<>();
        private final List<PhaseExecutionEvidence.TaskManagerRestart> restarts = new ArrayList<>();
        private final List<PhaseExecutionEvidence.LeaderFault> leaderFaults = new ArrayList<>();
        private final List<PhaseExecutionEvidence.BrokerOperation> brokers = new ArrayList<>();
        private final List<PhaseExecutionEvidence.PacketFault> packets = new ArrayList<>();
        private final List<SavepointLifecycle.Evidence> savepoints = new ArrayList<>();
        private final List<CheckpointStorageFault.Evidence> storageFaults = new ArrayList<>();
        private final List<org.savonitar.flink.stability.runtime.api.KafkaLogCapture.Partition> kafkaPartitions;
        private final int expectedTaskManagers;
        private final Optional<TokenScopeProof.Requirement> tokenProof;
        private PhaseExecutionEvidence.StepEvidence stoppingStep;
        private com.fasterxml.jackson.databind.JsonNode armedCheckpoint;
        private long armedCheckpointId;
        private final ExecutableScenarioPlan.Sink sink;
        private final int sinkPartitions;

        private Recorder(int expectedTaskManagers, Optional<TokenScopeProof.Requirement> tokenProof,
                         ExecutableScenarioPlan.KafkaCluster kafka, ExecutableScenarioPlan.Sink sink) {
            this.sink = sink;
            if (!kafka.alias().equals(sink.topic().cluster())) {
                throw new IllegalArgumentException("Sink cluster differs from the executable Kafka cluster");
            }
            sinkPartitions = kafka.topics().stream().filter(topic -> topic.name().equals(sink.topic().topic()))
                    .findFirst().orElseThrow().partitions();
            kafkaPartitions = kafka.brokers() == 1 ? List.of() : kafka.topics().stream().flatMap(topic -> java.util.stream.IntStream.range(0, topic.partitions())
                    .mapToObj(partition -> new org.savonitar.flink.stability.runtime.api.KafkaLogCapture.Partition(topic.name(), partition))).toList();
            this.expectedTaskManagers = expectedTaskManagers;
            this.tokenProof = tokenProof;
        }

        private void recordFaultEffect(int phaseIndex, String phaseName, String path,
                List<PhaseExecutionEvidence.LoopIteration> iterations, PhaseExecutionEvidence.StepKind kind,
                boolean confirmed) {
            var step = new PhaseExecutionEvidence.StepEvidence(phaseIndex, phaseName, path, iterations, kind,
                    confirmed ? PhaseExecutionEvidence.StepStatus.SUCCEEDED : PhaseExecutionEvidence.StepStatus.UNCONFIRMED,
                    "effectConfirmed=" + confirmed);
            if (confirmed) steps.add(step);
            else stopAfter(step);
        }

        /** Stopping future actions requires the same unsuccessful step that explains the stop to the recovery report. */
        private void stopAfter(PhaseExecutionEvidence.StepEvidence step) {
            if (step.status() == PhaseExecutionEvidence.StepStatus.SUCCEEDED) {
                throw new IllegalArgumentException("A successful step cannot stop phase execution");
            }
            steps.add(step);
            stoppingStep = step;
        }

        private boolean stopped() {
            return stoppingStep != null;
        }

        private PhaseExecutionEvidence snapshot() {
            return new PhaseExecutionEvidence(steps, kills, networkFaults, restarts, leaderFaults, brokers, packets, savepoints, storageFaults);
        }
    }
}

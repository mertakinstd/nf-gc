/*
 * Copyright 2026, Mert Akin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package mertakinstd.plugin

import java.nio.file.FileSystems
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.PathMatcher
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import java.util.function.BiConsumer

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import groovyx.gpars.dataflow.expression.DataflowExpression
import nextflow.Session
import nextflow.extension.CH
import nextflow.file.FileHelper
import nextflow.processor.PublishDir
import nextflow.processor.TaskId
import nextflow.processor.TaskPath
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.script.ProcessConfigV1
import nextflow.script.ProcessConfigV2
import nextflow.script.params.EachInParam
import nextflow.script.params.FileOutParam
import nextflow.script.params.InputsList
import nextflow.script.params.OutParam
import nextflow.script.params.TupleOutParam
import nextflow.script.params.v2.ProcessOutput
import nextflow.script.params.v2.ProcessOutputsDef
import nextflow.script.params.v2.ProcessTopic

/**
 * Tracks Nextflow-owned task outputs and reclaims them according to the
 * configured GC policy.
 *
 * Detection, ownership, retention, provenance, and deletion are concrete-Path
 * based in both modes. Process mode advances the same Path state at producer/
 * consumer process boundaries; artifact mode can advance it at exact task/runtime
 * last-use boundaries. Unknown liveness falls back conservatively without changing
 * the artifact identity or eventual retention policy.
 */
@Slf4j
@CompileStatic
final class GcArtifactRegistry {

    static final String KEEP_PUBLISH_DIR = 'PUBLISH_DIR'
    static final String KEEP_WORKFLOW_OUTPUT = 'WORKFLOW_OUTPUT'
    static final String KEEP_CACHED = 'CACHED'
    static final String KEEP_TARGET_DIR = 'TARGET_DIR'
    static final String KEEP_UNKNOWN = 'UNKNOWN'

    static enum DeleteStatus {
        DELETED,
        MISSING,
        FAILED
    }

    @CompileStatic
    static final class Update {
        final List<Path> tracked
        final List<Path> held
        final List<DeletionResult> deletions
        final String keepReason

        Update(
            Collection<Path> tracked,
            Collection<Path> held,
            Collection<DeletionResult> deletions,
            String keepReason=null
        ) {
            this.tracked = Collections.unmodifiableList(new ArrayList<Path>(tracked))
            this.held = Collections.unmodifiableList(new ArrayList<Path>(held))
            this.deletions = Collections.unmodifiableList(new ArrayList<DeletionResult>(deletions))
            this.keepReason = keepReason
        }
    }

    @CompileStatic
    static final class DeletionResult {
        final TaskProcessor process
        final Path path
        final DeleteStatus status
        final String error
        final long bytes
        final long trackedBytes
        final long createdAtMs
        final String taskId
        final String taskName
        final String route

        DeletionResult(
            TaskProcessor process,
            Path path,
            DeleteStatus status,
            String error=null,
            long bytes=0L,
            long trackedBytes=0L,
            long createdAtMs=0L,
            String taskId=null,
            String taskName=null,
            String route=null
        ) {
            this.process = process
            this.path = path
            this.status = status
            this.error = error
            this.bytes = bytes
            this.trackedBytes = trackedBytes
            this.createdAtMs = createdAtMs
            this.taskId = taskId
            this.taskName = taskName
            this.route = route
        }
    }

    @CompileStatic
    private static final class PortDemand {
        final GcProcessGraph.OutputPort port
        final GcProcessGraph.PortRouteKind kind
        final Set<TaskProcessor> expectedConsumers
        boolean ambiguous

        PortDemand(
            GcProcessGraph.OutputPort port,
            GcProcessGraph.PortRouteKind kind,
            Collection<TaskProcessor> expectedConsumers
        ) {
            this.port = port
            this.kind = kind
            final Set<TaskProcessor> copy = newIdentityProcessSet()
            if( expectedConsumers != null )
                copy.addAll(expectedConsumers)
            this.expectedConsumers = copy
        }
    }

    @CompileStatic
    private static final class StagedInputMatch {
        final Path source
        final boolean exact

        StagedInputMatch(Path source, boolean exact) {
            this.source = source
            this.exact = exact
        }
    }

    @CompileStatic
    private static final class PublicationProtection {
        final Set<Path> retained = new LinkedHashSet<>()
        final Set<Path> deferred = new LinkedHashSet<>()
    }

    /**
     * Mode-independent output classification for one successful task. The two GC
     * modes consume the same ownership/retention facts and differ only in the
     * lifecycle evidence they require before reclaiming an eligible Path.
     */
    @CompileStatic
    private static final class TaskOutputPlan {
        Map<Path, Set<GcProcessGraph.OutputPort>> outputPortsByPath
        Map<Path, DirectorySymlinkScan> directoryScans = Collections.emptyMap()
        final Set<Path> nonIndependentOutputs = new LinkedHashSet<>()
        final List<Path> ownedOutputs = new ArrayList<>()
        final Map<Path,Path> exactPassThrough = new LinkedHashMap<>()
        final Set<Path> ambiguousPassThroughSources = new LinkedHashSet<>()
        final Set<Path> workflowRetainedDeclarations = new LinkedHashSet<>()
        final Map<Path, String> keptOwnedOutputs = new LinkedHashMap<>()
        final List<Path> reclaimableOwnedOutputs = new ArrayList<>()
        boolean hasLifecycleCandidates
        PublicationProtection publication = new PublicationProtection()
        boolean workflowFallback
        boolean targetDirUnsafe
        boolean filesystemFallback
    }

    @CompileStatic
    private static final class ArtifactState {
        final Path path
        Path workDir
        TaskProcessor owner
        boolean producerComplete
        boolean workflowOutput
        boolean unknownRetained
        boolean processFallback
        boolean fallbackRequiresGlobalSeal
        String taskId
        String taskName
        long bytes
        long createdAtMs
        String route
        final Map<GcProcessGraph.OutputPort, PortDemand> demands = new LinkedHashMap<>()
        final Set<TaskProcessor> completedConsumers = newIdentityProcessSet()
        final Set<DataflowExpression> completionGuards = newIdentityExpressionSet()

        ArtifactState(Path path) {
            this.path = path
        }
    }

    private final GcProcessGraph graph
    private final Session session
    private final GcMode gcMode
    /* Optional test-only lifecycle sink; GcObserver remains the trace I/O owner. */
    private final BiConsumer<String,String> traceSink
    private final GcTelemetry telemetry

    /* Shared concrete-artifact ownership and hold state. */
    private final Set<Path> globalHeldArtifacts = new LinkedHashSet<>()

    private final Set<Path> publishedSources = new LinkedHashSet<>()
    private final Map<Path, Path> deferredPublicationBackings = new LinkedHashMap<>()
    private final Map<Path, Set<TaskRun>> taskHoldsByArtifact = new LinkedHashMap<>()
    private final Map<TaskRun, Set<Path>> heldArtifactsByTask = new IdentityHashMap<>()
    private final Map<Path, Set<TaskProcessor>> processHoldsByArtifact = new LinkedHashMap<>()
    private final Map<TaskProcessor, Set<Path>> heldArtifactsByProcess = new IdentityHashMap<>()

    private final Set<TaskProcessor> dependencyClosed = newIdentityProcessSet()
    private final Set<TaskProcessor> terminatedProcesses = newIdentityProcessSet()
    private final Set<GcProcessGraph.OutputPort> outputPortsClosed = new LinkedHashSet<>()
    private final Set<TaskRun> pendingTasks = newIdentityTaskSet()
    private final Set<TaskId> completedTaskIds = new LinkedHashSet<>()
    private final Set<TaskRun> completedTasksWithoutId = newIdentityTaskSet()
    private final Set<TaskProcessor> unsafeReservationConsumers = newIdentityProcessSet()

    /* Shared concrete-Path liveness state. */
    private final Map<Path, ArtifactState> artifactStates = new LinkedHashMap<>()
    private final Map<GcProcessGraph.OutputPort, Set<Path>> artifactsByPort = new LinkedHashMap<>()
    private final Set<GcProcessGraph.OutputPort> workflowOutputPorts = new LinkedHashSet<>()
    private final Set<GcProcessGraph.OutputPort> runtimeSealedPorts = new LinkedHashSet<>()
    /* The observer sets both right after construction, before any task event.
     * Untrusted provenance or a non-empty port set means the run declares
     * workflow outputs. */
    private boolean workflowOutputProvenanceTrusted = true
    private boolean flowComplete

    GcArtifactRegistry(
        GcProcessGraph graph,
        Session session=null,
        GcMode gcMode=GcMode.ARTIFACT,
        BiConsumer<String,String> traceSink=null,
        GcTelemetry telemetry=null
    ) {
        if( graph == null )
            throw new IllegalArgumentException('Process graph must not be null')
        if( gcMode == null )
            throw new IllegalArgumentException('GC mode must not be null')
        this.graph = graph
        this.session = session
        this.gcMode = gcMode
        this.traceSink = traceSink
        this.telemetry = telemetry ?: new GcTelemetry(new GcConfig(gcMode))
    }


    synchronized void setWorkflowOutputPorts(Collection<GcProcessGraph.OutputPort> ports, boolean trusted) {
        workflowOutputPorts.clear()
        if( ports != null )
            workflowOutputPorts.addAll(ports)
        workflowOutputProvenanceTrusted = trusted
    }

    synchronized List<DeletionResult> onRuntimeRouteSealed(GcProcessGraph.OutputPort port) {
        if( port == null )
            return Collections.emptyList()
        if( !runtimeSealedPorts.add(port) )
            return Collections.emptyList()

        tracePortEvent('RUNTIME_ROUTE_SEALED', port)

        final Set<Path> paths = artifactsByPort.get(port)
        if( paths == null || paths.isEmpty() )
            return Collections.emptyList()
        return finishDeletions(deleteReadyArtifacts(new ArrayList<Path>(paths)))
    }

    synchronized void onFilePublish(Path source) {
        final Path path = normalize(source, null)
        if( path == null )
            return

        final Path backing = deferredPublicationBackings.remove(path)
        if( backing != null ) {
            retainArtifactConservatively(backing)
            return
        }
        publishedSources.add(path)
    }

    /**
     * Nextflow 26.04.x drains the publish pool before notifying flow completion.
     * On a successful flow, any unresolved async saveAs candidate that never
     * emitted FilePublishEvent is therefore proven unpublished. Both clocks also
     * gain a global future-demand seal because the workflow and operators have
     * completed.
     */
    synchronized List<DeletionResult> onFlowComplete() {
        telemetry.beginFlowComplete()
        if( !successfulFlowCompletion() )
            return Collections.emptyList()

        /*
         * Nextflow 26.04 and 26.10 reach TraceObserverV2.onFlowComplete only after
         * Session.await() has joined process/operator activity and Session.destroy()
         * has drained the finalize/publish pools. This is the coarse global seal
         * used by both modes for otherwise-unobservable demand and deferred async
         * publication decisions.
         */
        flowComplete = true
        deferredPublicationBackings.clear()
        globalHeldArtifacts.clear()
        publishedSources.clear()

        if( !workflowOutputProvenanceTrusted )
            return Collections.emptyList()
        return finishDeletions(deleteReadyArtifacts(new ArrayList<Path>(artifactStates.keySet())))
    }

    /**
     * Reserve concrete input Paths as soon as Nextflow has resolved a pending
     * task. Detection is mode-independent; only the later liveness clock differs.
     */
    synchronized void onTaskPending(TaskRun task) {
        if( task == null || task.processor == null || !graph.contains(task.processor) )
            return
        if( isTaskCompleted(task) || !pendingTasks.add(task) )
            return

        final Set<Path> sources
        try {
            sources = taskReservationSources(task)
        }
        catch( Exception e ) {
            markConsumerReservationUnsafe(task.processor)
            log.warn "nf-gc could not resolve pending task inputs for ${task.name}; liveness will fall back conservatively", e
            return
        }

        for( Path source : sources )
            addTaskHold(source, task)
    }

    synchronized Update onTaskComplete(TaskRun task) {
        if( task == null || task.processor == null || !graph.contains(task.processor) )
            return emptyUpdate(KEEP_UNKNOWN)

        final TaskProcessor process = task.processor
        if( !markTaskCompleted(task) )
            return emptyUpdate()
        pendingTasks.remove(task)

        final Path workDir = normalize(task.workDir, null)
        if( workDir == null ) {
            final List<Path> held = promoteAllTaskHolds(task, process)
            return new Update(Collections.<Path>emptyList(), held, Collections.<DeletionResult>emptyList(), KEEP_UNKNOWN)
        }

        final Map<Path,Path> stagedInputs
        try {
            stagedInputs = stagedInputSources(task, workDir)
        }
        catch( Throwable e ) {
            final List<Path> held = promoteAllTaskHolds(task, process)
            log.warn "nf-gc could not resolve staged inputs for task ${task.name}; keeping outputs", e
            return new Update(Collections.<Path>emptyList(), held, Collections.<DeletionResult>emptyList(), KEEP_UNKNOWN)
        }

        if( task.cached ) {
            final List<DeletionResult> released = finishDeletions(completeCachedTask(task, stagedInputs.values()))
            return new Update(Collections.<Path>emptyList(), Collections.<Path>emptyList(), released, KEEP_CACHED)
        }

        if( !task.isSuccess() || task.isFailed() ) {
            /* A failed task may be retried after its process operator has already
             * stopped. Promote concrete reservations to the coarse process fallback
             * rather than inventing retry lifecycle state here. */
            final List<Path> held = promoteAllTaskHolds(task, process)
            return new Update(Collections.<Path>emptyList(), held, Collections.<DeletionResult>emptyList(), KEEP_UNKNOWN)
        }

        final TaskOutputPlan plan
        try {
            plan = classifyTaskOutputs(task, workDir, stagedInputs)
        }
        catch( Throwable e ) {
            final List<Path> held = promoteAllTaskHolds(task, process)
            log.warn "nf-gc could not classify output artifacts for task ${task.name}; keeping outputs", e
            return new Update(Collections.<Path>emptyList(), held, Collections.<DeletionResult>emptyList(), KEEP_UNKNOWN)
        }

        if( plan.workflowFallback ) {
            /* Exact workflow-output provenance is a retention fact shared by both
             * modes. If it cannot be resolved for this task, keep the task outputs
             * and any pass-through backing Paths rather than allowing the mode's
             * liveness clock to guess. */
            for( Path source : plan.exactPassThrough.values() )
                retainArtifactConservatively(source)

            recordKeptOutputs(task, plan.ownedOutputs, KEEP_WORKFLOW_OUTPUT, plan.directoryScans)
            final List<DeletionResult> released = finishDeletions(completeTaskConsumer(task, resolvedConsumerSources(task, stagedInputs.values())))
            return new Update(Collections.<Path>emptyList(), Collections.<Path>emptyList(), released, KEEP_WORKFLOW_OUTPUT)
        }

        return applyTaskPlan(task, workDir, stagedInputs, plan)
    }

    /** Release reservations held by a cached consumer task. */
    synchronized List<DeletionResult> onTaskCached(TaskRun task) {
        if( task == null || task.processor == null )
            return Collections.emptyList()
        if( !graph.contains(task.processor) )
            return Collections.emptyList()
        if( !markTaskCompleted(task) )
            return Collections.emptyList()
        pendingTasks.remove(task)

        Collection<Path> sources = Collections.<Path>emptySet()
        try {
            sources = taskReservationSources(task)
        }
        catch( Exception e ) {
            markConsumerReservationUnsafe(task.processor)
            log.warn "nf-gc could not resolve cached task inputs for ${task.name}; liveness will remain conservative", e
        }
        return finishDeletions(completeCachedTask(task, sources))
    }

    private List<DeletionResult> completeCachedTask(TaskRun task, Collection<Path> sources) {
        final TaskProcessor process = task.processor
        final Set<Path> inputSources = resolvedConsumerSources(task, sources)

        if( !inputSources.isEmpty() ) {
            if( cachedProcessMayRetainInputs(task, process) ) {
                for( Path source : inputSources )
                    retainArtifactConservatively(source)
            }
            else if( cachedProcessMayForwardInputs(process) ) {
                for( Path source : inputSources )
                    addCoarseLifecycleHold(source, process)
            }
        }

        return completeTaskConsumer(task, inputSources)
    }

    private Set<Path> resolvedConsumerSources(TaskRun task, Collection<Path> observedSources) {
        final Set<Path> resolved = new LinkedHashSet<>()
        final Set<Path> held = heldArtifactsByTask.get(task)
        if( held != null )
            resolved.addAll(held)
        if( observedSources != null ) {
            for( Path raw : observedSources ) {
                final Path path = normalize(raw, null)
                if( path != null )
                    resolved.add(path)
            }
        }
        return resolved
    }

    private boolean cachedProcessMayRetainInputs(TaskRun task, TaskProcessor process) {
        if( !workflowOutputProvenanceTrusted )
            return true
        if( intersects(graph.outputPortsOf(process), workflowOutputPorts) )
            return true
        try {
            final List<PublishDir> directives = task.config != null ? task.config.getPublishDir() : null
            if( directives != null ) {
                for( PublishDir directive : directives ) {
                    if( directive == null || directive.isEnabled() )
                        return true
                }
            }
        }
        catch( Throwable ignored ) {
            return true
        }
        return false
    }

    private boolean cachedProcessMayForwardInputs(TaskProcessor process) {
        for( GcProcessGraph.OutputPort port : graph.outputPortsOf(process) ) {
            if( !graph.isTerminal(port) )
                return true
        }
        return false
    }

    /**
     * Resolve the mode-independent ownership and retention facts for a successful
     * task. No liveness/closure decision is made here.
     */
    private TaskOutputPlan classifyTaskOutputs(TaskRun task, Path workDir, Map<Path,Path> stagedInputs) {
        final TaskOutputPlan plan = new TaskOutputPlan()
        final Set<Path> outputs = outputPaths(task)
        final Set<Path> realizedOutputs = realizedOutputPaths(outputs, workDir)
        final Map<Path, DirectorySymlinkScan> directoryScans = scanRealDirectoryOutputs(realizedOutputs, workDir)
        plan.directoryScans = directoryScans
        plan.nonIndependentOutputs.addAll(nonIndependentOutputPaths(realizedOutputs, workDir, directoryScans))
        plan.filesystemFallback = !plan.nonIndependentOutputs.isEmpty()

        for( Path artifact : realizedOutputs ) {
            final StagedInputMatch staged = stagedInputMatch(artifact, stagedInputs)
            if( staged != null ) {
                if( staged.exact && !plan.nonIndependentOutputs.contains(artifact) )
                    plan.exactPassThrough.put(artifact, staged.source)
                else {
                    plan.ambiguousPassThroughSources.add(staged.source)
                    plan.filesystemFallback = true
                }
                continue
            }
            for( Map.Entry<Path,Path> entry : stagedInputs.entrySet() ) {
                final Path stagedPath = entry.key
                if( stagedPath != null && stagedPath.startsWith(artifact) && !stagedPath.equals(artifact) ) {
                    plan.ambiguousPassThroughSources.add(entry.value)
                    plan.filesystemFallback = true
                }
            }
            plan.ownedOutputs.add(artifact)
        }

        for( Path source : plan.ambiguousPassThroughSources )
            retainArtifactConservatively(source)

        final boolean typed = task.processor.config instanceof ProcessConfigV2
        final Set<Path> inputSources = new LinkedHashSet<>(stagedInputs.values())
        inputSources.addAll(taskReservationSources(task))
        inputSources.removeAll(stagedInputs.keySet())

        /* Only task-owned outputs can establish a new symlink backing relation.
         * Staged pass-through symlinks are represented by their exact source Path.
         * Checking inputSources as well covers the case where a fast consumer
         * finishes before the upstream producer's onTaskComplete registers ownership. */
        if( retainSymlinkBackingArtifacts(plan.ownedOutputs, workDir, inputSources, stagedInputs, directoryScans) )
            plan.filesystemFallback = true

        if( !workflowOutputProvenanceTrusted ) {
            plan.workflowFallback = true
            return plan
        }

        try {
            plan.outputPortsByPath = outputPortsByPath(task, workDir, inputSources)
        }
        catch( Throwable e ) {
            log.warn "nf-gc could not resolve output-port provenance for task ${task.name}; its outputs and pass-through sources fall back conservatively", e
            plan.outputPortsByPath = null
        }
        if( typed || !inputSources.isEmpty() )
            classifyUnstagedPassThrough(task.processor, typed, plan, realizedOutputs, stagedInputs, inputSources)

        if( !workflowOutputPorts.isEmpty() ) {
            if( plan.outputPortsByPath == null ) {
                plan.workflowFallback = true
                return plan
            }

            final Set<Path> declarations = new LinkedHashSet<>(plan.ownedOutputs)
            declarations.addAll(plan.exactPassThrough.keySet())
            for( Path declaration : declarations ) {
                final Set<GcProcessGraph.OutputPort> ports = plan.outputPortsByPath.get(declaration)
                if( ports == null || ports.isEmpty() ) {
                    plan.workflowFallback = true
                    return plan
                }
                if( intersects(ports, workflowOutputPorts) )
                    plan.workflowRetainedDeclarations.add(declaration)
            }
        }

        final Path targetDir = normalize(task.targetDir, null)
        plan.targetDirUnsafe = targetDir == null || !targetDir.equals(workDir)

        if( !plan.targetDirUnsafe ) {
            /* publishDir sees only realized work-directory outputs; a typed
             * pass-through emitted as its upstream Path is never published. */
            final Set<Path> publicationCandidates = new LinkedHashSet<>(plan.ownedOutputs)
            for( Path declaration : plan.exactPassThrough.keySet() ) {
                if( realizedOutputs.contains(declaration) )
                    publicationCandidates.add(declaration)
            }
            plan.publication = publicationProtection(task, publicationCandidates)
        }

        /* This is the single owned-Path eligibility partition consumed by both
         * modes. Liveness may differ after this point; permanent retention must not. */
        for( Path artifact : plan.ownedOutputs ) {
            if( plan.publication.retained.contains(artifact) ) {
                plan.keptOwnedOutputs.put(artifact, KEEP_PUBLISH_DIR)
                continue
            }
            if( plan.nonIndependentOutputs.contains(artifact) ) {
                plan.keptOwnedOutputs.put(artifact, KEEP_UNKNOWN)
                continue
            }
            plan.hasLifecycleCandidates = true
            if( plan.workflowRetainedDeclarations.contains(artifact) )
                plan.keptOwnedOutputs.put(artifact, KEEP_WORKFLOW_OUTPUT)
            else
                plan.reclaimableOwnedOutputs.add(artifact)
        }
        return plan
    }

    /**
     * A typed output or topic can re-emit an input as its upstream Path, or a
     * staged input as a Path derived from its staged name, without adding it to
     * the task's output files. Input sources are the staged sources plus the
     * Paths Nextflow passes unstaged in task inputs. Such a Path is the same
     * artifact flowing on: an exact source extends that source's demand like any
     * pass-through, and a Path inside or around an input tree retains that
     * source conservatively. Without an exact output mapping any input may have
     * been re-emitted, so every source is treated as a pass-through of unknown
     * route.
     */
    private void classifyUnstagedPassThrough(
        TaskProcessor process,
        boolean typed,
        TaskOutputPlan plan,
        Set<Path> realizedOutputs,
        Map<Path,Path> stagedInputs,
        Set<Path> inputSources
    ) {
        if( plan.outputPortsByPath == null ) {
            if( typed || cachedProcessMayForwardInputs(process) || intersects(graph.outputPortsOf(process), workflowOutputPorts) ) {
                for( Path source : inputSources )
                    plan.exactPassThrough.put(source, source)
            }
            return
        }

        for( Path emitted : plan.outputPortsByPath.keySet() ) {
            if( realizedOutputs.contains(emitted) )
                continue
            if( inputSources.contains(emitted) ) {
                plan.exactPassThrough.put(emitted, emitted)
                continue
            }
            boolean exactStaged = false
            for( Map.Entry<Path,Path> staged : stagedInputs.entrySet() ) {
                if( emitted.equals(staged.key) ) {
                    plan.exactPassThrough.put(emitted, staged.value)
                    exactStaged = true
                }
                else if( physicalTreesOverlap(emitted, staged.key) ) {
                    retainArtifactConservatively(staged.value)
                    plan.filesystemFallback = true
                }
            }
            if( exactStaged )
                continue
            for( Path source : inputSources ) {
                if( physicalTreesOverlap(emitted, source) ) {
                    retainArtifactConservatively(source)
                    plan.filesystemFallback = true
                }
            }
        }
    }

    private Update applyTaskPlan(TaskRun task, Path workDir, Map<Path,Path> stagedInputs, TaskOutputPlan plan) {
        final TaskProcessor process = task.processor
        final List<Path> newlyHeld = new ArrayList<>()
        boolean unknownPassThrough = false

        /* Extend concrete pass-through lineage before releasing this task's input
         * reservation. This detection is shared by both clocks. */
        for( Map.Entry<Path,Path> entry : plan.exactPassThrough.entrySet() ) {
            final Path declaration = entry.key
            final Path source = entry.value
            final Set<GcProcessGraph.OutputPort> ports = plan.outputPortsByPath?.get(declaration)

            if( plan.workflowRetainedDeclarations.contains(declaration) ) {
                retainWorkflowArtifact(source)
                continue
            }

            if( ports != null && !ports.isEmpty() ) {
                extendArtifactDemand(source, ports)
            }
            else {
                unknownPassThrough = true
                if( addCoarseLifecycleHold(source, process) )
                    newlyHeld.add(source)
            }

            if( plan.targetDirUnsafe || plan.publication.retained.contains(declaration) )
                retainArtifactConservatively(source)
            else if( plan.publication.deferred.contains(declaration) )
                deferPublication(declaration, source)
        }

        final List<DeletionResult> releasedInputDeletions = completeTaskConsumer(task, resolvedConsumerSources(task, stagedInputs.values()))

        if( plan.targetDirUnsafe ) {
            recordKeptOutputs(task, plan.ownedOutputs, KEEP_TARGET_DIR, plan.directoryScans)
            return new Update(
                Collections.<Path>emptyList(),
                newlyHeld,
                finishDeletions(releasedInputDeletions),
                KEEP_TARGET_DIR
            )
        }

        final String taskId = taskIdOf(task)
        final String taskName = taskNameOf(task)
        final long nowMs = System.currentTimeMillis()
        final Set<Object> seenFileKeys = new HashSet<Object>()
        for( Map.Entry<Path, String> kept : plan.keptOwnedOutputs.entrySet() ) {
            telemetry.onArtifactKept(
                process.name,
                kept.key,
                measureArtifactBytes(kept.key, plan.directoryScans, plan.ownedOutputs, seenFileKeys),
                kept.value,
                nowMs,
                taskId,
                taskName
            )
        }

        if( !plan.ownedOutputs.isEmpty() && !plan.hasLifecycleCandidates ) {
            final String reason = plan.filesystemFallback ? KEEP_UNKNOWN : KEEP_PUBLISH_DIR
            if( releasedInputDeletions.isEmpty() )
                telemetry.flush()
            return new Update(
                Collections.<Path>emptyList(),
                newlyHeld,
                finishDeletions(releasedInputDeletions),
                reason
            )
        }

        final List<Path> newlyTracked = new ArrayList<>()
        final List<Path> candidates = new ArrayList<>()
        final boolean hasWorkflowRetained = !plan.workflowRetainedDeclarations.isEmpty()

        for( Path artifact : plan.reclaimableOwnedOutputs ) {
            final ArtifactState state = stateFor(artifact)
            if( state.owner != null && !state.owner.is(process) ) {
                log.warn "nf-gc observed conflicting artifact ownership for ${artifact}; keeping output"
                retainArtifactConservatively(artifact)
                continue
            }

            final boolean isNew = (state.owner == null)
            if( isNew ) {
                state.owner = process
                state.workDir = workDir
                newlyTracked.add(artifact)
            }
            state.producerComplete = true

            final Set<GcProcessGraph.OutputPort> ports = plan.outputPortsByPath?.get(artifact)
            if( ports == null || ports.isEmpty() ) {
                state.processFallback = true
                state.fallbackRequiresGlobalSeal = processMayRequireGlobalSeal(process)
                if( processHasOpaquePort(process) )
                    state.unknownRetained = true
                addProcessCompletionGuards(state, process)
            }
            else {
                addArtifactDemands(state, ports)
            }

            if( isNew ) {
                state.taskId = taskId
                state.taskName = taskName
                state.bytes = measureArtifactBytes(artifact, plan.directoryScans, plan.ownedOutputs, seenFileKeys)
                state.createdAtMs = nowMs
                state.route = classifyTrackedRoute(state)
                telemetry.onArtifactTracked(
                    process.name,
                    artifact,
                    state.bytes,
                    state.route,
                    state.createdAtMs,
                    state.taskId,
                    state.taskName
                )
            }

            if( plan.publication.deferred.contains(artifact) )
                deferPublication(artifact, artifact)
            candidates.add(artifact)
        }

        final List<DeletionResult> deletions = new ArrayList<>(releasedInputDeletions)
        deletions.addAll(deleteReadyArtifacts(candidates))
        if( deletions.isEmpty() )
            telemetry.flush()

        final String keepReason
        if( hasWorkflowRetained && plan.hasLifecycleCandidates && deletions.isEmpty() )
            keepReason = KEEP_WORKFLOW_OUTPUT
        else if( unknownPassThrough || plan.filesystemFallback )
            keepReason = KEEP_UNKNOWN
        else
            keepReason = null

        return new Update(newlyTracked, newlyHeld, finishDeletions(deletions), keepReason)
    }

    /**
     * When exact Path-to-port provenance is unavailable, only that concrete Path
     * falls back to producer-wide process closure. If the producer exposes demand
     * outside the process projection, that Path alone requires the global seal.
     */
    private boolean processMayRequireGlobalSeal(TaskProcessor process) {
        if( process == null )
            return true

        final Set<GcProcessGraph.OutputPort> ports = graph.outputPortsOf(process)
        if( ports.isEmpty() )
            return true

        for( GcProcessGraph.OutputPort port : ports ) {
            if( graph.requiresGlobalSeal(port) || graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK )
                return true
        }
        return false
    }

    private boolean processHasOpaquePort(TaskProcessor process) {
        if( process == null )
            return false
        for( GcProcessGraph.OutputPort port : graph.outputPortsOf(process) ) {
            if( graph.isOpaque(port) )
                return true
        }
        return false
    }

    private void addProcessCompletionGuards(ArtifactState state, TaskProcessor process) {
        if( state == null || process == null )
            return
        for( GcProcessGraph.OutputPort port : graph.outputPortsOf(process) )
            state.completionGuards.addAll(graph.completionGuardsOf(port))
    }

    private void addProcessCompletionGuards(Path source, TaskProcessor process) {
        if( source == null || process == null )
            return
        for( GcProcessGraph.OutputPort port : graph.outputPortsOf(process) ) {
            final Set<DataflowExpression> guards = graph.completionGuardsOf(port)
            if( !guards.isEmpty() )
                stateFor(source).completionGuards.addAll(guards)
        }
    }

    private static boolean hasUnboundCompletionGuard(ArtifactState state) {
        for( DataflowExpression guard : state.completionGuards ) {
            if( !guard.isBound() )
                return true
        }
        return false
    }

    synchronized List<DeletionResult> onProcessTerminated(TaskProcessor process) {
        if( process == null || !graph.contains(process) )
            return Collections.emptyList()
        if( !terminatedProcesses.add(process) )
            return Collections.emptyList()

        final Set<Path> candidates = new LinkedHashSet<>()
        for( GcProcessGraph.OutputPort port : graph.outputPortsOf(process) ) {
            final Set<Path> paths = artifactsByPort.get(port)
            if( paths != null )
                candidates.addAll(paths)
        }
        for( ArtifactState state : artifactStates.values() ) {
            if( state.owner != null && state.owner.is(process) )
                candidates.add(state.path)
        }
        final List<DeletionResult> deletions = new ArrayList<>(deleteReadyArtifacts(candidates))

        final List<TaskProcessor> processCandidates = new ArrayList<>()
        processCandidates.add(process)
        processCandidates.addAll(graph.producersOf(process))
        for( TaskProcessor candidate : processCandidates ) {
            if( dependencyClosed.contains(candidate) || !terminatedProcesses.contains(candidate) )
                continue
            if( !terminatedProcesses.containsAll(graph.consumersOf(candidate)) )
                continue
            if( traceSink != null )
                traceSink.accept('DEPENDENCY_CLOSED', candidate.name)
            deletions.addAll(closeProcessDependency(candidate))
        }

        final Set<GcProcessGraph.OutputPort> portCandidates = new LinkedHashSet<>()
        portCandidates.addAll(graph.outputPortsOf(process))
        portCandidates.addAll(graph.inputPortsOf(process))
        for( GcProcessGraph.OutputPort port : portCandidates ) {
            if( outputPortsClosed.contains(port) || graph.isTerminal(port) )
                continue
            if( !terminatedProcesses.contains(port.producer) )
                continue
            if( !terminatedProcesses.containsAll(graph.consumersOf(port)) )
                continue
            deletions.addAll(closeOutputPort(port))
        }

        return finishDeletions(deletions)
    }

    @PackageScope
    synchronized List<DeletionResult> onDependencyClosed(TaskProcessor process) {
        return finishDeletions(closeProcessDependency(process))
    }

    @PackageScope
    synchronized List<DeletionResult> onOutputClosed(GcProcessGraph.OutputPort port) {
        return finishDeletions(closeOutputPort(port))
    }

    @PackageScope
    synchronized boolean isOutputPortClosed(GcProcessGraph.OutputPort port) {
        return port != null && outputPortsClosed.contains(port)
    }

    private List<DeletionResult> closeProcessDependency(TaskProcessor process) {
        if( process == null || !graph.contains(process) )
            return Collections.emptyList()
        if( !dependencyClosed.add(process) )
            return Collections.emptyList()

        final Set<Path> released = new LinkedHashSet<>(releaseProcessHoldsPaths(process))
        for( ArtifactState state : artifactStates.values() ) {
            if( state.processFallback && state.owner != null && state.owner.is(process) )
                released.add(state.path)
        }
        return deleteReadyArtifacts(released)
    }

    private List<DeletionResult> closeOutputPort(GcProcessGraph.OutputPort port) {
        if( port == null )
            return Collections.emptyList()
        if( !outputPortsClosed.add(port) )
            return Collections.emptyList()

        tracePortEvent('OUTPUT_PORT_CLOSED', port)

        final Set<Path> paths = artifactsByPort.get(port)
        if( paths == null || paths.isEmpty() )
            return Collections.emptyList()
        return deleteReadyArtifacts(new ArrayList<Path>(paths))
    }

    private void extendArtifactDemand(Path rawSource, Collection<GcProcessGraph.OutputPort> ports) {
        final Path source = normalize(rawSource, null)
        if( source == null || ports == null || ports.isEmpty() )
            return

        addArtifactDemands(stateFor(source), ports)
    }

    private void addArtifactDemands(ArtifactState state, Collection<GcProcessGraph.OutputPort> ports) {
        if( state == null || ports == null )
            return

        for( GcProcessGraph.OutputPort port : ports ) {
            if( port == null )
                continue
            if( graph.isOpaque(port) )
                state.unknownRetained = true
            state.completionGuards.addAll(graph.completionGuardsOf(port))
            final PortDemand existing = state.demands.get(port)
            if( existing != null ) {
                if( existing.kind == GcProcessGraph.PortRouteKind.DIRECT )
                    existing.ambiguous = true
                continue
            }

            final GcProcessGraph.PortRouteKind kind = demandKind(port)
            final PortDemand demand = new PortDemand(port, kind, graph.consumersOf(port))
            state.demands.put(port, demand)
            traceArtifactRoute(state.path, demand)

            Set<Path> paths = artifactsByPort.get(port)
            if( paths == null ) {
                paths = new LinkedHashSet<Path>()
                artifactsByPort.put(port, paths)
            }
            paths.add(state.path)

        }
        markAmbiguousExactRoutes(state)
    }

    private void traceArtifactRoute(Path path, PortDemand demand) {
        if( traceSink == null || path == null || demand == null )
            return

        final String detail = [
            path,
            demand.port,
            graph.routeKind(demand.port).name(),
            demand.kind.name(),
            processNames(demand.expectedConsumers),
            graph.requiresGlobalSeal(demand.port)
        ].join('\t')
        traceSink.accept('ARTIFACT_ROUTE', detail)
    }

    private void tracePortEvent(String event, GcProcessGraph.OutputPort port) {
        if( traceSink == null || event == null || port == null )
            return

        final String detail = [
            port,
            graph.routeKind(port).name(),
            processNames(graph.consumersOf(port)),
            graph.requiresGlobalSeal(port)
        ].join('\t')
        traceSink.accept(event, detail)
    }

    private static String processNames(Collection<TaskProcessor> processes) {
        if( processes == null || processes.isEmpty() )
            return ''

        final List<String> names = new ArrayList<>()
        for( TaskProcessor process : processes ) {
            if( process != null )
                names.add(process.name ?: '<unknown>')
        }
        Collections.sort(names)
        return names.join(',')
    }

    private static void markAmbiguousExactRoutes(ArtifactState state) {
        final Map<TaskProcessor,Integer> memberships = new IdentityHashMap<>()
        for( PortDemand demand : state.demands.values() ) {
            if( demand.kind == GcProcessGraph.PortRouteKind.TERMINAL )
                continue
            for( TaskProcessor consumer : demand.expectedConsumers )
                memberships.put(consumer, (memberships.get(consumer) ?: 0) + 1)
        }

        for( PortDemand demand : state.demands.values() ) {
            if( demand.kind != GcProcessGraph.PortRouteKind.DIRECT )
                continue
            for( TaskProcessor consumer : demand.expectedConsumers ) {
                if( (memberships.get(consumer) ?: 0) > 1 ) {
                    demand.ambiguous = true
                    break
                }
            }
        }
    }

    private void markConsumerReservationUnsafe(TaskProcessor consumer) {
        if( consumer != null )
            unsafeReservationConsumers.add(consumer)
    }

    private boolean hasUnsafeReservationConsumer(Collection<TaskProcessor> consumers) {
        if( consumers == null || consumers.isEmpty() )
            return false
        for( TaskProcessor consumer : consumers ) {
            if( unsafeReservationConsumers.contains(consumer) )
                return true
        }
        return false
    }

    private boolean consumerCanReuseInput(TaskProcessor consumer) {
        if( consumer == null )
            return true
        try {
            if( consumer.config instanceof ProcessConfigV1 ) {
                final ProcessConfigV1 config = (ProcessConfigV1)consumer.config
                final InputsList inputs = config.getInputs()
                return inputs != null && !inputs.ofType(EachInParam).isEmpty()
            }
            /* Typed inputs have no `each` expansion: every task receives its own
             * channel item. Value-channel reuse is classified by the port itself. */
            if( consumer.config instanceof ProcessConfigV2 )
                return false
            /* Unknown input models stay conservative. */
            return true
        }
        catch( Exception e ) {
            log.warn "nf-gc could not classify input reuse for process ${consumer.name}; exact artifact GC will fall back to output-port closure", e
            return true
        }
    }

    private boolean exactConsumersSafe(Collection<TaskProcessor> consumers) {
        if( consumers == null || consumers.isEmpty() )
            return false
        for( TaskProcessor consumer : consumers ) {
            if( unsafeReservationConsumers.contains(consumer) || consumerCanReuseInput(consumer) )
                return false
        }
        return true
    }

    private GcProcessGraph.PortRouteKind demandKind(GcProcessGraph.OutputPort port) {
        if( graph.isTerminal(port) )
            return GcProcessGraph.PortRouteKind.TERMINAL

        /* A value can legally be reused by future task instances. */
        if( CH.isValue(port.channel) || !exactConsumersSafe(graph.consumersOf(port)) )
            return GcProcessGraph.PortRouteKind.FALLBACK

        return graph.routeKind(port) == GcProcessGraph.PortRouteKind.DIRECT
            ? GcProcessGraph.PortRouteKind.DIRECT
            : GcProcessGraph.PortRouteKind.FALLBACK
    }

    private List<DeletionResult> completeTaskConsumer(TaskRun task, Set<Path> candidates) {
        final Path sessionWorkDir = sessionWorkDir()
        for( Path path : candidates ) {
            final ArtifactState existing = artifactStates.get(path)
            if( existing != null ) {
                existing.completedConsumers.add(task.processor)
            }
            else if( sessionWorkDir == null || path.startsWith(sessionWorkDir) ) {
                stateFor(path).completedConsumers.add(task.processor)
            }
        }

        releaseTaskHolds(task)
        final Set<Path> evaluationCandidates = new LinkedHashSet<>(candidates)
        for( Path path : candidates ) {
            Path ancestor = path.parent
            while( ancestor != null ) {
                if( artifactStates.containsKey(ancestor) )
                    evaluationCandidates.add(ancestor)
                ancestor = ancestor.parent
            }
        }
        return deleteReadyArtifacts(evaluationCandidates)
    }

    private boolean lifecycleReady(ArtifactState state) {
        if( !workflowOutputProvenanceTrusted )
            return false
        if( state == null || state.owner == null || !state.producerComplete || state.workflowOutput || state.unknownRetained )
            return false
        if( isHeld(state.path) )
            return false
        if( flowComplete )
            return !hasUnboundCompletionGuard(state)
        if( state.processFallback ) {
            if( state.fallbackRequiresGlobalSeal || !dependencyClosed.contains(state.owner) )
                return false
            if( state.demands.isEmpty() )
                return true
        }
        if( state.demands.isEmpty() )
            return false

        for( PortDemand demand : state.demands.values() ) {
            final boolean ready = gcMode == GcMode.PROCESS
                ? processDemandReady(demand)
                : artifactDemandReady(state, demand)
            if( !ready )
                return false
        }
        return true
    }

    /** Process mode keeps Path identity but advances it only at process boundaries. */
    private boolean processDemandReady(PortDemand demand) {
        if( graph.requiresGlobalSeal(demand.port) )
            return false

        switch( graph.routeKind(demand.port) ) {
        case GcProcessGraph.PortRouteKind.TERMINAL:
            return terminatedProcesses.contains(demand.port.producer)

        case GcProcessGraph.PortRouteKind.DIRECT:
            return outputPortsClosed.contains(demand.port)

        case GcProcessGraph.PortRouteKind.FALLBACK:
            /* An operator-backed route needs both its process boundary and the
             * observed operator closure. If either proof is unavailable, the
             * successful global flow seal remains the safe fallback. */
            if( !runtimeSealedPorts.contains(demand.port) )
                return false
            if( demand.expectedConsumers.isEmpty() )
                return terminatedProcesses.contains(demand.port.producer)
            return outputPortsClosed.contains(demand.port)

        default:
            return false
        }
    }

    private boolean artifactDemandReady(ArtifactState state, PortDemand demand) {
        /* Topic-backed or declaration-opaque ports can carry legal demand outside
         * both the process DAG and the observed operator closure. Nextflow exposes
         * no topic-specific completion event here, so only FLOW_COMPLETE seals them. */
        if( graph.requiresGlobalSeal(demand.port) )
            return false

        switch( demand.kind ) {
        case GcProcessGraph.PortRouteKind.TERMINAL:
            return true

        case GcProcessGraph.PortRouteKind.DIRECT:
            if( !demand.ambiguous
                    && !hasUnsafeReservationConsumer(demand.expectedConsumers)
                    && state.completedConsumers.containsAll(demand.expectedConsumers) )
                return true
            return outputPortsClosed.contains(demand.port)

        case GcProcessGraph.PortRouteKind.FALLBACK:
            if( graph.routeKind(demand.port) == GcProcessGraph.PortRouteKind.DIRECT )
                return outputPortsClosed.contains(demand.port)

            if( !runtimeSealedPorts.contains(demand.port) )
                return false
            if( demand.expectedConsumers.isEmpty() )
                return true

            return (!hasUnsafeReservationConsumer(demand.expectedConsumers)
                    && hasConcreteRuntimeConsumer(state, demand))
                || outputPortsClosed.contains(demand.port)
        }
        return outputPortsClosed.contains(demand.port)
    }

    private List<DeletionResult> deleteReadyArtifacts(Collection<Path> rawCandidates) {
        if( rawCandidates == null || rawCandidates.isEmpty() )
            return Collections.emptyList()

        final Set<Path> unique = new LinkedHashSet<>()
        for( Path raw : rawCandidates ) {
            final Path path = normalize(raw, null)
            if( path != null )
                unique.add(path)
        }

        final List<Path> ordered = new ArrayList<>(unique)
        Collections.sort(ordered, new Comparator<Path>() {
            @Override
            int compare(Path left, Path right) {
                return Integer.compare(right.nameCount, left.nameCount)
            }
        })

        final List<DeletionResult> results = new ArrayList<>()
        for( Path path : ordered ) {
            final ArtifactState state = artifactStates.get(path)
            if( !lifecycleReady(state) || hasTrackedDescendant(path) )
                continue

            final DeletionResult result = deleteArtifact(state)
            results.add(result)
            if( result.status == DeleteStatus.FAILED )
                state.unknownRetained = true
            else
                removeArtifactState(state)
        }
        return results
    }

    private static boolean hasConcreteRuntimeConsumer(ArtifactState state, PortDemand demand) {
        for( TaskProcessor consumer : demand.expectedConsumers ) {
            if( state.completedConsumers.contains(consumer) )
                return true
        }
        return false
    }

    private boolean hasTrackedDescendant(Path parent) {
        if( Files.isRegularFile(parent, LinkOption.NOFOLLOW_LINKS) )
            return false
        for( ArtifactState other : artifactStates.values() ) {
            if( other.path.equals(parent) || !other.path.startsWith(parent) )
                continue
            if( other.owner == null && !other.unknownRetained && !other.workflowOutput
                    && other.demands.isEmpty()
                    && (flowComplete ? !hasUnboundCompletionGuard(other) : other.completionGuards.isEmpty()) )
                continue
            return true
        }
        if( hasDescendantPath(taskHoldsByArtifact.keySet(), parent)
                || hasDescendantPath(processHoldsByArtifact.keySet(), parent)
                || (!flowComplete && hasDescendantPath(globalHeldArtifacts, parent))
                || hasDescendantPath(deferredPublicationBackings.values(), parent) )
            return true
        return false
    }

    private static boolean hasDescendantPath(Collection<Path> paths, Path parent) {
        for( Path other : paths ) {
            if( other != null && !other.equals(parent) && other.startsWith(parent) )
                return true
        }
        return false
    }

    private void removeArtifactState(ArtifactState state) {
        artifactStates.remove(state.path)

        for( GcProcessGraph.OutputPort port : state.demands.keySet() ) {
            final Set<Path> paths = artifactsByPort.get(port)
            if( paths == null )
                continue
            paths.remove(state.path)
            if( paths.isEmpty() )
                artifactsByPort.remove(port)
        }
    }

    private static boolean intersects(Collection<GcProcessGraph.OutputPort> left, Collection<GcProcessGraph.OutputPort> right) {
        if( left == null || right == null || left.isEmpty() || right.isEmpty() )
            return false
        for( GcProcessGraph.OutputPort port : left ) {
            if( right.contains(port) )
                return true
        }
        return false
    }

    private ArtifactState stateFor(Path rawPath) {
        final Path path = normalize(rawPath, null)
        if( path == null )
            throw new IllegalArgumentException('Artifact path must not be null')
        ArtifactState state = artifactStates.get(path)
        if( state == null ) {
            state = new ArtifactState(path)
            artifactStates.put(path, state)
        }
        return state
    }

    private PublicationProtection publicationProtection(TaskRun task, Collection<Path> artifacts) {
        final PublicationProtection protection = new PublicationProtection()
        if( artifacts == null || artifacts.isEmpty() )
            return protection

        final List<PublishDir> directives
        try {
            directives = task.config != null ? task.config.getPublishDir() : null
        }
        catch( Throwable e ) {
            log.warn "nf-gc could not resolve publishDir for task ${task.name}; keeping outputs", e
            protection.retained.addAll(artifacts)
            return protection
        }

        if( directives == null || directives.isEmpty() )
            return protection

        final Path sourceDir = normalize(task.targetDir, null)
        if( sourceDir == null ) {
            protection.retained.addAll(artifacts)
            return protection
        }

        try {
            for( PublishDir directive : directives ) {
                if( directive == null ) {
                    protection.retained.addAll(artifacts)
                    continue
                }
                /* Nextflow PublishDir.apply returns immediately when disabled;
                 * disabled publication is exact negative evidence, not a reason
                 * to retain outputs. */
                if( !directive.isEnabled() )
                    continue

                final String pattern = directive.getPattern()
                final PathMatcher matcher = pattern != null && !pattern.isEmpty()
                    ? FileHelper.getPathMatcherFor('glob:' + pattern, sourceDir.getFileSystem())
                    : null
                final boolean hasSaveAs = directive.getSaveAs() != null
                final boolean publicationObservedInline = hasSaveAs && publishesInline(directive, sourceDir)

                for( Path artifact : artifacts ) {
                    final Path relative = sourceDir.relativize(artifact)
                    if( matcher != null && !matcher.matches(relative) )
                        continue

                    if( !hasSaveAs ) {
                        protection.retained.add(artifact)
                        continue
                    }

                    if( publishedSources.contains(artifact) ) {
                        protection.retained.add(artifact)
                        continue
                    }

                    if( !publicationObservedInline ) {
                        /* Without failOnError, a publish failure can leave no
                         * FilePublishEvent while the workflow still succeeds.
                         * In that configuration absence of an event is not exact
                         * negative evidence, so keep the artifact conservatively. */
                        if( directive.isFailOnError() )
                            protection.deferred.add(artifact)
                        else
                            protection.retained.add(artifact)
                    }
                }
            }
        }
        catch( Throwable e ) {
            log.warn "nf-gc could not classify publishDir artifacts for task ${task.name}; keeping outputs", e
            protection.retained.clear()
            protection.retained.addAll(artifacts)
            protection.deferred.clear()
        }
        finally {
            /* Inline publication evidence is only needed while this task is
             * classified. Async events arriving afterwards are matched against
             * deferredPublicationBackings by onFilePublish. */
            publishedSources.removeAll(artifacts)
        }

        protection.deferred.removeAll(protection.retained)
        return protection
    }

    private static boolean publishesInline(PublishDir directive, Path sourceDir) {
        final PublishDir.Mode mode = directive.getMode()
        if( mode != PublishDir.Mode.LINK && mode != PublishDir.Mode.SYMLINK && mode != PublishDir.Mode.RELLINK )
            return false
        final Path targetPath = directive.getPath()
        if( targetPath == null || sourceDir == null )
            return false
        final String targetStr = targetPath.toString()
        return sourceDir.getFileSystem() == targetPath.getFileSystem()
            && targetPath.getFileSystem() == FileSystems.getDefault()
            && targetStr != '/fusion/s3'
            && !targetStr.startsWith('/fusion/s3/')
    }

    private void deferPublication(Path rawDeclaration, Path rawBacking) {
        final Path declaration = normalize(rawDeclaration, null)
        final Path backing = normalize(rawBacking, null)
        if( declaration == null || backing == null )
            return
        deferredPublicationBackings.put(declaration, backing)
    }

    private void retainArtifactConservatively(Path rawPath) {
        final Path path = normalize(rawPath, null)
        if( path != null )
            stateFor(path).unknownRetained = true
    }

    private void retainWorkflowArtifact(Path rawPath) {
        final Path path = normalize(rawPath, null)
        if( path != null )
            stateFor(path).workflowOutput = true
    }

    private boolean successfulFlowCompletion() {
        try {
            return session != null && session.isSuccess()
        }
        catch( Exception e ) {
            log.warn 'nf-gc could not confirm successful flow completion; deferred artifacts will be kept', e
            return false
        }
    }

    /**
     * Resolve task output Paths to the top-level process output channels that
     * carry them. A null result means the mapping is not exact for this task.
     */
    private Map<Path, Set<GcProcessGraph.OutputPort>> outputPortsByPath(TaskRun task, Path workDir, Collection<Path> inputSources) {
        if( task.processor.config instanceof ProcessConfigV2 )
            return typedOutputPortsByPath(task, (ProcessConfigV2)task.processor.config, workDir, inputSources)
        if( task.processor.config instanceof ProcessConfigV1 && !task.hasTypedInputsOutputs() )
            return legacyOutputPortsByPath(task, (ProcessConfigV1)task.processor.config, workDir, inputSources)
        return null
    }

    private Map<Path, Set<GcProcessGraph.OutputPort>> legacyOutputPortsByPath(
        TaskRun task,
        ProcessConfigV1 config,
        Path workDir,
        Collection<Path> inputSources
    ) {
        final Map<FileOutParam, GcProcessGraph.OutputPort> portsByParam = new IdentityHashMap<>()
        final Map<OutParam, GcProcessGraph.OutputPort> valuePortsByParam = new IdentityHashMap<>()

        for( OutParam output : config.getOutputs() ) {
            final Object channel = output.getOutChannel()
            if( channel == null )
                continue

            final GcProcessGraph.OutputPort port = graph.outputPort(task.processor, channel)
            if( port == null )
                return null

            if( output instanceof FileOutParam ) {
                portsByParam.put((FileOutParam)output, port)
            }
            else if( output instanceof TupleOutParam ) {
                final TupleOutParam tuple = (TupleOutParam)output
                for( Object inner : tuple.inner ) {
                    if( inner instanceof FileOutParam )
                        portsByParam.put((FileOutParam)inner, port)
                    else if( inner instanceof OutParam )
                        valuePortsByParam.put((OutParam)inner, port)
                }
            }
            else {
                valuePortsByParam.put(output, port)
            }
        }

        final Map resolved = task.getOutputsByType(FileOutParam)
        final Map<Path, Set<GcProcessGraph.OutputPort>> result = new LinkedHashMap<>()
        for( Object rawEntry : resolved.entrySet() ) {
            final Map.Entry entry = (Map.Entry)rawEntry
            final FileOutParam param = (FileOutParam)entry.key
            final GcProcessGraph.OutputPort port = portsByParam.get(param)
            if( port == null )
                return null

            final List<Path> values = new ArrayList<>()
            appendOutputPaths(entry.value, values)
            for( Path raw : values ) {
                final Path path = normalize(raw, workDir)
                if( path != null )
                    portsFor(result, path).add(port)
            }
        }

        if( !valuePortsByParam.isEmpty() ) {
            final Set<Path> realizedFileOutputs = new LinkedHashSet<>(result.keySet())
            final Map<OutParam,Object> allOutputs = task.getOutputs()
            for( Map.Entry<OutParam,Object> entry : (allOutputs ?: Collections.<OutParam,Object>emptyMap()).entrySet() ) {
                final GcProcessGraph.OutputPort port = valuePortsByParam.get(entry.key)
                if( port == null )
                    continue

                final List<Path> values = new ArrayList<>()
                final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<Object,Boolean>())
                appendInputPaths(entry.value, values, seen)
                for( Path candidate : values ) {
                    final boolean inWorkDir = workDir != null && candidate.startsWith(workDir)
                    if( inWorkDir || matchesAnyInputTree(candidate, inputSources) )
                        portsFor(result, candidate).add(port)
                    for( Path owned : realizedFileOutputs ) {
                        if( physicalTreesOverlap(candidate, owned) )
                            portsFor(result, owned).add(port)
                    }
                }
            }
        }
        return result
    }

    private static boolean matchesAnyInputTree(Path candidate, Collection<Path> inputSources) {
        for( Path source : inputSources ) {
            if( pathTreesOverlap(candidate, source) )
                return true
        }
        return false
    }

    /**
     * Typed outputs are resolved values that may nest Paths in collections, maps
     * and records, including staged inputs re-emitted as their upstream Paths.
     * Topic values bind straight to their topic channel without entering task
     * outputs, and any realized output or input Path can be emitted through a
     * topic, so every such Path of a topic-declaring process also carries all of
     * its topic ports. A realized Path reached by no port, or a value whose Paths
     * cannot be enumerated, leaves the mapping inexact.
     */
    private Map<Path, Set<GcProcessGraph.OutputPort>> typedOutputPortsByPath(
        TaskRun task,
        ProcessConfigV2 config,
        Path workDir,
        Collection<Path> inputSources
    ) {
        final ProcessOutputsDef outputs = config.getOutputs()
        if( outputs == null )
            return null

        final Map<OutParam,Object> values = task.getOutputs()
        final Map<Path, Set<GcProcessGraph.OutputPort>> result = new LinkedHashMap<>()
        for( ProcessOutput output : outputs.getParams() ) {
            final GcProcessGraph.OutputPort port = graph.outputPort(task.processor, output.getOutChannel())
            if( port == null || values == null || !values.containsKey(output) )
                return null

            final List<Path> paths = new ArrayList<>()
            final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<Object,Boolean>())
            if( !appendTypedOutputPaths(values.get(output), paths, seen) )
                return null
            for( Path raw : paths ) {
                final Path path = normalize(raw, workDir)
                if( path != null )
                    portsFor(result, path).add(port)
            }
        }

        final List<GcProcessGraph.OutputPort> topicPorts = new ArrayList<>()
        for( ProcessTopic topic : outputs.getTopics() ) {
            final GcProcessGraph.OutputPort port = graph.outputPort(task.processor, topic.getChannel())
            if( port == null )
                return null
            topicPorts.add(port)
        }

        for( Path artifact : realizedOutputPaths(task.outputFiles, workDir) ) {
            if( topicPorts.isEmpty() && !result.containsKey(artifact) )
                return null
            portsFor(result, artifact).addAll(topicPorts)
        }
        if( !topicPorts.isEmpty() ) {
            for( Path source : inputSources )
                portsFor(result, source).addAll(topicPorts)
        }
        return result
    }

    private static Set<GcProcessGraph.OutputPort> portsFor(Map<Path, Set<GcProcessGraph.OutputPort>> portsByPath, Path path) {
        Set<GcProcessGraph.OutputPort> ports = portsByPath.get(path)
        if( ports == null ) {
            ports = new LinkedHashSet<GcProcessGraph.OutputPort>()
            portsByPath.put(path, ports)
        }
        return ports
    }

    /** Return false when a value may hold Paths that cannot be enumerated. */
    private static boolean appendTypedOutputPaths(Object value, Collection<Path> result, Set<Object> seen) {
        if( value == null || value instanceof CharSequence || value instanceof Number
                || value instanceof Boolean || value instanceof Character || value instanceof Enum )
            return true
        if( value instanceof Path ) {
            result.add((Path)value)
            return true
        }
        if( value instanceof Map ) {
            if( !seen.add(value) )
                return true
            for( Object rawEntry : ((Map)value).entrySet() ) {
                final Map.Entry entry = (Map.Entry)rawEntry
                if( !appendTypedOutputPaths(entry.key, result, seen) || !appendTypedOutputPaths(entry.value, result, seen) )
                    return false
            }
            return true
        }
        if( value instanceof Collection ) {
            if( !seen.add(value) )
                return true
            for( Object item : (Collection)value ) {
                if( !appendTypedOutputPaths(item, result, seen) )
                    return false
            }
            return true
        }
        return false
    }

    private static Set<Path> realizedOutputPaths(Collection<Path> outputs, Path workDir) {
        final Set<Path> result = new LinkedHashSet<>()
        if( outputs == null || workDir == null )
            return result

        for( Path raw : outputs ) {
            final Path artifact = normalize(raw, workDir)
            if( artifact == null || artifact == workDir || !artifact.startsWith(workDir) )
                continue
            result.add(artifact)
        }
        return result
    }

    /**
     * Return realized outputs that cannot be treated as independent deletion
     * units using Path identity alone. This deliberately stays filesystem-local:
     * lexical ancestor/descendant outputs, outputs reached through a symlink
     * ancestor, and declared outputs backing another declared symlink are kept
     * conservatively rather than introducing a hierarchy/alias graph.
     */
    private static Set<Path> nonIndependentOutputPaths(
        Collection<Path> paths,
        Path workDir,
        Map<Path, DirectorySymlinkScan> directoryScans
    ) {
        if( paths == null || paths.isEmpty() )
            return Collections.emptySet()

        final List<Path> values = new ArrayList<>(paths)
        final Set<Path> result = new LinkedHashSet<>()

        for( int i=0; i<values.size(); i++ ) {
            final Path left = values.get(i)
            if( hasSymlinkAncestor(left, workDir) )
                result.add(left)

            for( int j=i+1; j<values.size(); j++ ) {
                final Path right = values.get(j)
                if( pathTreesOverlap(left, right) ) {
                    result.add(left)
                    result.add(right)
                }
            }
        }

        for( Path link : values ) {
            if( !Files.isSymbolicLink(link) && !hasSymlinkAncestor(link, workDir) )
                continue

            final Path target = symbolicLinkTarget(link)
            if( target == null ) {
                /* The alias relationship is unknowable; keep this task's
                 * realized outputs rather than guessing which one backs it. */
                result.addAll(values)
                continue
            }

            for( Path other : values ) {
                if( other.equals(link) )
                    continue
                if( physicalTreesOverlap(target, other, true) ) {
                    result.add(link)
                    result.add(other)
                }
            }
        }

        if( directoryScans != null && !directoryScans.isEmpty() && values.size() > 1 ) {
            for( Map.Entry<Path, DirectorySymlinkScan> entry : directoryScans.entrySet() ) {
                final Path dir = entry.key
                final DirectorySymlinkScan scan = entry.value
                if( scan.uncertain ) {
                    result.addAll(values)
                    continue
                }
                for( Path target : scan.targets ) {
                    for( Path other : values ) {
                        if( other.equals(dir) )
                            continue
                        if( physicalTreesOverlap(target, other, true) ) {
                            result.add(dir)
                            result.add(other)
                        }
                    }
                }
            }
        }
        return result
    }

    private static boolean pathTreesOverlap(Path left, Path right) {
        if( left == null || right == null )
            return false
        return left.equals(right) || left.startsWith(right) || right.startsWith(left)
    }

    private boolean retainSymlinkBackingArtifacts(
        Collection<Path> outputs,
        Path workDir,
        Collection<Path> inputSources,
        Map<Path,Path> stagedInputs,
        Map<Path, DirectorySymlinkScan> directoryScans
    ) {
        final Set<Path> targets = new LinkedHashSet<>(symlinkBackedTargets(outputs, workDir))
        boolean uncertainDirectory = false
        if( directoryScans != null && !directoryScans.isEmpty() && outputs != null ) {
            for( Path artifact : outputs ) {
                final DirectorySymlinkScan scan = directoryScans.get(artifact)
                if( scan == null )
                    continue
                if( scan.uncertain )
                    uncertainDirectory = true
                for( Path target : scan.targets ) {
                    targets.add(target)
                    final StagedInputMatch stagedMatch = stagedInputMatch(target, stagedInputs)
                    if( stagedMatch != null )
                        targets.add(stagedMatch.source)
                }
            }
        }

        boolean retained = false
        if( uncertainDirectory && inputSources != null ) {
            for( Path source : inputSources ) {
                retainArtifactConservatively(source)
                retained = true
            }
        }
        if( targets.isEmpty() )
            return retained

        for( ArtifactState state : new ArrayList<ArtifactState>(artifactStates.values()) ) {
            if( state.owner == null || !overlapsAnyPhysicalTree(state.path, targets) )
                continue
            retainArtifactConservatively(state.path)
            retained = true
        }
        if( inputSources != null ) {
            for( Path source : inputSources ) {
                if( !overlapsAnyPhysicalTree(source, targets) )
                    continue
                retainArtifactConservatively(source)
                retained = true
            }
        }
        return retained
    }

    private static Map<Path, DirectorySymlinkScan> scanRealDirectoryOutputs(Collection<Path> paths, Path workDir) {
        if( paths == null || paths.isEmpty() )
            return Collections.emptyMap()

        Map<Path, DirectorySymlinkScan> result = null
        for( Path path : paths ) {
            if( path == null )
                continue
            DirectorySymlinkScan scan = null
            if( Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) ) {
                scan = followLocalDirectories(scanDirectorySymlinks(path), workDir)
            }
            else if( Files.isSymbolicLink(path) ) {
                final Path target = symbolicLinkTarget(path)
                final Set<Path> targets = target != null
                    ? new LinkedHashSet<Path>(Collections.singletonList(target))
                    : Collections.<Path>emptySet()
                final DirectorySymlinkScan initial = new DirectorySymlinkScan(
                    targets,
                    target == null,
                    Collections.<Object, Long>emptyMap(),
                    0L
                )
                scan = followLocalDirectories(initial, workDir)
            }
            else {
                continue
            }
            if( result == null )
                result = new LinkedHashMap<>()
            result.put(path, scan)
        }
        return result == null ? Collections.<Path, DirectorySymlinkScan>emptyMap() : result
    }

    private static DirectorySymlinkScan followLocalDirectories(DirectorySymlinkScan scan, Path workDir) {
        if( scan == null || workDir == null || scan.targets.isEmpty() )
            return scan

        Path workDirReal = workDir
        try {
            workDirReal = workDir.toRealPath()
        }
        catch( Exception ignored ) {
        }

        final Set<Path> allTargets = new LinkedHashSet<>(scan.targets)
        boolean uncertain = scan.uncertain
        final Deque<Path> queue = new ArrayDeque<>(scan.targets)

        while( !queue.isEmpty() ) {
            final Path candidate = queue.poll()
            if( candidate == null || (!candidate.startsWith(workDir) && !candidate.startsWith(workDirReal)) )
                continue

            if( Files.isDirectory(candidate) ) {
                final DirectorySymlinkScan child = scanDirectorySymlinks(candidate)
                if( child.uncertain )
                    uncertain = true
                for( Path nested : child.targets ) {
                    if( allTargets.add(nested) )
                        queue.add(nested)
                }
            }
            else if( !Files.exists(candidate, LinkOption.NOFOLLOW_LINKS) && !Files.notExists(candidate, LinkOption.NOFOLLOW_LINKS) ) {
                uncertain = true
            }
        }
        return new DirectorySymlinkScan(allTargets, uncertain, scan.fileSizes, scan.unkeyedBytes)
    }

    private static DirectorySymlinkScan scanDirectorySymlinks(Path root) {
        final Set<Path> targets = new LinkedHashSet<>()
        final Map<Object, Long> fileSizes = new LinkedHashMap<>()
        final boolean[] uncertain = new boolean[1]
        final long[] unkeyedBytes = new long[1]
        try {
            Files.walkFileTree(
                root,
                new SimpleFileVisitor<Path>() {
                    @Override
                    FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                        if( attrs != null && attrs.isSymbolicLink() ) {
                            if( !collectSymlinkChain(file, targets) )
                                uncertain[0] = true
                        }
                        else if( attrs != null && attrs.isRegularFile() ) {
                            final Object key = attrs.fileKey()
                            if( key == null )
                                unkeyedBytes[0] += attrs.size()
                            else
                                fileSizes.putIfAbsent(key, attrs.size())
                        }
                        return FileVisitResult.CONTINUE
                    }

                    @Override
                    FileVisitResult visitFileFailed(Path file, IOException exc) {
                        uncertain[0] = true
                        return FileVisitResult.CONTINUE
                    }

                    @Override
                    FileVisitResult postVisitDirectory(Path dir, IOException exc) {
                        if( exc != null )
                            uncertain[0] = true
                        return FileVisitResult.CONTINUE
                    }
                }
            )
        }
        catch( Exception ignored ) {
            uncertain[0] = true
        }
        return new DirectorySymlinkScan(targets, uncertain[0], fileSizes, unkeyedBytes[0])
    }

    private static final class DirectorySymlinkScan {
        final Set<Path> targets
        final boolean uncertain
        final Map<Object, Long> fileSizes
        final long unkeyedBytes

        DirectorySymlinkScan(Set<Path> targets, boolean uncertain, Map<Object, Long> fileSizes, long unkeyedBytes) {
            this.targets = targets
            this.uncertain = uncertain
            this.fileSizes = fileSizes
            this.unkeyedBytes = unkeyedBytes
        }
    }

    private static Set<Path> symlinkBackedTargets(Collection<Path> outputs, Path workDir) {
        if( outputs == null || outputs.isEmpty() || workDir == null )
            return Collections.emptySet()

        final Set<Path> result = new LinkedHashSet<>()
        for( Path artifact : outputs ) {
            if( artifact == null )
                continue
            if( !Files.isSymbolicLink(artifact) && !hasSymlinkAncestor(artifact, workDir) )
                continue

            try {
                result.add(artifact.toRealPath())
            }
            catch( Exception ignored ) {
                final Path target = symlinkBackedTarget(artifact, workDir)
                if( target != null )
                    result.add(target)
            }
        }
        return result
    }

    private static Path symlinkBackedTarget(Path artifact, Path workDir) {
        if( Files.isSymbolicLink(artifact) )
            return symbolicLinkTarget(artifact)

        final Path symlinkAncestor = firstSymlinkAncestor(artifact, workDir)
        if( symlinkAncestor == null )
            return null
        final Path target = symbolicLinkTarget(symlinkAncestor)
        return target != null ? target.resolve(symlinkAncestor.relativize(artifact)).normalize() : null
    }

    private static boolean overlapsAnyPhysicalTree(Path source, Collection<Path> targets) {
        for( Path target : targets ) {
            if( physicalTreesOverlap(source, target) )
                return true
        }
        return false
    }

    private static boolean physicalTreesOverlap(Path left, Path right, boolean onError=false) {
        if( pathTreesOverlap(left, right) )
            return true
        try {
            return pathTreesOverlap(left.toRealPath(), right.toRealPath())
        }
        catch( Exception ignored ) {
            return onError
        }
    }

    private static boolean hasSymlinkAncestor(Path artifact, Path workDir) {
        if( artifact == null || workDir == null )
            return true
        return firstSymlinkAncestor(artifact, workDir) != null
    }

    private static Path firstSymlinkAncestor(Path artifact, Path workDir) {
        final Path root = normalize(workDir, null)
        Path current = artifact.parent
        while( current != null && current.startsWith(root) && !current.equals(root) ) {
            if( Files.isSymbolicLink(current) )
                return current
            current = current.parent
        }
        return null
    }

    private static boolean collectSymlinkChain(Path link, Set<Path> targets) {
        final Set<Path> seen = new LinkedHashSet<>()
        Path step = link
        for( int hops = 0; hops < 32 && Files.isSymbolicLink(step); hops++ ) {
            if( !seen.add(step) )
                break
            try {
                step = normalize(Files.readSymbolicLink(step), step.parent)
            }
            catch( Exception ignored ) {
                return false
            }
            if( step == null )
                return false
            targets.add(step)
        }
        final Path target = symbolicLinkTarget(link)
        if( target == null )
            return false
        targets.add(target)
        return true
    }

    private static Path symbolicLinkTarget(Path link) {
        try {
            return link.toRealPath()
        }
        catch( Exception ignored ) {
            try {
                final Path raw = Files.readSymbolicLink(link)
                return normalize(raw, link.parent)
            }
            catch( Exception unresolved ) {
                return null
            }
        }
    }

    private static StagedInputMatch stagedInputMatch(Path artifact, Map<Path,Path> stagedInputs) {
        if( artifact == null || stagedInputs == null || stagedInputs.isEmpty() )
            return null

        final Path exact = stagedInputs.get(artifact)
        if( exact != null )
            return new StagedInputMatch(exact, true)

        Path bestStaged = null
        Path bestSource = null
        for( Map.Entry<Path,Path> entry : stagedInputs.entrySet() ) {
            final Path staged = entry.key
            if( staged == null || !artifact.startsWith(staged) || artifact.equals(staged) )
                continue
            if( bestStaged == null || staged.nameCount > bestStaged.nameCount ) {
                bestStaged = staged
                bestSource = entry.value
            }
        }
        return bestSource != null ? new StagedInputMatch(bestSource, false) : null
    }

    private static Set<Path> outputPaths(TaskRun task) {
        final Set<Path> result = new LinkedHashSet<>()

        if( task.hasTypedInputsOutputs() ) {
            if( task.outputFiles != null )
                result.addAll(task.outputFiles)
            return result
        }

        final Map outputs = task.getOutputsByType(FileOutParam)
        final List<Path> values = new ArrayList<>()
        for( Object value : outputs.values() )
            appendOutputPaths(value, values)
        result.addAll(values)
        return result
    }

    private static void appendOutputPaths(Object value, Collection<Path> result) {
        if( value instanceof Path ) {
            result.add((Path)value)
        }
        else if( value instanceof Collection ) {
            for( Object item : (Collection)value ) {
                if( item instanceof Path )
                    result.add((Path)item)
                else if( item != null )
                    throw new IllegalArgumentException("Unknown output file object [${item.class.name}]: ${item}")
            }
        }
        else if( value != null ) {
            throw new IllegalArgumentException("Unknown output file object [${value.class.name}]: ${value}")
        }
    }

    /**
     * Concrete Paths already resolved by Nextflow for this task. File inputs use
     * inputFilesMap values, which are the source paths, so pending reservation
     * does not depend on the task work directory. Paths carried as ordinary
     * values are preserved in TaskRun.inputs and are reserved directly.
     */
    private static Set<Path> taskReservationSources(TaskRun task) {
        final Set<Path> result = new LinkedHashSet<Path>()
        final Map<String,Path> fileInputs = task.inputFilesMap
        if( fileInputs != null ) {
            for( Path raw : fileInputs.values() ) {
                final Path path = normalize(raw, null)
                if( path != null )
                    result.add(path)
            }
        }

        final Map inputs = task.inputs
        if( inputs == null || inputs.isEmpty() )
            return result

        final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<Object,Boolean>())
        for( Object value : inputs.values() )
            appendInputPaths(value, result, seen)
        return result
    }

    private static void appendInputPaths(Object value, Collection<Path> result, Set<Object> seen) {
        if( value == null )
            return
        if( value instanceof Path ) {
            final Path path = normalize((Path)value, null)
            if( path != null )
                result.add(path)
            return
        }
        if( value instanceof File ) {
            final Path path = normalize(((File)value).toPath(), null)
            if( path != null )
                result.add(path)
            return
        }
        if( value instanceof Map ) {
            if( !seen.add(value) )
                return
            for( Object rawEntry : ((Map)value).entrySet() ) {
                final Map.Entry entry = (Map.Entry)rawEntry
                appendInputPaths(entry.key, result, seen)
                appendInputPaths(entry.value, result, seen)
            }
            return
        }
        if( value instanceof Collection ) {
            if( !seen.add(value) )
                return
            for( Object item : (Collection)value )
                appendInputPaths(item, result, seen)
            return
        }
        if( value.class.isArray() && !value.class.componentType.isPrimitive() ) {
            if( !seen.add(value) )
                return
            for( Object item : (Object[])value )
                appendInputPaths(item, result, seen)
        }
    }

    private static Map<Path,Path> stagedInputSources(TaskRun task, Path workDir) {
        final Map<Path,Path> result = new LinkedHashMap<>()
        final Map<String,Path> inputs = task.inputFilesMap
        if( inputs == null )
            return result

        for( Map.Entry<String,Path> entry : inputs.entrySet() ) {
            final String stagedName = entry.key
            if( stagedName == null )
                continue

            final Path staged = workDir.resolve(stagedName).toAbsolutePath().normalize()
            final Path source = normalize(entry.value, null)
            if( source != null )
                result.put(staged, source)
        }
        return result
    }

    private boolean addTaskHold(Path rawSource, TaskRun holder) {
        final Path source = normalize(rawSource, null)
        if( source == null || holder == null )
            return false

        Set<TaskRun> holders = taskHoldsByArtifact.get(source)
        if( holders == null ) {
            holders = newIdentityTaskSet()
            taskHoldsByArtifact.put(source, holders)
        }

        Set<Path> paths = heldArtifactsByTask.get(holder)
        if( paths == null ) {
            paths = new LinkedHashSet<Path>()
            heldArtifactsByTask.put(holder, paths)
        }
        paths.add(source)
        return holders.add(holder)
    }

    /** Hold one concrete Path at a conservative process/global boundary. */
    private boolean addCoarseLifecycleHold(Path rawSource, TaskProcessor holder) {
        final Path source = normalize(rawSource, null)
        if( source == null || holder == null )
            return false

        if( processHasOpaquePort(holder) ) {
            retainArtifactConservatively(source)
            return false
        }
        addProcessCompletionGuards(source, holder)
        if( processMayRequireGlobalSeal(holder) ) {
            if( flowComplete )
                return false
            return globalHeldArtifacts.add(source)
        }
        return addProcessHold(source, holder)
    }

    private boolean addProcessHold(Path rawSource, TaskProcessor holder) {
        final Path source = normalize(rawSource, null)
        if( source == null || holder == null || dependencyClosed.contains(holder) )
            return false

        Set<TaskProcessor> holders = processHoldsByArtifact.get(source)
        if( holders == null ) {
            holders = newIdentityProcessSet()
            processHoldsByArtifact.put(source, holders)
        }

        Set<Path> paths = heldArtifactsByProcess.get(holder)
        if( paths == null ) {
            paths = new LinkedHashSet<Path>()
            heldArtifactsByProcess.put(holder, paths)
        }
        paths.add(source)
        return holders.add(holder)
    }

    private List<Path> promoteAllTaskHolds(TaskRun task, TaskProcessor process) {
        final Set<Path> paths = heldArtifactsByTask.get(task)
        if( paths == null || paths.isEmpty() )
            return Collections.emptyList()

        final List<Path> promoted = new ArrayList<>()
        for( Path path : paths ) {
            if( addCoarseLifecycleHold(path, process) )
                promoted.add(path)
        }
        releaseTaskHolds(task)
        return promoted
    }

    private void releaseTaskHolds(TaskRun holder) {
        final Set<Path> paths = heldArtifactsByTask.remove(holder)
        if( paths == null || paths.isEmpty() )
            return

        for( Path path : paths ) {
            final Set<TaskRun> holders = taskHoldsByArtifact.get(path)
            if( holders != null ) {
                holders.remove(holder)
                if( holders.isEmpty() )
                    taskHoldsByArtifact.remove(path)
            }
        }
    }

    private Set<Path> releaseProcessHoldsPaths(TaskProcessor holder) {
        final Set<Path> paths = heldArtifactsByProcess.remove(holder)
        if( paths == null || paths.isEmpty() )
            return Collections.emptySet()

        final Set<Path> released = new LinkedHashSet<>(paths)
        for( Path path : paths ) {
            final Set<TaskProcessor> holders = processHoldsByArtifact.get(path)
            if( holders != null ) {
                holders.remove(holder)
                if( holders.isEmpty() )
                    processHoldsByArtifact.remove(path)
            }
        }
        return released
    }

    private boolean isHeld(Path path) {
        for( Path backing : deferredPublicationBackings.values() ) {
            if( backing != null && path.startsWith(backing) )
                return true
        }
        final Path sessionWorkDir = sessionWorkDir()
        Path held = path
        while( held != null && !held.equals(sessionWorkDir) ) {
            if( !flowComplete && globalHeldArtifacts.contains(held) )
                return true
            if( taskHoldsByArtifact.containsKey(held) || processHoldsByArtifact.containsKey(held) )
                return true
            if( !held.equals(path) ) {
                final ArtifactState ancestor = artifactStates.get(held)
                if( ancestor != null && (ancestor.unknownRetained || ancestor.workflowOutput
                        || (flowComplete ? hasUnboundCompletionGuard(ancestor)
                            : (!ancestor.demands.isEmpty() || !ancestor.completionGuards.isEmpty()))) )
                    return true
            }
            held = held.parent
        }
        return false
    }

    private static DeletionResult deleteArtifact(ArtifactState state) {
        final Path path = state.path
        final long[] deletedBytes = new long[1]
        try {
            if( Files.notExists(path, LinkOption.NOFOLLOW_LINKS) )
                return deletionResult(state, DeleteStatus.MISSING)
            if( !Files.exists(path, LinkOption.NOFOLLOW_LINKS) )
                return deletionResult(state, DeleteStatus.FAILED, 0L, "Could not verify existence of ${path}")

            /* Invalidate Nextflow's -resume cache marker before removing any
             * task output so a later -resume recomputes the task instead of
             * reusing missing optional, partial-glob, or half-deleted outputs. */
            Files.deleteIfExists(state.workDir.resolve(TaskRun.CMD_EXIT))

            Files.walkFileTree(path, new SimpleFileVisitor<Path>() {
                @Override
                FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    final long size = attrs != null && attrs.isRegularFile() && isLastHardLink(file)
                        ? attrs.size()
                        : 0L
                    if( Files.deleteIfExists(file) )
                        deletedBytes[0] += size
                    return FileVisitResult.CONTINUE
                }

                @Override
                FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    if( exc != null )
                        throw exc
                    Files.deleteIfExists(dir)
                    return FileVisitResult.CONTINUE
                }
            })
            return deletionResult(state, DeleteStatus.DELETED, deletedBytes[0])
        }
        catch( Exception e ) {
            return deletionResult(state, DeleteStatus.FAILED, deletedBytes[0], e.message ?: e.class.simpleName)
        }
    }

    private static DeletionResult deletionResult(
        ArtifactState state,
        DeleteStatus status,
        long bytes=0L,
        String error=null
    ) {
        return new DeletionResult(
            state.owner, state.path, status, error,
            bytes, state.bytes, state.createdAtMs, state.taskId, state.taskName, state.route
        )
    }

    private static boolean isLastHardLink(Path file) {
        try {
            final Object nlink = Files.getAttribute(file, 'unix:nlink', LinkOption.NOFOLLOW_LINKS)
            return !(nlink instanceof Number) || ((Number) nlink).intValue() <= 1
        }
        catch( Exception ignored ) {
            return true
        }
    }

    private static boolean isEnclosedByAnother(Path path, Collection<Path> siblings) {
        if( path == null || siblings == null )
            return false
        for( Path other : siblings ) {
            if( other != null && !path.equals(other) && path.startsWith(other) )
                return true
        }
        return false
    }

    private static long measureArtifactBytes(
        Path artifact,
        Map<Path, DirectorySymlinkScan> directoryScans,
        Collection<Path> taskOutputs,
        Set<Object> seenFileKeys
    ) {
        if( artifact == null || isEnclosedByAnother(artifact, taskOutputs) )
            return 0L
        final DirectorySymlinkScan scan = directoryScans != null ? directoryScans.get(artifact) : null
        if( scan != null ) {
            long bytes = scan.unkeyedBytes
            for( Map.Entry<Object, Long> entry : scan.fileSizes.entrySet() ) {
                if( seenFileKeys.add(entry.key) )
                    bytes += entry.value.longValue()
            }
            return bytes
        }
        try {
            final BasicFileAttributes attrs = Files.readAttributes(artifact, BasicFileAttributes, LinkOption.NOFOLLOW_LINKS)
            if( !attrs.isRegularFile() )
                return 0L
            final Object key = attrs.fileKey()
            return (key == null || seenFileKeys.add(key)) ? attrs.size() : 0L
        }
        catch( Exception ignored ) {
            return 0L
        }
    }

    private void recordKeptOutputs(
        TaskRun task,
        Collection<Path> paths,
        String reason,
        Map<Path, DirectorySymlinkScan> directoryScans
    ) {
        if( paths == null || paths.isEmpty() )
            return
        final String processName = task?.processor?.name
        final String taskId = taskIdOf(task)
        final String taskName = taskNameOf(task)
        final long nowMs = System.currentTimeMillis()
        final Set<Object> seenFileKeys = new HashSet<>()
        for( Path path : paths ) {
            telemetry.onArtifactKept(
                processName,
                path,
                measureArtifactBytes(path, directoryScans, paths, seenFileKeys),
                reason,
                nowMs,
                taskId,
                taskName
            )
        }
        telemetry.flush()
    }

    private static String classifyTrackedRoute(ArtifactState state) {
        if( state.processFallback )
            return 'PROCESS_FALLBACK'
        if( state.demands.isEmpty() )
            return 'UNKNOWN'
        boolean allTerminal = true
        for( PortDemand demand : state.demands.values() ) {
            if( demand.kind == GcProcessGraph.PortRouteKind.FALLBACK )
                return 'FALLBACK'
            if( demand.kind != GcProcessGraph.PortRouteKind.TERMINAL )
                allTerminal = false
        }
        return allTerminal ? 'TERMINAL' : 'DIRECT'
    }

    private static String taskIdOf(TaskRun task) {
        return task?.id != null ? task.id.toString() : null
    }

    private static String taskNameOf(TaskRun task) {
        return task?.name ?: task?.processor?.name
    }

    private boolean markTaskCompleted(TaskRun task) {
        final TaskId id = task.id
        return id != null ? completedTaskIds.add(id) : completedTasksWithoutId.add(task)
    }

    private boolean isTaskCompleted(TaskRun task) {
        final TaskId id = task.id
        return id != null ? completedTaskIds.contains(id) : completedTasksWithoutId.contains(task)
    }

    private Path sessionWorkDir() {
        return session != null ? normalize(session.workDir, null) : null
    }

    private List<DeletionResult> finishDeletions(List<DeletionResult> results) {
        if( results != null && !results.isEmpty() )
            telemetry.onDeletions(results)
        return Collections.unmodifiableList(results)
    }

    private static Update emptyUpdate(String keepReason=null) {
        return new Update(
            Collections.<Path>emptyList(),
            Collections.<Path>emptyList(),
            Collections.<DeletionResult>emptyList(),
            keepReason
        )
    }

    /* Nextflow 26.04.0 can hand a staged input over as a TaskPath, which has no
     * absolute form; its real path is the upstream Path it wraps. */
    private static Path normalize(Path path, Path base) {
        if( path == null )
            return null
        if( path instanceof TaskPath )
            path = ((TaskPath)path).toRealPath()
        final Path resolved = !path.isAbsolute() && base != null ? base.resolve(path) : path
        return resolved.toAbsolutePath().normalize()
    }

    private static Set<TaskProcessor> newIdentityProcessSet() {
        return Collections.newSetFromMap(new IdentityHashMap<TaskProcessor, Boolean>())
    }

    private static Set<DataflowExpression> newIdentityExpressionSet() {
        return Collections.newSetFromMap(new IdentityHashMap<DataflowExpression, Boolean>())
    }

    private static Set<TaskRun> newIdentityTaskSet() {
        return Collections.newSetFromMap(new IdentityHashMap<TaskRun, Boolean>())
    }
}

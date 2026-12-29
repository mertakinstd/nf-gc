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

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovyx.gpars.dataflow.expression.DataflowExpression
import groovyx.gpars.dataflow.operator.DataflowProcessor
import nextflow.dag.DAG
import nextflow.extension.CH
import nextflow.processor.TaskProcessor
import nextflow.script.ProcessConfigV1
import nextflow.script.ProcessConfigV2
import nextflow.script.params.EachInParam
import nextflow.script.params.FileInParam
import nextflow.script.params.InParam
import nextflow.script.params.InputsList
import nextflow.script.params.OutParam
import nextflow.script.params.OutputsList
import nextflow.script.params.TupleInParam
import nextflow.script.params.v2.ProcessOutputsDef
import nextflow.script.params.v2.ProcessTopic

/**
 * Process projection of Nextflow's workflow DAG plus producer output-port
 * provenance used by nf-gc.
 *
 * Both GC modes consume the same concrete output-port provenance. Process mode
 * closes that provenance at process boundaries; artifact mode additionally asks
 * whether an output port has a task-instance-safe runtime shape. Only terminal
 * ports and direct process routes are classified statically.
 * Any route that traverses a Nextflow operator remains FALLBACK here; generic
 * runtime processor closure, not operator-name interpretation, may prove a
 * narrower future-demand boundary for artifact mode.
 */
@CompileStatic
final class GcProcessGraph {

    static enum PortRouteKind {
        TERMINAL,
        DIRECT,
        FALLBACK
    }

    @CompileStatic
    private static final class RouteInfo {
        final Set<TaskProcessor> consumers = newIdentityProcessSet()
        final Set<DataflowProcessor> closureProcessors = newIdentityProcessorSet()
        final Set<DataflowExpression> completionGuards = newIdentityExpressionSet()
        boolean closureTrusted = true
        boolean opaqueTerminal = false
    }

    /**
     * A producer output port identified by the exact TaskProcessor and channel
     * objects represented in Nextflow's DAG.
     */
    @CompileStatic
    static final class OutputPort {
        final TaskProcessor producer
        final Object channel

        OutputPort(TaskProcessor producer, Object channel) {
            if( producer == null )
                throw new IllegalArgumentException('Output port producer must not be null')
            if( channel == null )
                throw new IllegalArgumentException('Output port channel must not be null')
            this.producer = producer
            this.channel = channel
        }

        @Override
        boolean equals(Object other) {
            if( this.is(other) )
                return true
            if( !(other instanceof OutputPort) )
                return false
            final OutputPort that = (OutputPort)other
            return producer.is(that.producer) && channel.is(that.channel)
        }

        @Override
        int hashCode() {
            return 31 * System.identityHashCode(producer) + System.identityHashCode(channel)
        }

        @Override
        String toString() {
            return "${producer.name}@${Integer.toHexString(System.identityHashCode(channel))}".toString()
        }
    }

    private final Map<TaskProcessor, Set<TaskProcessor>> consumers
    private final Map<TaskProcessor, Set<TaskProcessor>> producers
    private final Map<TaskProcessor, Set<OutputPort>> outputPorts
    private final Map<OutputPort, Set<TaskProcessor>> consumersByPort
    private final Map<TaskProcessor, Set<OutputPort>> inputPorts
    private final Map<OutputPort, PortRouteKind> routeKinds
    private final Map<OutputPort, Set<DataflowProcessor>> runtimeClosureProcessors
    private final Set<OutputPort> globalSealPorts
    private final Set<OutputPort> opaquePorts
    private final Map<OutputPort, Set<DataflowExpression>> completionGuards

    @PackageScope
    GcProcessGraph(
        Map<TaskProcessor, Set<TaskProcessor>> consumers,
        Map<TaskProcessor, Set<TaskProcessor>> producers,
        Map<TaskProcessor, Set<OutputPort>> outputPorts,
        Map<OutputPort, Set<TaskProcessor>> consumersByPort,
        Map<TaskProcessor, Set<OutputPort>> inputPorts,
        Map<OutputPort, PortRouteKind> routeKinds,
        Map<OutputPort, Set<DataflowProcessor>> runtimeClosureProcessors,
        Set<OutputPort> globalSealPorts,
        Set<OutputPort> opaquePorts = Collections.<OutputPort>emptySet(),
        Map<OutputPort, Set<DataflowExpression>> completionGuards = Collections.<OutputPort, Set<DataflowExpression>>emptyMap()
    ) {
        this.consumers = consumers
        this.producers = producers
        this.outputPorts = outputPorts
        this.consumersByPort = consumersByPort
        this.inputPorts = inputPorts
        this.routeKinds = routeKinds
        this.runtimeClosureProcessors = runtimeClosureProcessors
        this.globalSealPorts = globalSealPorts
        this.opaquePorts = opaquePorts ?: Collections.<OutputPort>emptySet()
        this.completionGuards = completionGuards ?: Collections.<OutputPort, Set<DataflowExpression>>emptyMap()
    }

    static GcProcessGraph from(DAG dag) {
        if( dag == null )
            throw new IllegalArgumentException('Nextflow DAG must not be null')

        final Map<DAG.Vertex, List<DAG.Edge>> outgoing = new IdentityHashMap<>()
        final Map<DAG.Vertex, List<DAG.Edge>> incoming = new IdentityHashMap<>()

        for( DAG.Vertex vertex : dag.vertices ) {
            outgoing.put(vertex, new ArrayList<DAG.Edge>())
            incoming.put(vertex, new ArrayList<DAG.Edge>())
        }

        for( DAG.Edge edge : dag.edges ) {
            final DAG.Vertex from = edge.from
            if( from != null ) {
                List<DAG.Edge> targets = outgoing.get(from)
                if( targets == null ) {
                    targets = new ArrayList<DAG.Edge>()
                    outgoing.put(from, targets)
                }
                targets.add(edge)
            }
            final DAG.Vertex to = edge.to
            if( to != null ) {
                List<DAG.Edge> sources = incoming.get(to)
                if( sources == null ) {
                    sources = new ArrayList<DAG.Edge>()
                    incoming.put(to, sources)
                }
                sources.add(edge)
            }
        }

        final boolean producersComplete = !hasUnsourcedQueueInput(dag)
        final Map<TaskProcessor, Set<TaskProcessor>> consumers = new IdentityHashMap<>()
        final Map<TaskProcessor, Set<TaskProcessor>> producers = new IdentityHashMap<>()
        final Map<TaskProcessor, Set<OutputPort>> outputPorts = new IdentityHashMap<>()
        final Map<OutputPort, Set<TaskProcessor>> consumersByPort = new LinkedHashMap<>()
        final Map<TaskProcessor, Set<OutputPort>> inputPorts = new IdentityHashMap<>()
        final Map<OutputPort, PortRouteKind> routeKinds = new LinkedHashMap<>()
        final Map<OutputPort, Set<DataflowProcessor>> runtimeClosureProcessors = new LinkedHashMap<>()
        final Set<OutputPort> globalSealPorts = new LinkedHashSet<>()
        final Set<OutputPort> opaquePorts = new LinkedHashSet<>()
        final Map<OutputPort, Set<DataflowExpression>> completionGuards = new LinkedHashMap<>()

        for( DAG.Vertex vertex : dag.vertices ) {
            final TaskProcessor process = vertex.process
            if( process == null )
                continue

            consumers.put(process, newIdentityProcessSet())
            producers.put(process, newIdentityProcessSet())
            outputPorts.put(process, new LinkedHashSet<OutputPort>())
            inputPorts.put(process, new LinkedHashSet<OutputPort>())
        }

        for( DAG.Vertex vertex : dag.vertices ) {
            final TaskProcessor process = vertex.process
            if( process == null )
                continue

            /* Nextflow output topics are connected outside the normal DAG edge
             * projection. A topic source may therefore look like a leaf here even
             * though channel.topic(...) can still consume it. Use Nextflow's own
             * output declaration metadata instead of treating that leaf as proof
             * of terminal demand. */
            final Set<Object> topicChannels = topicOutputChannels(process)

            final Map<Object, List<DAG.Edge>> byChannel = new IdentityHashMap<>()
            final List<DAG.Edge> nullChannelEdges = new ArrayList<>()
            for( DAG.Edge edge : outgoing.get(vertex) ?: Collections.<DAG.Edge>emptyList() ) {
                if( edge.channel == null ) {
                    nullChannelEdges.add(edge)
                    continue
                }
                List<DAG.Edge> sameChannel = byChannel.get(edge.channel)
                if( sameChannel == null ) {
                    sameChannel = new ArrayList<DAG.Edge>()
                    byChannel.put(edge.channel, sameChannel)
                }
                sameChannel.add(edge)
            }

            final Set<TaskProcessor> processConsumers = consumers.get(process)
            if( !nullChannelEdges.isEmpty() )
                processConsumers.addAll(analyzeRoute(nullChannelEdges, outgoing, incoming, process).consumers)

            for( Map.Entry<Object, List<DAG.Edge>> entry : byChannel.entrySet() ) {
                final OutputPort port = new OutputPort(process, entry.key)
                final RouteInfo route = analyzeRoute(entry.value, outgoing, incoming, process)
                final Set<TaskProcessor> portConsumers = route.consumers
                processConsumers.addAll(portConsumers)
                final boolean requiresGlobalSeal = !producersComplete
                    || topicChannels == null
                    || topicChannels.contains(entry.key)
                final PortRouteKind routeKind = requiresGlobalSeal
                    ? PortRouteKind.FALLBACK
                    : classifyRoute(entry.value, outgoing)
                outputPorts.get(process).add(port)
                if( requiresGlobalSeal )
                    globalSealPorts.add(port)
                if( route.opaqueTerminal )
                    opaquePorts.add(port)
                if( !route.completionGuards.isEmpty() )
                    completionGuards.put(port, route.completionGuards)
                consumersByPort.put(port, portConsumers)
                routeKinds.put(port, routeKind)
                runtimeClosureProcessors.put(
                    port,
                    routeKind == PortRouteKind.FALLBACK && route.closureTrusted
                        ? route.closureProcessors
                        : Collections.<DataflowProcessor>emptySet()
                )

                for( TaskProcessor consumer : portConsumers ) {
                    final Set<OutputPort> upstreamPorts = inputPorts.get(consumer)
                    if( upstreamPorts == null )
                        throw new IllegalStateException(
                            "DAG output-port consumer is missing a process vertex: ${consumer.name}"
                        )
                    upstreamPorts.add(port)
                }
            }

            /* A typed process binds each topic to its own channel, which never
             * appears as a DAG edge. It is still a port of the producer, and only
             * the global flow seal closes it. */
            for( Object channel : topicChannels ?: Collections.emptySet() ) {
                if( byChannel.containsKey(channel) )
                    continue
                final OutputPort port = new OutputPort(process, channel)
                outputPorts.get(process).add(port)
                globalSealPorts.add(port)
                consumersByPort.put(port, newIdentityProcessSet())
                routeKinds.put(port, PortRouteKind.FALLBACK)
                runtimeClosureProcessors.put(port, Collections.<DataflowProcessor>emptySet())
            }
        }

        for( Map.Entry<TaskProcessor, Set<TaskProcessor>> entry : consumers.entrySet() ) {
            final TaskProcessor producer = entry.key
            for( TaskProcessor consumer : entry.value ) {
                final Set<TaskProcessor> upstream = producers.get(consumer)
                if( upstream == null )
                    throw new IllegalStateException(
                        "DAG consumer is missing a process vertex: ${consumer.name}"
                    )
                upstream.add(producer)
            }
        }

        return new GcProcessGraph(
            consumers,
            producers,
            outputPorts,
            consumersByPort,
            inputPorts,
            routeKinds,
            runtimeClosureProcessors,
            globalSealPorts,
            opaquePorts,
            completionGuards
        )
    }

    /**
     * A typed process input edge without a source vertex is normal for a value
     * channel (a literal or parameter). A sourceless typed queue input means the
     * DAG lost its producer's edge, as Nextflow 26.04 does, unless it reads
     * `channel.topic(...)` directly, which the DAG cannot tell apart. The lost
     * producer's output then looks terminal or under-consumed, so no port of
     * such a graph can be classified before the global flow seal. Untyped
     * inputs never lose their edges; an untyped direct topic consumer is
     * sourceless by design, and topic ports wait for the global seal on their own.
     */
    private static boolean hasUnsourcedQueueInput(DAG dag) {
        for( DAG.Edge edge : dag.edges ) {
            if( edge.from == null && edge.to?.process?.config instanceof ProcessConfigV2
                    && edge.channel != null && !CH.isValue(edge.channel) )
                return true
        }
        return false
    }

    /**
     * Resolve Nextflow topic-backed output channels from the process declaration.
     * Topic routing is not represented as a normal producer edge in the DAG, so
     * a declared topic output must not be inferred terminal from a leaf edge.
     * A null result means declaration inspection failed and all ports for the
     * process should stay on conservative fallback.
     */
    private static Set<Object> topicOutputChannels(TaskProcessor process) {
        if( process == null )
            return Collections.emptySet()

        try {
            final Set<Object> result = Collections.newSetFromMap(new IdentityHashMap<Object,Boolean>())
            if( process.config instanceof ProcessConfigV1 ) {
                final OutputsList outputs = ((ProcessConfigV1)process.config).getOutputs()
                if( outputs == null || outputs.isEmpty() )
                    return result

                for( OutParam output : outputs ) {
                    if( output == null || !output.getChannelTopicName() )
                        continue
                    final Object channel = output.getOutChannel()
                    if( channel == null )
                        return null
                    result.add(channel)
                }
                return result
            }

            if( process.config instanceof ProcessConfigV2 ) {
                final ProcessOutputsDef outputs = ((ProcessConfigV2)process.config).getOutputs()
                if( outputs == null || outputs.topics == null || outputs.topics.isEmpty() )
                    return result

                for( ProcessTopic topic : outputs.topics ) {
                    if( topic == null || topic.channel == null )
                        return null
                    result.add(topic.channel)
                }
                return result
            }

            /* An unknown process-config model cannot prove the absence of topic
             * demand. Returning null forces every output port for that process onto
             * conservative FALLBACK rather than misclassifying a leaf as terminal. */
            return null
        }
        catch( Exception ignored ) {
            return null
        }
    }

    Set<TaskProcessor> getProcesses() {
        return Collections.unmodifiableSet(consumers.keySet())
    }

    boolean contains(TaskProcessor process) {
        return consumers.containsKey(process)
    }

    Set<TaskProcessor> consumersOf(TaskProcessor process) {
        final Set<TaskProcessor> result = consumers.get(process)
        if( result == null )
            throw new IllegalArgumentException("Unknown process: ${process?.name ?: '<null>'}")
        return Collections.unmodifiableSet(result)
    }

    Set<TaskProcessor> producersOf(TaskProcessor process) {
        final Set<TaskProcessor> result = producers.get(process)
        if( result == null )
            throw new IllegalArgumentException("Unknown process: ${process?.name ?: '<null>'}")
        return Collections.unmodifiableSet(result)
    }

    Set<OutputPort> outputPortsOf(TaskProcessor process) {
        final Set<OutputPort> result = outputPorts.get(process)
        if( result == null )
            throw new IllegalArgumentException("Unknown process: ${process?.name ?: '<null>'}")
        return Collections.unmodifiableSet(result)
    }

    Set<OutputPort> inputPortsOf(TaskProcessor process) {
        final Set<OutputPort> result = inputPorts.get(process)
        if( result == null )
            throw new IllegalArgumentException("Unknown process: ${process?.name ?: '<null>'}")
        return Collections.unmodifiableSet(result)
    }

    Set<TaskProcessor> consumersOf(OutputPort port) {
        final Set<TaskProcessor> result = consumersByPort.get(port)
        if( result == null )
            throw new IllegalArgumentException("Unknown output port: ${port}")
        return Collections.unmodifiableSet(result)
    }

    PortRouteKind routeKind(OutputPort port) {
        final PortRouteKind result = routeKinds.get(port)
        return result != null ? result : PortRouteKind.FALLBACK
    }

    Set<DataflowProcessor> runtimeClosureProcessorsOf(OutputPort port) {
        final Set<DataflowProcessor> result = runtimeClosureProcessors.get(port)
        return result == null
            ? Collections.<DataflowProcessor>emptySet()
            : Collections.unmodifiableSet(result)
    }

    /**
     * True when Nextflow exposes legal demand for this output outside the normal
     * DAG/process projection (currently output topics), or when declaration
     * inspection could not prove that such demand is absent. No process/operator
     * closure is sufficient for these ports; only the successful global flow seal
     * proves that future demand is impossible.
     */
    boolean requiresGlobalSeal(OutputPort port) {
        return port != null && globalSealPorts.contains(port)
    }

    /**
     * True when the port reaches a non-NODE vertex whose execution is not backed
     * by a registered DataflowProcessor and whose outgoing edges cannot be
     * guarded by fresh DataflowExpression completion channels. Even
     * Session.joinAllOperators at FLOW_COMPLETE does not join such callbacks, so
     * artifacts on opaque ports stay retained conservatively.
     */
    boolean isOpaque(OutputPort port) {
        return port != null && opaquePorts.contains(port)
    }

    /**
     * Fresh DataflowExpression outputs of traversed empty-operator vertices
     * (such as GPars whenBound callbacks for first/filter/count). Core Nextflow
     * binds each output as its final action after any user closure finishes, so
     * checking isBound() non-blockingly at FLOW_COMPLETE proves completion
     * without interpreting operator names; a third-party plugin operator that
     * binds its output early while continuing to read a Path is outside this
     * contract.
     */
    Set<DataflowExpression> completionGuardsOf(OutputPort port) {
        if( port == null )
            return Collections.emptySet()
        final Set<DataflowExpression> guards = completionGuards.get(port)
        return guards == null ? Collections.<DataflowExpression>emptySet() : Collections.unmodifiableSet(guards)
    }

    /** Return producer output ports backed by the exact channel object. */
    Set<OutputPort> outputPortsForChannel(Object channel) {
        if( channel == null )
            return Collections.emptySet()

        final Set<OutputPort> result = new LinkedHashSet<OutputPort>()
        for( Set<OutputPort> ports : outputPorts.values() ) {
            for( OutputPort port : ports ) {
                if( port.channel.is(channel) )
                    result.add(port)
            }
        }
        return Collections.unmodifiableSet(result)
    }

    OutputPort outputPort(TaskProcessor process, Object channel) {
        if( process == null || channel == null )
            return null
        final Set<OutputPort> ports = outputPorts.get(process)
        if( ports == null )
            return null
        for( OutputPort port : ports ) {
            if( port.channel.is(channel) )
                return port
        }
        return null
    }

    boolean isTerminal(OutputPort port) {
        return routeKind(port) == PortRouteKind.TERMINAL
    }

    private static PortRouteKind classifyRoute(
        Collection<DAG.Edge> first,
        Map<DAG.Vertex, List<DAG.Edge>> outgoing
    ) {
        if( first == null || first.isEmpty() )
            return PortRouteKind.FALLBACK

        boolean sawTerminal = false
        boolean sawProcess = false
        for( DAG.Edge edge : first ) {
            final DAG.Vertex target = edge.to
            if( target == null || isLeaf(target, outgoing) ) {
                sawTerminal = true
                continue
            }
            if( target.process != null ) {
                sawProcess = true
                continue
            }
            return PortRouteKind.FALLBACK
        }

        if( sawProcess && !sawTerminal )
            return PortRouteKind.DIRECT
        if( sawTerminal && !sawProcess )
            return PortRouteKind.TERMINAL
        return PortRouteKind.FALLBACK
    }

    /**
     * Analyze a producer-port route without interpreting any operator type.
     * Runtime closure is trusted only when every traversed operator exposes a
     * DataflowProcessor and every process boundary can reserve the concrete file
     * input at TaskPending. Concrete reservations remain derived from TaskRun's
     * resolved inputs; this graph never interprets operator values.
     */
    private static RouteInfo analyzeRoute(
        Collection<DAG.Edge> first,
        Map<DAG.Vertex, List<DAG.Edge>> outgoing,
        Map<DAG.Vertex, List<DAG.Edge>> incoming,
        TaskProcessor sourceProcess
    ) {
        final RouteInfo result = new RouteInfo()
        final Set<DAG.Vertex> visited = newIdentityVertexSet()
        final ArrayDeque<DAG.Edge> queue = new ArrayDeque<>()
        if( first != null )
            queue.addAll(first)

        while( !queue.isEmpty() ) {
            final DAG.Edge edge = queue.removeFirst()
            final DAG.Vertex target = edge.to
            if( target == null )
                continue

            final TaskProcessor process = target.process
            if( process != null ) {
                if( sourceProcess == null || !process.is(sourceProcess) )
                    result.consumers.add(process)
                final List<DataflowProcessor> operators = target.operators
                if( !reservationSafeBoundary(process, edge.channel) || operators == null || operators.isEmpty() )
                    result.closureTrusted = false
                else
                    result.closureProcessors.addAll(operators)
                continue
            }

            if( !visited.add(target) )
                continue

            final List<DAG.Edge> next = outgoing.get(target)
            final boolean leaf = next == null || next.isEmpty()
            final List<DataflowProcessor> operators = target.operators
            if( operators == null || operators.isEmpty() ) {
                if( !leaf )
                    result.closureTrusted = false
                if( !isSyntheticNode(target) ) {
                    result.closureTrusted = false
                    final List<DataflowExpression> guards = completionGuardsForVertex(next, incoming.get(target))
                    if( guards != null )
                        result.completionGuards.addAll(guards)
                    else
                        result.opaqueTerminal = true
                }
            }
            else {
                result.closureProcessors.addAll(operators)
            }
            if( next != null )
                queue.addAll(next)
        }

        if( result.closureProcessors.contains(null) )
            result.closureTrusted = false
        return result
    }

    private static List<DataflowExpression> completionGuardsForVertex(
        List<DAG.Edge> outgoingEdges,
        List<DAG.Edge> incomingEdges
    ) {
        if( outgoingEdges == null || outgoingEdges.isEmpty() )
            return null
        final List<DataflowExpression> guards = new ArrayList<DataflowExpression>()
        for( DAG.Edge outEdge : outgoingEdges ) {
            final Object channel = outEdge.channel
            if( !(channel instanceof DataflowExpression) || isIncomingChannel(channel, incomingEdges) )
                return null
            guards.add((DataflowExpression)channel)
        }
        return guards.isEmpty() ? null : guards
    }

    private static boolean isIncomingChannel(Object channel, List<DAG.Edge> incomingEdges) {
        if( incomingEdges == null )
            return false
        for( DAG.Edge inEdge : incomingEdges ) {
            if( inEdge.channel != null && channel.is(inEdge.channel) )
                return true
        }
        return false
    }

    /**
     * Typed inputs expose no raw input channel (`ProcessInput.getRawChannel()`
     * throws on every supported runtime), so an operator-backed route into a
     * typed process cannot be matched to its input and stays on process-level
     * closure.
     */
    private static boolean reservationSafeBoundary(TaskProcessor process, Object channel) {
        if( process == null || channel == null || !(process.config instanceof ProcessConfigV1) )
            return false
        try {
            /* Job arrays may defer TaskPending until the process operator stops;
             * `each` adds an extra task-expansion operator. Both stay on the
             * established fallback path. */
            if( process.config.getArray() > 0 )
                return false
            final InputsList inputs = ((ProcessConfigV1)process.config).getInputs()
            if( inputs == null || !inputs.ofType(EachInParam).isEmpty() )
                return false

            boolean matched = false
            for( InParam input : inputs ) {
                if( input == null || !channel.is(input.getRawChannel()) )
                    continue
                matched = true
                if( !containsFileInput(input) )
                    return false
            }
            return matched
        }
        catch( Exception ignored ) {
            return false
        }
    }

    private static boolean containsFileInput(InParam input) {
        if( input instanceof FileInParam )
            return true
        if( input instanceof TupleInParam ) {
            for( Object inner : ((TupleInParam)input).inner ) {
                if( inner instanceof FileInParam )
                    return true
            }
        }
        return false
    }

    private static boolean isLeaf(DAG.Vertex vertex, Map<DAG.Vertex,List<DAG.Edge>> outgoing) {
        if( vertex == null || vertex.process != null || !isSyntheticNode(vertex) )
            return false
        final List<DataflowProcessor> operators = vertex.operators
        if( operators != null && !operators.isEmpty() )
            return false
        final List<DAG.Edge> next = outgoing.get(vertex)
        return next == null || next.isEmpty()
    }

    /**
     * DAG$Type is package-private in Nextflow, so inspect the exposed enum via
     * reflection without linking the inaccessible type directly.
     */
    private static boolean isSyntheticNode(DAG.Vertex vertex) {
        if( vertex == null )
            return false
        try {
            final Object type = vertex.getClass().getMethod('getType').invoke(vertex)
            return type instanceof Enum && 'NODE'.equals(((Enum)type).name())
        }
        catch( Exception ignored ) {
            return false
        }
    }

    private static Set<TaskProcessor> newIdentityProcessSet() {
        return Collections.newSetFromMap(new IdentityHashMap<TaskProcessor, Boolean>())
    }

    private static Set<DataflowProcessor> newIdentityProcessorSet() {
        return Collections.newSetFromMap(new IdentityHashMap<DataflowProcessor, Boolean>())
    }

    private static Set<DataflowExpression> newIdentityExpressionSet() {
        return Collections.newSetFromMap(new IdentityHashMap<DataflowExpression, Boolean>())
    }

    private static Set<DAG.Vertex> newIdentityVertexSet() {
        return Collections.newSetFromMap(new IdentityHashMap<DAG.Vertex, Boolean>())
    }
}

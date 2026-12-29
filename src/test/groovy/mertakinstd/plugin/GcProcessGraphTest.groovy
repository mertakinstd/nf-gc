package mertakinstd.plugin

import groovyx.gpars.dataflow.DataflowBroadcast
import groovyx.gpars.dataflow.operator.DataflowProcessor
import nextflow.dag.DAG
import nextflow.processor.TaskProcessor
import nextflow.script.ProcessConfigV1
import nextflow.script.ProcessConfigV2
import nextflow.script.params.OutParam
import nextflow.script.params.OutputsList
import nextflow.script.params.v2.ProcessOutputsDef
import spock.lang.Specification

class GcProcessGraphTest extends Specification {

    def 'keeps sibling output channels on independent consumer sets'() {
        given:
        def producer = process('SOURCE')
        def fast = process('FAST')
        def slow = process('SLOW')
        def sourceVertex = vertex(producer)
        def fastVertex = vertex(fast)
        def slowVertex = vertex(slow)
        def fastChannel = new Object()
        def slowChannel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex, fastVertex, slowVertex],
            [
                edge(sourceVertex, fastVertex, fastChannel),
                edge(sourceVertex, slowVertex, slowChannel)
            ]
        ))

        expect:
        graph.consumersOf(graph.outputPort(producer, fastChannel)) == ([fast] as Set)
        graph.consumersOf(graph.outputPort(producer, slowChannel)) == ([slow] as Set)
    }

    def 'keeps every consumer when one output channel fans out'() {
        given:
        def producer = process('SOURCE')
        def fast = process('FAST')
        def slow = process('SLOW')
        def sourceVertex = vertex(producer)
        def fastVertex = vertex(fast)
        def slowVertex = vertex(slow)
        def sharedChannel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex, fastVertex, slowVertex],
            [
                edge(sourceVertex, fastVertex, sharedChannel),
                edge(sourceVertex, slowVertex, sharedChannel)
            ]
        ))

        expect:
        graph.consumersOf(graph.outputPort(producer, sharedChannel)) == ([fast, slow] as Set)
    }

    def 'follows an output port through non-process operators to the first consumer process'() {
        given:
        def producer = process('SOURCE')
        def consumer = process('CONSUMER')
        def sourceVertex = vertex(producer)
        def operatorVertex = vertex(null)
        def consumerVertex = vertex(consumer)
        def sourceChannel = new Object()
        def mappedChannel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex, operatorVertex, consumerVertex],
            [
                edge(sourceVertex, operatorVertex, sourceChannel),
                edge(operatorVertex, consumerVertex, mappedChannel)
            ]
        ))

        expect:
        graph.consumersOf(graph.outputPort(producer, sourceChannel)) == ([consumer] as Set)
        graph.inputPortsOf(consumer) == ([graph.outputPort(producer, sourceChannel)] as Set)
    }

    def 'does not treat an operator-backed output with no process consumer as terminal'() {
        given:
        def producer = process('SOURCE')
        def processor = Mock(DataflowProcessor)
        def sourceVertex = vertex(producer)
        def operatorVertex = Mock(DAG.Vertex) {
            getProcess() >> null
            getOperators() >> [processor]
        }
        def sourceChannel = new Object()
        def mappedChannel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex, operatorVertex],
            [
                edge(sourceVertex, operatorVertex, sourceChannel),
                edge(operatorVertex, null, mappedChannel)
            ]
        ))
        def port = graph.outputPort(producer, sourceChannel)

        expect:
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        graph.consumersOf(port).empty
        graph.runtimeClosureProcessorsOf(port) == ([processor] as Set)
    }

    def 'does not treat a declared topic output as terminal when the DAG edge is a leaf'() {
        given:
        def channel = new DataflowBroadcast()
        def output = Mock(OutParam) {
            getOutChannel() >> channel
            getChannelTopicName() >> 'versions'
        }
        def outputs = new OutputsList()
        outputs.add(output)
        def config = Mock(ProcessConfigV1) {
            getOutputs() >> outputs
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> config
        }
        def sourceVertex = vertex(producer)
        def graph = GcProcessGraph.from(dag(
            [sourceVertex],
            [edge(sourceVertex, null, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        !graph.isTerminal(port)
        graph.consumersOf(port).empty
        graph.runtimeClosureProcessorsOf(port).empty
        graph.requiresGlobalSeal(port)
    }

    def 'requires the global flow seal when a topic-backed port also has a normal process consumer'() {
        given:
        def channel = new DataflowBroadcast()
        def output = Mock(OutParam) {
            getOutChannel() >> channel
            getChannelTopicName() >> 'versions'
        }
        def outputs = new OutputsList()
        outputs.add(output)
        def config = Mock(ProcessConfigV1) {
            getOutputs() >> outputs
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> config
        }
        def consumer = process('SINK')
        def sourceVertex = vertex(producer)
        def sinkVertex = vertex(consumer)
        def graph = GcProcessGraph.from(dag(
            [sourceVertex, sinkVertex],
            [edge(sourceVertex, sinkVertex, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        graph.consumersOf(port) == ([consumer] as Set)
        graph.requiresGlobalSeal(port)
        !graph.isTerminal(port)
    }

    def 'does not treat a typed V2 topic output as terminal when the DAG edge is a leaf'() {
        given:
        def channel = new DataflowBroadcast()
        def outputs = new ProcessOutputsDef()
        outputs.addTopic('payload', 'versions')
        outputs.topics.first().channel = channel
        def config = Mock(ProcessConfigV2) {
            getOutputs() >> outputs
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> config
        }
        def sourceVertex = vertex(producer)
        def graph = GcProcessGraph.from(dag(
            [sourceVertex],
            [edge(sourceVertex, null, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        !graph.isTerminal(port)
        graph.consumersOf(port).empty
        graph.requiresGlobalSeal(port)
    }

    def 'falls back globally when typed topic metadata exists before its channel is available'() {
        given:
        def channel = new DataflowBroadcast()
        def outputs = new ProcessOutputsDef()
        outputs.addTopic('payload', 'versions')
        def config = Mock(ProcessConfigV2) {
            getOutputs() >> outputs
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> config
        }
        def sourceVertex = vertex(producer)
        def graph = GcProcessGraph.from(dag(
            [sourceVertex],
            [edge(sourceVertex, null, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        !graph.isTerminal(port)
        graph.requiresGlobalSeal(port)
    }

    def 'uses the global conservative fallback when process config cannot prove topic absence'() {
        given:
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> null
        }
        def sourceVertex = vertex(producer)
        def channel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex],
            [edge(sourceVertex, null, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.routeKind(port) == GcProcessGraph.PortRouteKind.FALLBACK
        !graph.isTerminal(port)
        graph.consumersOf(port).empty
        graph.requiresGlobalSeal(port)
    }

    def 'marks an unconsumed producer output port as terminal'() {
        given:
        def producer = process('SOURCE')
        def sourceVertex = vertex(producer)
        def channel = new Object()
        def graph = GcProcessGraph.from(dag(
            [sourceVertex],
            [edge(sourceVertex, null, channel)]
        ))
        def port = graph.outputPort(producer, channel)

        expect:
        port != null
        graph.isTerminal(port)
        !graph.isOpaque(port)
        graph.consumersOf(port).empty
    }

    def 'guards empty-operator DataflowExpression outputs across leaves and process chains while marking unguardable empty-operator vertices opaque'() {
        given:
        def unusedChannel = new groovyx.gpars.dataflow.DataflowVariable()
        def filteredChannel = new groovyx.gpars.dataflow.DataflowVariable()
        def filterOutput = new groovyx.gpars.dataflow.DataflowVariable()
        def mixedChannel = new groovyx.gpars.dataflow.DataflowVariable()
        def mixedFilterOutput = new groovyx.gpars.dataflow.DataflowVariable()
        def chainedChannel = new groovyx.gpars.dataflow.DataflowVariable()
        def chainedFilterOutput = new groovyx.gpars.dataflow.DataflowVariable()
        def queueChannel = new groovyx.gpars.dataflow.DataflowQueue()
        def queueOutput = new groovyx.gpars.dataflow.DataflowQueue()
        def voidChannel = new groovyx.gpars.dataflow.DataflowVariable()
        def outputs = outputsList(
            outParam('unused', unusedChannel),
            outParam('filtered', filteredChannel),
            outParam('mixed', mixedChannel),
            outParam('chained', chainedChannel),
            outParam('queued', queueChannel),
            outParam('voidSink', voidChannel)
        )
        def producer = Mock(TaskProcessor) {
            getName() >> 'SOURCE'
            getConfig() >> Mock(ProcessConfigV1) { getOutputs() >> outputs }
        }
        def consumer = process('CONSUMER')
        def chainedConsumer = process('CHAINED_CONSUMER')
        def realDag = new DAG()
        realDag.addProcessNode('SOURCE', inputsList('in', new groovyx.gpars.dataflow.DataflowVariable()), outputs, producer)
        realDag.addProcessNode('CONSUMER', inputsList('mixed_in', mixedChannel), outputsList(outParam('done', new groovyx.gpars.dataflow.DataflowVariable())), consumer)
        realDag.addProcessNode('CHAINED_CONSUMER', inputsList('chained_in', chainedFilterOutput), outputsList(outParam('chained_done', new groovyx.gpars.dataflow.DataflowVariable())), chainedConsumer)
        realDag.addOperatorNode('filter', filteredChannel, filterOutput, [])
        realDag.addOperatorNode('filter', mixedChannel, mixedFilterOutput, [])
        realDag.addOperatorNode('filter', chainedChannel, chainedFilterOutput, [])
        realDag.addOperatorNode('custom', queueChannel, queueOutput, [])
        realDag.addOperatorNode('subscribe', voidChannel, [], [])
        realDag.normalize()

        when:
        def graph = GcProcessGraph.from(realDag)
        def unusedPort = graph.outputPort(producer, unusedChannel)
        def filteredPort = graph.outputPort(producer, filteredChannel)
        def mixedPort = graph.outputPort(producer, mixedChannel)
        def chainedPort = graph.outputPort(producer, chainedChannel)
        def queuePort = graph.outputPort(producer, queueChannel)
        def voidPort = graph.outputPort(producer, voidChannel)

        then:
        graph.isTerminal(unusedPort)
        !graph.isOpaque(unusedPort)
        graph.completionGuardsOf(unusedPort).empty

        !graph.isTerminal(filteredPort)
        graph.routeKind(filteredPort) == GcProcessGraph.PortRouteKind.FALLBACK
        graph.runtimeClosureProcessorsOf(filteredPort).empty
        !graph.isOpaque(filteredPort)
        graph.completionGuardsOf(filteredPort).size() == 1
        graph.completionGuardsOf(filteredPort).iterator().next().is(filterOutput)

        !graph.isTerminal(mixedPort)
        graph.consumersOf(mixedPort) == ([consumer] as Set)
        !graph.isOpaque(mixedPort)
        graph.completionGuardsOf(mixedPort).size() == 1
        graph.completionGuardsOf(mixedPort).iterator().next().is(mixedFilterOutput)

        !graph.isTerminal(chainedPort)
        graph.consumersOf(chainedPort) == ([chainedConsumer] as Set)
        !graph.isOpaque(chainedPort)
        graph.completionGuardsOf(chainedPort).size() == 1
        graph.completionGuardsOf(chainedPort).iterator().next().is(chainedFilterOutput)

        graph.isOpaque(queuePort)
        graph.completionGuardsOf(queuePort).empty

        graph.isOpaque(voidPort)
        graph.completionGuardsOf(voidPort).empty
    }

    private OutParam outParam(String name, Object channel) {
        return Mock(OutParam) {
            getOutChannel() >> channel
            getChannelTopicName() >> null
            getName() >> name
        }
    }

    private static OutputsList outputsList(OutParam... params) {
        def list = new OutputsList()
        params.each { list.add(it) }
        return list
    }

    private nextflow.script.params.InputsList inputsList(String name, Object channel) {
        def list = new nextflow.script.params.InputsList()
        list.add(Mock(nextflow.script.params.InParam) {
            getRawChannel() >> channel
            getName() >> name
        })
        return list
    }

    private TaskProcessor process(String name) {
        def outputs = new OutputsList()
        def config = Mock(ProcessConfigV1) {
            getOutputs() >> outputs
        }
        return Mock(TaskProcessor) {
            getName() >> name
            getConfig() >> config
        }
    }

    private DAG.Vertex vertex(TaskProcessor process) {
        return Mock(DAG.Vertex) {
            getProcess() >> process
        }
    }

    private DAG.Edge edge(DAG.Vertex from, DAG.Vertex to, Object channel) {
        return Mock(DAG.Edge) {
            getFrom() >> from
            getTo() >> to
            getChannel() >> channel
        }
    }

    private DAG dag(List<DAG.Vertex> vertices, List<DAG.Edge> edges) {
        return Mock(DAG) {
            getVertices() >> vertices
            getEdges() >> edges
        }
    }
}

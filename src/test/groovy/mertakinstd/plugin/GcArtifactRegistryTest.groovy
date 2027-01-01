package mertakinstd.plugin

import java.nio.file.Files
import java.nio.file.Path
import java.util.function.BiConsumer

import groovyx.gpars.dataflow.DataflowBroadcast
import nextflow.Session
import nextflow.processor.PublishDir
import nextflow.processor.TaskConfig
import nextflow.processor.TaskPath
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.script.ProcessConfigV1
import nextflow.script.ProcessConfigV2
import nextflow.script.params.FileOutParam
import nextflow.script.params.OutputsList
import nextflow.script.params.v2.ProcessOutput
import nextflow.script.params.v2.ProcessOutputsDef
import nextflow.script.params.v2.ProcessTopic
import nextflow.util.RecordMap
import spock.lang.Specification
import spock.lang.TempDir
import spock.lang.Timeout

class GcArtifactRegistryTest extends Specification {

    @TempDir
    Path tempDir

    def 'deletes an artifact when it was registered before dependency closure'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph, null, mode)
        def workDir = Files.createDirectories(tempDir.resolve("producer-${mode.configValue}"))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)

        when:
        def update = registry.onTaskComplete(task)
        def deletions = registry.onDependencyClosed(producer)

        then:
        update.tracked == [artifact]
        update.deletions.empty
        deletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(artifact)

        where:
        mode << [GcMode.PROCESS, GcMode.ARTIFACT]
    }

    def 'deletes an artifact when dependency closure arrives before task completion'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph)
        def workDir = Files.createDirectories(tempDir.resolve('producer'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)

        when:
        def before = registry.onDependencyClosed(producer)
        def update = registry.onTaskComplete(task)

        then:
        before.empty
        update.tracked == [artifact]
        update.deletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(artifact)
    }

    def 'duplicate completion and closure callbacks are idempotent'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph)
        def workDir = Files.createDirectories(tempDir.resolve('producer'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)

        when:
        def firstUpdate = registry.onTaskComplete(task)
        def duplicateUpdate = registry.onTaskComplete(task)
        def firstClose = registry.onDependencyClosed(producer)
        def duplicateClose = registry.onDependencyClosed(producer)
        def afterDeleteUpdate = registry.onTaskComplete(task)

        then:
        firstUpdate.tracked == [artifact]
        duplicateUpdate.tracked.empty
        duplicateUpdate.deletions.empty
        firstClose*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        duplicateClose.empty
        afterDeleteUpdate.tracked.empty
        afterDeleteUpdate.deletions.empty
        !Files.exists(artifact)
    }

    def 'pass-through staged output holds the upstream artifact until relay closure'() {
        given:
        def producer = process('PRODUCER')
        def relay = process('RELAY')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, relay], [relay, consumer]])
        def registry = new GcArtifactRegistry(graph)

        def producerWork = Files.createDirectories(tempDir.resolve('producer'))
        def source = Files.writeString(producerWork.resolve('source.txt'), 'source')
        def producerTask = successfulTask(producer, producerWork, [source] as Set<Path>)

        def relayWork = Files.createDirectories(tempDir.resolve('relay'))
        def staged = relayWork.resolve('source.txt')
        Files.createSymbolicLink(staged, source)
        def relayTask = successfulTask(
            relay,
            relayWork,
            [staged] as Set<Path>,
            ['source.txt': source]
        )

        when:
        registry.onTaskPending(relayTask)
        def producerClosed = registry.onDependencyClosed(producer)
        def producerUpdate = registry.onTaskComplete(producerTask)

        then:
        producerClosed.empty
        producerUpdate.tracked == [source]
        producerUpdate.deletions.empty
        Files.exists(source)

        when:
        def relayUpdate = registry.onTaskComplete(relayTask)

        then:
        relayUpdate.tracked.empty
        relayUpdate.held == [source]
        relayUpdate.deletions.empty
        Files.exists(source)

        when:
        def relayClosed = registry.onDependencyClosed(relay)

        then:
        relayClosed*.process == [producer]
        relayClosed*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(source)
    }


    def 'provisional input hold prevents callback-order deletion for a normal consumer'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph)

        def producerWork = Files.createDirectories(tempDir.resolve('producer-normal'))
        def source = Files.writeString(producerWork.resolve('source.txt'), 'source')
        def producerTask = successfulTask(producer, producerWork, [source] as Set<Path>)

        def consumerWork = Files.createDirectories(tempDir.resolve('consumer-normal'))
        def staged = consumerWork.resolve('source.txt')
        Files.createSymbolicLink(staged, source)
        def consumed = Files.writeString(consumerWork.resolve('consumed.txt'), 'consumed')
        def consumerTask = successfulTask(
            consumer,
            consumerWork,
            [consumed] as Set<Path>,
            ['source.txt': source]
        )

        when:
        registry.onTaskComplete(producerTask)
        registry.onTaskPending(consumerTask)
        def producerClosed = registry.onDependencyClosed(producer)

        then:
        producerClosed.empty
        Files.exists(source)

        when:
        def consumerUpdate = registry.onTaskComplete(consumerTask)

        then:
        consumerUpdate.deletions*.process == [producer]
        consumerUpdate.deletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(source)
    }


    def 'process mode reclaims sibling Paths at independent output-port process closures'() {
        given:
        /* FileOutParam.getOutChannel() is a DataflowWriteChannel in
         * Nextflow; use the real channel shape so this fixture exercises
         * Path-to-port resolution instead of Spock's incompatible-return fallback. */
        def fastChannel = new DataflowBroadcast()
        def slowChannel = new DataflowBroadcast()
        def fastParam = fileOutParam(fastChannel)
        def slowParam = fileOutParam(slowChannel)
        def producer = legacyProcess('SOURCE', fastParam, slowParam)
        def fastConsumer = process('FAST')
        def slowConsumer = process('SLOW')

        def fastPort = new GcProcessGraph.OutputPort(producer, fastChannel)
        def slowPort = new GcProcessGraph.OutputPort(producer, slowChannel)
        def graph = portGraph([(fastPort): [fastConsumer], (slowPort): [slowConsumer]])
        def trace = []
        def traceSink = { String event, String detail ->
            trace.add("${event}\t${detail}".toString())
        } as BiConsumer<String,String>
        def registry = new GcArtifactRegistry(graph, null, GcMode.PROCESS, traceSink)

        def workDir = Files.createDirectories(tempDir.resolve('process-sibling-ports'))
        def fastArtifact = Files.writeString(workDir.resolve('fast.txt'), 'fast')
        def slowArtifact = Files.writeString(workDir.resolve('slow.txt'), 'slow')
        def task = legacyTask(producer, workDir, outputs: [(fastParam): fastArtifact, (slowParam): slowArtifact])

        when:
        def update = registry.onTaskComplete(task)
        registry.onProcessTerminated(producer)
        def fastDeleted = registry.onProcessTerminated(fastConsumer)

        then:
        update.tracked as Set == ([fastArtifact, slowArtifact] as Set)
        trace.any { it.startsWith("ARTIFACT_ROUTE\t${fastArtifact}\t${fastPort}\tDIRECT\t") && it.contains('\tFAST\tfalse') }
        trace.any { it.startsWith("ARTIFACT_ROUTE\t${slowArtifact}\t${slowPort}\tDIRECT\t") && it.contains('\tSLOW\tfalse') }
        trace.any { it.startsWith("OUTPUT_PORT_CLOSED\t${fastPort}\tDIRECT\tFAST\tfalse") }
        registry.isOutputPortClosed(fastPort)
        !registry.isOutputPortClosed(slowPort)
        fastDeleted*.path == [fastArtifact]
        !Files.exists(fastArtifact)
        Files.exists(slowArtifact)

        when:
        def slowDeleted = registry.onProcessTerminated(slowConsumer)

        then:
        trace.any { it.startsWith("OUTPUT_PORT_CLOSED\t${slowPort}\tDIRECT\tSLOW\tfalse") }
        registry.isOutputPortClosed(slowPort)
        slowDeleted*.path == [slowArtifact]
        !Files.exists(slowArtifact)
    }

    def 'closes fan-out, producer-after-consumer, and terminal output ports only at their true closure boundary'() {
        given:
        def producer = process('SOURCE')
        def fast = process('FAST')
        def slow = process('SLOW')
        def fanoutPort = new GcProcessGraph.OutputPort(producer, new Object())
        def terminalPort = new GcProcessGraph.OutputPort(producer, new Object())
        def graph = portGraph([(fanoutPort): [fast, slow], (terminalPort): []])
        def registry = new GcArtifactRegistry(graph, null, GcMode.PROCESS)

        when: 'consumers terminate before producer, and only one fan-out consumer finishes first'
        registry.onProcessTerminated(fast)
        then:
        !registry.isOutputPortClosed(fanoutPort)

        when: 'second fan-out consumer terminates before producer'
        registry.onProcessTerminated(slow)
        then:
        !registry.isOutputPortClosed(fanoutPort)

        when: 'producer terminates last'
        registry.onProcessTerminated(producer)
        then:
        registry.isOutputPortClosed(fanoutPort)
        !registry.isOutputPortClosed(terminalPort)
    }

    def 'typed output Paths reach their exact port only when the output value can be enumerated'() {
        given:
        def channel = new DataflowBroadcast()
        def siblingChannel = new DataflowBroadcast()
        def output = Mock(ProcessOutput) { getOutChannel() >> channel }
        def producer = typedProcess('TYPED_SOURCE', [output])
        def consumer = process('TYPED_CONSUMER')
        def siblingConsumer = process('SIBLING_CONSUMER')
        def port = new GcProcessGraph.OutputPort(producer, channel)
        def siblingPort = new GcProcessGraph.OutputPort(producer, siblingChannel)
        def registry = new GcArtifactRegistry(portGraph([(port): [consumer], (siblingPort): [siblingConsumer]]), null, GcMode.PROCESS)
        def workDir = Files.createDirectories(tempDir.resolve("typed-${label}"))
        def artifact = Files.writeString(workDir.resolve('reads.txt'), 'reads')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>, [:], [(output): wrap(artifact)])

        when:
        registry.onTaskComplete(task)
        registry.onProcessTerminated(producer)
        def deleted = registry.onProcessTerminated(consumer)

        then:
        (deleted*.path == [artifact]) == releasedAtPortClosure
        Files.exists(artifact) == !releasedAtPortClosure

        where:
        label    | wrap                                                                   | releasedAtPortClosure
        'record' | { Path p -> new RecordMap([sample: 's1', reads: [p], meta: [id: 1]]) } | true
        'opaque' | { Path p -> new Expando(reads: p) }                                    | false
    }

    def 'a typed relay keeps its re-emitted upstream Path live until the relayed demand completes'() {
        given:
        def sourceOutput = Mock(ProcessOutput) { getOutChannel() >> new DataflowBroadcast() }
        def relayOutput = Mock(ProcessOutput) { getOutChannel() >> new DataflowBroadcast() }
        def topic = Mock(ProcessTopic) { getChannel() >> new DataflowBroadcast() }
        def producer = typedProcess('TYPED_SOURCE', [sourceOutput])
        def relay = typedProcess('TYPED_RELAY', [relayOutput], viaTopic ? [topic] : [])
        def reader = typedProcess('TYPED_READER', [])
        def sourcePort = new GcProcessGraph.OutputPort(producer, sourceOutput.outChannel)
        def relayPort = new GcProcessGraph.OutputPort(relay, relayOutput.outChannel)
        def topicPort = new GcProcessGraph.OutputPort(relay, topic.channel)
        def ports = [(sourcePort): [relay], (relayPort): [reader]]
        if( viaTopic )
            ports.put(topicPort, [])
        def session = Mock(Session) { isSuccess() >> true }
        def registry = new GcArtifactRegistry(portGraph(ports, [topicPort] as Set), session, GcMode.ARTIFACT)

        def sourceWork = Files.createDirectories(tempDir.resolve("relay-source-${label}"))
        def source = Files.writeString(sourceWork.resolve('source.txt'), 'source')
        def sourceTask = successfulTask(producer, sourceWork, [source] as Set<Path>, [:], [(sourceOutput): source])

        /* Nextflow resolves a re-emitted typed input to its upstream Path, or on
         * 26.04.0 to a TaskPath wrapping it, and leaves it out of the relay's
         * output files. A Path inside a map or record input is not staged and
         * reaches the relay only through its task inputs. */
        def relayWork = Files.createDirectories(tempDir.resolve("relay-${label}"))
        def relayTask = successfulTask(relay, relayWork, [] as Set<Path>,
            staged ? ['source.txt': source] : [:],
            [(relayOutput): relayed(source)],
            staged ? [:] : [meta: new RecordMap([sample: 's1', reads: source])])

        def readerWork = Files.createDirectories(tempDir.resolve("relay-reader-${label}"))
        def readerTask = successfulTask(reader, readerWork, [] as Set<Path>, viaTopic ? [:] : ['source.txt': source])

        when:
        registry.onTaskComplete(sourceTask)
        registry.onTaskPending(relayTask)
        def relayUpdate = registry.onTaskComplete(relayTask)

        then:
        relayUpdate.deletions.empty
        Files.exists(source)

        when:
        registry.onTaskPending(readerTask)
        def readerUpdate = registry.onTaskComplete(readerTask)
        def flowDeletions = registry.onFlowComplete()

        then:
        (readerUpdate.deletions*.path == [source]) == !viaTopic
        (flowDeletions*.path == [source]) == viaTopic
        !Files.exists(source)

        where:
        label      | viaTopic | staged | relayed
        'output'   | false    | true   | { Path p -> new RecordMap([sample: 's1', reads: [p]]) }
        'topic'    | true     | true   | { Path p -> 'done' }
        'TaskPath' | false    | true   | { Path p -> new TaskPath(p, 'source.txt') }
        'unstaged' | false    | false  | { Path p -> new RecordMap([sample: 's1', reads: [p]]) }
    }

    def 'successful flow completion is a final coarse seal even if process closure was not observed'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def session = Mock(Session) {
            isSuccess() >> true
        }
        def registry = new GcArtifactRegistry(graph, session, GcMode.PROCESS)
        def workDir = Files.createDirectories(tempDir.resolve('flow-seal'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)

        when:
        def update = registry.onTaskComplete(task)
        def deletions = registry.onFlowComplete()

        then:
        update.tracked == [artifact]
        deletions*.path == [artifact]
        deletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(artifact)
    }


    def 'waits for successful flow completion when demand requires the global seal'() {
        given:
        def producer = process('PRODUCER')
        def session = Mock(Session) {
            isSuccess() >> true
        }
        def registry = new GcArtifactRegistry(globalSealGraph(producer), session, mode)
        def workDir = Files.createDirectories(tempDir.resolve("${mode.configValue}-global-seal"))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)

        when:
        def update = registry.onTaskComplete(task)
        def processClosed = registry.onDependencyClosed(producer)

        then:
        update.tracked == [artifact]
        processClosed.empty
        Files.exists(artifact)

        when:
        def flowDeletions = registry.onFlowComplete()

        then:
        flowDeletions*.path == [artifact]
        flowDeletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(artifact)

        where:
        mode << [GcMode.PROCESS, GcMode.ARTIFACT]
    }


    def 'artifact output-port resolver failure falls back to process liveness when retention does not depend on it'() {
        given:
        def legacyConfig = Mock(ProcessConfigV1) {
            getOutputs() >> { throw new IllegalStateException('broken output provenance') }
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'PRODUCER'
            getConfig() >> legacyConfig
        }
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph, null, GcMode.ARTIFACT)
        def workDir = Files.createDirectories(tempDir.resolve('artifact-port-error'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = legacyTask(producer, workDir, outputs: [(Mock(FileOutParam)): artifact])

        when:
        def update = registry.onTaskComplete(task)
        def deletions = registry.onDependencyClosed(producer)

        then:
        update.tracked == [artifact]
        update.deletions.empty
        deletions*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(artifact)
    }

    def 'workflow retention resolver failure remains conservative instead of becoming a liveness fallback'() {
        given:
        def legacyConfig = Mock(ProcessConfigV1) {
            getOutputs() >> { throw new IllegalStateException('broken workflow provenance') }
        }
        def producer = Mock(TaskProcessor) {
            getName() >> 'PRODUCER'
            getConfig() >> legacyConfig
        }
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def session = Mock(Session) {
            isSuccess() >> true
        }
        def registry = new GcArtifactRegistry(graph, session, GcMode.ARTIFACT)
        registry.setWorkflowOutputPorts(graph.outputPortsOf(producer), true)
        def workDir = Files.createDirectories(tempDir.resolve('workflow-port-error'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = legacyTask(producer, workDir, outputs: [(Mock(FileOutParam)): artifact])

        when:
        def update = registry.onTaskComplete(task)
        def processClosed = registry.onDependencyClosed(producer)
        def flowDeletions = registry.onFlowComplete()

        then:
        update.keepReason == GcArtifactRegistry.KEEP_WORKFLOW_OUTPUT
        update.tracked.empty
        processClosed.empty
        flowDeletions.empty
        Files.exists(artifact)
    }


    def 'artifact pass-through without exact port provenance uses coarse process fallback instead of permanent retention'() {
        given:
        def producer = process('PRODUCER')
        def relay = process('RELAY')
        def graph = graph([[producer, relay]])
        def session = Mock(Session) {
            isSuccess() >> true
        }
        def registry = new GcArtifactRegistry(graph, session, GcMode.ARTIFACT)

        def producerWork = Files.createDirectories(tempDir.resolve('artifact-pass-source'))
        def source = Files.writeString(producerWork.resolve('source.txt'), 'source')
        def producerTask = successfulTask(producer, producerWork, [source] as Set<Path>)

        def relayWork = Files.createDirectories(tempDir.resolve('artifact-pass-relay'))
        def staged = relayWork.resolve('source.txt')
        Files.createSymbolicLink(staged, source)
        def relayTask = successfulTask(
            relay,
            relayWork,
            [staged] as Set<Path>,
            ['source.txt': source]
        )

        when:
        def producerUpdate = registry.onTaskComplete(producerTask)
        registry.onTaskPending(relayTask)
        def producerClosed = registry.onDependencyClosed(producer)
        def relayUpdate = registry.onTaskComplete(relayTask)
        def relayClosed = registry.onDependencyClosed(relay)

        then:
        producerUpdate.tracked == [source]
        producerClosed.empty
        relayUpdate.deletions.empty
        relayClosed*.path == [source]
        relayClosed*.status == [GcArtifactRegistry.DeleteStatus.DELETED]
        !Files.exists(source)

        when:
        def flowDeletions = registry.onFlowComplete()

        then:
        flowDeletions.empty
    }


    def 'missing artifacts become a terminal missing result without crashing'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def graph = graph([[producer, consumer]])
        def registry = new GcArtifactRegistry(graph)
        def workDir = Files.createDirectories(tempDir.resolve('producer'))
        def artifact = Files.writeString(workDir.resolve('result.txt'), 'result')
        def task = successfulTask(producer, workDir, [artifact] as Set<Path>)
        registry.onTaskComplete(task)
        Files.delete(artifact)

        when:
        def deletions = registry.onDependencyClosed(producer)
        def duplicate = registry.onDependencyClosed(producer)

        then:
        deletions*.status == [GcArtifactRegistry.DeleteStatus.MISSING]
        duplicate.empty
    }

    def 'promotes input holds when a task reports exit success but failed finalization'() {
        given:
        def channel = new groovyx.gpars.dataflow.DataflowQueue()
        def fileParam = fileOutParam(channel)
        def producer = legacyProcess('PRODUCER', fileParam)
        def consumer = legacyProcess('CONSUMER')
        def port = new GcProcessGraph.OutputPort(producer, channel)
        def registry = new GcArtifactRegistry(portGraph([(port): [consumer]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('failed-finalization-prod'))
        def consDir = Files.createDirectories(tempDir.resolve('failed-finalization-cons'))
        def artifact = Files.writeString(prodDir.resolve('input.txt'), 'payload')
        def prodTask = legacyTask(producer, prodDir, outputs: [(fileParam): artifact])
        def failedZeroExit = legacyTask(consumer, consDir, inputFiles: ['input.txt': artifact], isFailed: true, name: 'CONSUMER (1)')

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(failedZeroExit)
        def update = registry.onTaskComplete(failedZeroExit)

        then:
        update.keepReason == GcArtifactRegistry.KEEP_UNKNOWN
        update.held == [artifact]
        update.deletions.empty
        Files.exists(artifact)
    }

    def 'coarse process fallback still waits for downstream pass-through demands'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def relayChan = new groovyx.gpars.dataflow.DataflowQueue()
        def relayParam = fileOutParam(relayChan)
        def producer = process('PRODUCER')
        def relay = legacyProcess('RELAY', relayParam)
        def consumer = legacyProcess('CONSUMER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def relayPort = new GcProcessGraph.OutputPort(relay, relayChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [relay], (relayPort): [consumer]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('fallback-relay-prod'))
        def relayDir = Files.createDirectories(tempDir.resolve('fallback-relay-cons'))
        def artifact = Files.writeString(prodDir.resolve('item.txt'), 'item')
        /* Typed-flag task without ProcessConfigV2 yields null outputPortsByPath -> processFallback = true. */
        def prodTask = successfulTask(producer, prodDir, [artifact] as Set<Path>)
        def relayTask = legacyTask(relay, relayDir, outputs: [(relayParam): relayDir.resolve('item.txt')], inputFiles: ['item.txt': artifact])

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(relayTask)
        registry.onTaskComplete(relayTask)
        def afterProducerDepClosed = registry.onDependencyClosed(producer)

        then:
        afterProducerDepClosed.empty
        Files.exists(artifact)

        when:
        def afterRelayClosed = registry.onOutputClosed(relayPort)

        then:
        afterRelayClosed*.path == [artifact]
        !Files.exists(artifact)
    }

    def 'process fallback on a producer with a FALLBACK port waits for global flow seal'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def port = new GcProcessGraph.OutputPort(producer, new Object())
        def graph = portGraph([(port): [consumer]], [] as Set, [(port): GcProcessGraph.PortRouteKind.FALLBACK])
        def session = Mock(Session) {
            isSuccess() >> true
        }
        def registry = new GcArtifactRegistry(graph, session, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('fallback-port-global-seal'))
        def artifact = Files.writeString(prodDir.resolve('item.txt'), 'item')
        def prodTask = successfulTask(producer, prodDir, [artifact] as Set<Path>)

        when:
        registry.onTaskComplete(prodTask)
        def afterDepClosed = registry.onDependencyClosed(producer)

        then:
        afterDepClosed.empty
        Files.exists(artifact)

        when:
        def afterFlowComplete = registry.onFlowComplete()

        then:
        afterFlowComplete*.path == [artifact]
        !Files.exists(artifact)
    }

    def 'detects intra-task symlink alias when workDir itself lies behind a symlink'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def registry = new GcArtifactRegistry(graph([[producer, consumer]]), null, GcMode.ARTIFACT)
        def realRoot = Files.createDirectories(tempDir.resolve('real-work'))
        def symRoot = Files.createSymbolicLink(tempDir.resolve('sym-work'), realRoot)
        def taskDir = Files.createDirectories(symRoot.resolve('task1'))
        def realDir = Files.createDirectories(taskDir.resolve('real'))
        def item = Files.writeString(realDir.resolve('item.txt'), 'payload')
        def independent = Files.writeString(taskDir.resolve('independent.txt'), 'free')
        def linkdir = Files.createSymbolicLink(taskDir.resolve('linkdir'), Path.of('real'))
        def task = successfulTask(producer, taskDir, [linkdir, item, independent] as Set<Path>)

        when:
        def update = registry.onTaskComplete(task)
        def deletions = registry.onDependencyClosed(producer)

        then:
        update.tracked == [independent]
        deletions*.path == [independent]
        Files.exists(item, java.nio.file.LinkOption.NOFOLLOW_LINKS)
        Files.isSymbolicLink(linkdir)
        !Files.exists(independent, java.nio.file.LinkOption.NOFOLLOW_LINKS)
    }

    def 'blocks parent directory deletion while a descendant child path has an active task hold'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def dirConsumer = legacyProcess('DIR_CONSUMER')
        def childConsumer = legacyProcess('CHILD_CONSUMER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def prodDir = Files.createDirectories(tempDir.resolve('child-hold-prod'))
        def bundle = Files.createDirectories(prodDir.resolve('bundle'))
        def child = Files.writeString(bundle.resolve('item.txt'), 'child-payload')
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): bundle])
        def dirTask = legacyTask(dirConsumer, Files.createDirectories(tempDir.resolve('child-hold-dir')), inputFiles: ['bundle': bundle])
        def childTask = legacyTask(childConsumer, Files.createDirectories(tempDir.resolve('child-hold-child')), inputFiles: ['item.txt': child])
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [dirConsumer, childConsumer]]), null, GcMode.ARTIFACT)

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(childTask)
        registry.onTaskPending(dirTask)
        registry.onTaskComplete(dirTask)
        def afterPortClosed = registry.onOutputClosed(prodPort)

        then:
        afterPortClosed.empty
        Files.exists(child)

        when:
        def afterChildComplete = registry.onTaskComplete(childTask)

        then:
        afterChildComplete.deletions*.path == [bundle]
        !Files.exists(bundle)
    }

    def 'retains upstream symlink backing artifact even when consumer finishes before producer onTaskComplete'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def linkMaker = legacyProcess('LINK_MAKER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [linkMaker]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('symlink-order-prod'))
        def consDir = Files.createDirectories(tempDir.resolve('symlink-order-cons'))
        def source = Files.writeString(prodDir.resolve('source.txt'), 'backing')
        def alias = Files.createSymbolicLink(consDir.resolve('alias.txt'), source)
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): source])
        def linkTask = successfulTask(linkMaker, consDir, [alias] as Set<Path>, ['source.txt': source])

        when:
        registry.onTaskPending(linkTask)
        registry.onTaskComplete(linkTask)
        registry.onTaskComplete(prodTask)
        def afterPortClosed = registry.onOutputClosed(prodPort)

        then:
        afterPortClosed.empty
        Files.exists(source, java.nio.file.LinkOption.NOFOLLOW_LINKS)
    }

    def 'ignores duplicate completion and late pending holds for an already-completed task'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def consumer1 = legacyProcess('CONSUMER_1')
        def consumer2 = legacyProcess('CONSUMER_2')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [consumer1, consumer2]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('late-pending-prod'))
        def consDir = Files.createDirectories(tempDir.resolve('late-pending-cons'))
        def artifact = Files.writeString(prodDir.resolve('item.txt'), 'payload')
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): artifact])
        def consTask = legacyTask(consumer1, consDir, inputFiles: ['item.txt': artifact], id: nextflow.processor.TaskId.of(42))

        when:
        registry.onTaskComplete(prodTask)
        def firstComplete = registry.onTaskComplete(consTask)
        def duplicateComplete = registry.onTaskComplete(consTask)
        registry.onTaskPending(consTask)

        then:
        firstComplete.deletions.empty
        duplicateComplete.deletions.empty
        Files.exists(artifact)

        when:
        /* If late onTaskPending had created an unreleasable hold, closing prodPort would not delete artifact. */
        def afterPortClosed = registry.onOutputClosed(prodPort)

        then:
        afterPortClosed*.path == [artifact]
        !Files.exists(artifact)
    }

    def 'retains intra-task sibling output aliased by a symlink inside a directory output'() {
        given:
        def producer = process('PRODUCER')
        def consumer = process('CONSUMER')
        def registry = new GcArtifactRegistry(graph([[producer, consumer]]), null, GcMode.ARTIFACT)
        def workDir = Files.createDirectories(tempDir.resolve('dir-symlink-sibling'))
        def data = Files.writeString(workDir.resolve('data.txt'), 'payload')
        def independent = Files.writeString(workDir.resolve('independent.txt'), 'free')
        def bundle = Files.createDirectories(workDir.resolve('bundle'))
        Files.createSymbolicLink(bundle.resolve('link.txt'), Path.of('../data.txt'))
        def task = successfulTask(producer, workDir, [bundle, data, independent] as Set<Path>)

        when:
        def update = registry.onTaskComplete(task)
        def deletions = registry.onDependencyClosed(producer)

        then:
        update.tracked == [independent]
        deletions*.path == [independent]
        Files.exists(data, java.nio.file.LinkOption.NOFOLLOW_LINKS)
        Files.exists(bundle, java.nio.file.LinkOption.NOFOLLOW_LINKS)
        !Files.exists(independent, java.nio.file.LinkOption.NOFOLLOW_LINKS)
    }

    def 'retains input sources conservatively when a directory output cannot be scanned completely'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def packager = legacyProcess('PACKAGER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [packager]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve("unreadable-dir-prod-${viaSymlink}"))
        def packDir = Files.createDirectories(tempDir.resolve("unreadable-dir-pack-${viaSymlink}"))
        def source = Files.writeString(prodDir.resolve('source.txt'), 'payload')
        def realDir = Files.createDirectories(packDir.resolve(viaSymlink ? 'run_dir' : 'bundle'))
        def declaredOutput = viaSymlink
            ? Files.createSymbolicLink(packDir.resolve('final'), Path.of('run_dir'))
            : realDir
        def locked = Files.createDirectories(realDir.resolve('locked'))
        Files.writeString(locked.resolve('hidden.txt'), 'secret')
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): source])
        def packTask = successfulTask(packager, packDir, [declaredOutput] as Set<Path>, ['source.txt': source])
        locked.toFile().setReadable(false, false)
        locked.toFile().setExecutable(false, false)

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(packTask)
        registry.onTaskComplete(packTask)
        def afterPortClosed = registry.onOutputClosed(prodPort)

        then:
        afterPortClosed.empty
        Files.exists(source, java.nio.file.LinkOption.NOFOLLOW_LINKS)

        cleanup:
        locked.toFile().setReadable(true, false)
        locked.toFile().setExecutable(true, false)

        where:
        viaSymlink << [false, true]
    }

    @Timeout(5)
    def 'terminates and retains upstream source reached through cyclic local directory symlinks'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def packager = legacyProcess('PACKAGER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [packager]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('cyclic-dir-prod'))
        def packDir = Files.createDirectories(tempDir.resolve('cyclic-dir-pack'))
        def source = Files.writeString(prodDir.resolve('source.txt'), 'payload')
        def dirA = Files.createDirectories(packDir.resolve('a'))
        def dirB = Files.createDirectories(packDir.resolve('b'))
        Files.createSymbolicLink(dirA.resolve('to_b'), Path.of('../b'))
        Files.createSymbolicLink(dirB.resolve('to_a'), Path.of('../a'))
        Files.createSymbolicLink(dirB.resolve('staged.txt'), source)
        def finalLink = Files.createSymbolicLink(packDir.resolve('final'), Path.of('a'))
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): source])
        def packTask = successfulTask(packager, packDir, [finalLink] as Set<Path>, ['staged.txt': source])

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(packTask)
        registry.onTaskComplete(packTask)
        def afterPortClosed = registry.onOutputClosed(prodPort)

        then:
        afterPortClosed.empty
        Files.exists(source, java.nio.file.LinkOption.NOFOLLOW_LINKS)

        cleanup:
        Files.deleteIfExists(finalLink)
        Files.deleteIfExists(dirA.resolve('to_b'))
        Files.deleteIfExists(dirB.resolve('to_a'))
    }

    def 'reclaims upstream input and sibling output when a task produces a large directory (>4096 files)'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def dirChan = new groovyx.gpars.dataflow.DataflowQueue()
        def sibChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def dirParam = fileOutParam(dirChan)
        def sibParam = fileOutParam(sibChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def packager = legacyProcess('PACKAGER', dirParam, sibParam)
        def consumer = legacyProcess('CONSUMER')
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def dirPort = new GcProcessGraph.OutputPort(packager, dirChan)
        def sibPort = new GcProcessGraph.OutputPort(packager, sibChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): [packager], (dirPort): [consumer], (sibPort): [consumer]]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('large-dir-prod'))
        def packDir = Files.createDirectories(tempDir.resolve('large-dir-pack'))
        def source = Files.writeString(prodDir.resolve('source.txt'), 'payload')
        def bigDir = Files.createDirectories(packDir.resolve('big_dir'))
        for( int i = 0; i < 4100; i++ )
            Files.createFile(bigDir.resolve("f${i}.txt"))
        def sibling = Files.writeString(packDir.resolve('sibling.txt'), 'side')
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): source])
        def packTask = legacyTask(packager, packDir, outputs: [(dirParam): bigDir, (sibParam): sibling], inputFiles: ['source.txt': source])

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(packTask)
        def packUpdate = registry.onTaskComplete(packTask)
        def afterDirClosed = registry.onOutputClosed(dirPort)
        def afterSibClosed = registry.onOutputClosed(sibPort)

        then:
        packUpdate.deletions*.path == [source]
        !Files.exists(source)
        packUpdate.tracked as Set == ([bigDir, sibling] as Set)
        afterDirClosed*.path == [bigDir]
        afterSibClosed*.path == [sibling]
        !Files.exists(bigDir)
        !Files.exists(sibling)
    }

    def 'retains artifacts and parent directories across unbound completion guards at flow completion and reclaims when bound'() {
        given:
        def dirChan = new groovyx.gpars.dataflow.DataflowQueue()
        def directChan = new groovyx.gpars.dataflow.DataflowQueue()
        def relayChan = new groovyx.gpars.dataflow.DataflowQueue()
        def directGuard = new groovyx.gpars.dataflow.DataflowVariable()
        def relayGuard = new groovyx.gpars.dataflow.DataflowVariable()
        def dirParam = fileOutParam(dirChan)
        def directParam = fileOutParam(directChan)
        def producer = legacyProcess('PRODUCER', dirParam, directParam)
        def relay = legacyProcess('RELAY', fileOutParam(relayChan))
        def dirPort = new GcProcessGraph.OutputPort(producer, dirChan)
        def directPort = new GcProcessGraph.OutputPort(producer, directChan)
        def relayPort = new GcProcessGraph.OutputPort(relay, relayChan)
        def guards = [(directPort): ([directGuard] as Set), (relayPort): ([relayGuard] as Set)]
        def routeKinds = [
            (dirPort): GcProcessGraph.PortRouteKind.DIRECT,
            (directPort): GcProcessGraph.PortRouteKind.FALLBACK,
            (relayPort): GcProcessGraph.PortRouteKind.FALLBACK
        ]
        def graph = portGraph([(dirPort): [relay], (directPort): [], (relayPort): []], [] as Set, routeKinds, guards)
        def session = Mock(Session) { isSuccess() >> true }
        def registry = new GcArtifactRegistry(graph, session, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('guard-prod'))
        def relayDir = Files.createDirectories(tempDir.resolve('guard-relay'))
        def outDir = Files.createDirectories(prodDir.resolve('bundle'))
        def nested = Files.writeString(outDir.resolve('nested.txt'), 'nested')
        def directFile = Files.writeString(prodDir.resolve('direct.txt'), 'direct')
        def prodTask = legacyTask(producer, prodDir, outputs: [(dirParam): outDir, (directParam): directFile])
        /* Relay stages nested.txt inside outDir and has opaque output mapping so addCoarseLifecycleHold runs. */
        def relayTask = Mock(TaskRun) {
            getId() >> null
            getName() >> 'RELAY (1)'
            getProcessor() >> relay
            getCached() >> false
            isSuccess() >> true
            isFailed() >> false
            getWorkDir() >> relayDir
            getTargetDir() >> relayDir
            getInputFilesMap() >> ['nested.txt': nested]
            getOutputFilesNames() >> ['nested.txt']
            getOutputsByType(FileOutParam) >> { throw new RuntimeException('inexact') }
            getOutputs() >> Collections.emptyMap()
            hasTypedInputsOutputs() >> false
            getConfig() >> Mock(TaskConfig) { getPublishDir() >> Collections.emptyList() }
        }

        when:
        registry.onTaskComplete(prodTask)
        registry.onTaskPending(relayTask)
        registry.onTaskComplete(relayTask)
        def whileUnbound = registry.onFlowComplete()

        then:
        whileUnbound.empty
        Files.exists(directFile)
        Files.exists(outDir)
        Files.exists(nested)

        when:
        directGuard.bind('done')
        relayGuard.bind('done')
        def afterBound = registry.onFlowComplete()

        then:
        afterBound*.path as Set == ([directFile, outDir] as Set)
        !Files.exists(directFile)
        !Files.exists(outDir)
    }

    def 'keeps task output when .exitcode cannot be removed before deletion'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def registry = new GcArtifactRegistry(portGraph([(prodPort): []]), null, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve('exitcode-blocked-prod'))
        def exitDir = Files.createDirectories(prodDir.resolve(TaskRun.CMD_EXIT))
        Files.writeString(exitDir.resolve('blocker.txt'), 'blocks deleteIfExists')
        def output = Files.writeString(prodDir.resolve('out.txt'), 'payload')
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): output])

        when:
        def update = registry.onTaskComplete(prodTask)

        then:
        update.deletions.size() == 1
        update.deletions[0].status == GcArtifactRegistry.DeleteStatus.FAILED
        Files.exists(output, java.nio.file.LinkOption.NOFOLLOW_LINKS)
    }

    def 'defers saveAs publication reconciliation for link-family publishDir targeting /fusion/s3/ path'() {
        given:
        def prodChan = new groovyx.gpars.dataflow.DataflowQueue()
        def prodParam = fileOutParam(prodChan)
        def producer = legacyProcess('PRODUCER', prodParam)
        def prodPort = new GcProcessGraph.OutputPort(producer, prodChan)
        def session = Mock(Session) { isSuccess() >> true }
        def registry = new GcArtifactRegistry(portGraph([(prodPort): []]), session, GcMode.ARTIFACT)
        def prodDir = Files.createDirectories(tempDir.resolve("fusion-publish-${mode.name().toLowerCase()}-${targetDir.nameCount}"))
        def artifact = Files.writeString(prodDir.resolve('result.txt'), 'payload')
        def saveAsFn = { String name -> name }
        def directive = Mock(PublishDir) {
            isEnabled() >> true
            getPattern() >> null
            getSaveAs() >> { saveAsFn }
            getMode() >> mode
            getPath() >> targetDir
            isFailOnError() >> true
        }
        def prodTask = legacyTask(producer, prodDir, outputs: [(prodParam): artifact], publishDirs: [directive])

        when:
        def update = registry.onTaskComplete(prodTask)

        then:
        update.deletions.empty
        Files.exists(artifact, java.nio.file.LinkOption.NOFOLLOW_LINKS)

        when:
        def onFlowDone = registry.onFlowComplete()

        then:
        onFlowDone*.path == [artifact]
        !Files.exists(artifact, java.nio.file.LinkOption.NOFOLLOW_LINKS)

        where:
        [mode, targetDir] << [
            [PublishDir.Mode.LINK, PublishDir.Mode.SYMLINK, PublishDir.Mode.RELLINK],
            [Path.of('/fusion/s3/my-bucket/results'), Path.of('/fusion/s3')]
        ].combinations()
    }

    private FileOutParam fileOutParam(Object channel) {
        return Mock(FileOutParam) {
            getOutChannel() >> channel
        }
    }

    private TaskProcessor legacyProcess(String name, FileOutParam... params) {
        def outputs = new OutputsList()
        params.each { outputs.add(it) }
        def legacyConfig = Mock(ProcessConfigV1) {
            getOutputs() >> outputs
            getInputs() >> new nextflow.script.params.InputsList()
        }
        return Mock(TaskProcessor) {
            getName() >> name
            getConfig() >> legacyConfig
        }
    }

    private TaskRun legacyTask(Map opts=[:], TaskProcessor process, Path workDir) {
        def publishDirs = (opts.publishDirs ?: Collections.emptyList()) as List<PublishDir>
        def taskConfig = Mock(TaskConfig) {
            getPublishDir() >> publishDirs
        }
        def fileOutputs = opts.outputs ?: Collections.emptyMap()
        def stagedInputs = opts.inputFiles ?: Collections.emptyMap()
        def failed = Boolean.TRUE.equals(opts.isFailed)
        def taskId = opts.id
        def taskName = opts.name ?: process.name
        return Mock(TaskRun) {
            getId() >> taskId
            getProcessor() >> process
            getCached() >> false
            isSuccess() >> true
            isFailed() >> failed
            getWorkDir() >> workDir
            getTargetDir() >> workDir
            hasTypedInputsOutputs() >> false
            getOutputsByType(FileOutParam) >> fileOutputs
            getOutputs() >> Collections.emptyMap()
            getInputFilesMap() >> stagedInputs
            getInputs() >> Collections.emptyMap()
            getConfig() >> taskConfig
            getName() >> taskName
        }
    }

    private TaskProcessor process(String name) {
        return Mock(TaskProcessor) {
            getName() >> name
        }
    }

    private TaskProcessor typedProcess(String name, List<ProcessOutput> outputs, List<ProcessTopic> topics=[]) {
        def outputsDef = Mock(ProcessOutputsDef) {
            getParams() >> outputs
            getTopics() >> topics
        }
        def config = Mock(ProcessConfigV2) { getOutputs() >> outputsDef }
        return Mock(TaskProcessor) {
            getName() >> name
            getConfig() >> config
        }
    }

    private TaskRun successfulTask(
        TaskProcessor process,
        Path workDir,
        Set<Path> outputs,
        Map<String,Path> inputFiles=Collections.emptyMap(),
        Map<Object,Object> typedOutputs=Collections.emptyMap(),
        Map<Object,Object> inputs=Collections.emptyMap()
    ) {
        def config = Mock(TaskConfig) {
            getPublishDir() >> Collections.emptyList()
        }
        return Mock(TaskRun) {
            getProcessor() >> process
            getCached() >> false
            isSuccess() >> true
            getWorkDir() >> workDir
            getTargetDir() >> workDir
            hasTypedInputsOutputs() >> true
            getOutputs() >> typedOutputs
            getOutputFiles() >> outputs
            getInputFilesMap() >> inputFiles
            getInputs() >> inputs
            getConfig() >> config
            getName() >> process.name
        }
    }

    private static GcProcessGraph graph(List<List<TaskProcessor>> edges) {
        def downstreamByProducer = new IdentityHashMap<TaskProcessor, List<TaskProcessor>>()
        edges.flatten().each { TaskProcessor process ->
            downstreamByProducer.computeIfAbsent(process) { [] }
        }
        edges.each { pair ->
            downstreamByProducer.get(pair[0]).add(pair[1])
        }

        /* Unit tests construct the process projection directly rather than through
         * a real Nextflow DAG. Give each synthetic producer one output port so the
         * coarse lifecycle boundary matches the represented process edge instead
         * of looking like declaration-opaque global demand. */
        def portConsumers = new LinkedHashMap<GcProcessGraph.OutputPort, List<TaskProcessor>>()
        downstreamByProducer.each { TaskProcessor producer, List<TaskProcessor> downstream ->
            portConsumers.put(new GcProcessGraph.OutputPort(producer, new Object()), downstream)
        }
        return portGraph(portConsumers)
    }

    /** Process projection from explicit output ports; global-seal ports are FALLBACK routes. */
    private static GcProcessGraph portGraph(
        Map<GcProcessGraph.OutputPort, List<TaskProcessor>> portConsumers,
        Set<GcProcessGraph.OutputPort> globalSealPorts=[] as Set,
        Map<GcProcessGraph.OutputPort, GcProcessGraph.PortRouteKind> routeKindOverrides=Collections.emptyMap(),
        Map<GcProcessGraph.OutputPort, Set<groovyx.gpars.dataflow.expression.DataflowExpression>> completionGuards=Collections.emptyMap()
    ) {
        def consumers = new IdentityHashMap<TaskProcessor,Set<TaskProcessor>>()
        def producers = new IdentityHashMap<TaskProcessor,Set<TaskProcessor>>()
        def outputPorts = new IdentityHashMap<TaskProcessor,Set<GcProcessGraph.OutputPort>>()
        def inputPorts = new IdentityHashMap<TaskProcessor,Set<GcProcessGraph.OutputPort>>()
        def consumersByPort = new LinkedHashMap<GcProcessGraph.OutputPort,Set<TaskProcessor>>()
        def routeKinds = new LinkedHashMap<GcProcessGraph.OutputPort,GcProcessGraph.PortRouteKind>()
        def runtimeClosure = new LinkedHashMap<GcProcessGraph.OutputPort,Set<groovyx.gpars.dataflow.operator.DataflowProcessor>>()
        def register = { TaskProcessor process ->
            if( !consumers.containsKey(process) ) {
                consumers.put(process, identityProcessSet())
                producers.put(process, identityProcessSet())
                outputPorts.put(process, new LinkedHashSet<GcProcessGraph.OutputPort>())
                inputPorts.put(process, new LinkedHashSet<GcProcessGraph.OutputPort>())
            }
        }

        portConsumers.each { GcProcessGraph.OutputPort port, List<TaskProcessor> downstream ->
            register(port.producer)
            outputPorts.get(port.producer).add(port)
            consumersByPort.put(port, identityProcessSet(downstream))
            routeKinds.put(port, routeKindOverrides.get(port) ?: (globalSealPorts.contains(port)
                ? GcProcessGraph.PortRouteKind.FALLBACK
                : downstream.isEmpty() ? GcProcessGraph.PortRouteKind.TERMINAL : GcProcessGraph.PortRouteKind.DIRECT))
            runtimeClosure.put(port, Collections.emptySet())
            downstream.each { TaskProcessor consumer ->
                register(consumer)
                consumers.get(port.producer).add(consumer)
                producers.get(consumer).add(port.producer)
                inputPorts.get(consumer).add(port)
            }
        }

        return new GcProcessGraph(
            consumers,
            producers,
            outputPorts,
            consumersByPort,
            inputPorts,
            routeKinds,
            runtimeClosure,
            new LinkedHashSet<GcProcessGraph.OutputPort>(globalSealPorts.findAll { consumersByPort.containsKey(it) }),
            Collections.emptySet(),
            completionGuards
        )
    }

    private static GcProcessGraph globalSealGraph(TaskProcessor process) {
        def port = new GcProcessGraph.OutputPort(process, new Object())
        return portGraph([(port): []], [port] as Set)
    }


    private static Set<TaskProcessor> identityProcessSet(Collection<TaskProcessor> values=Collections.emptyList()) {
        def result = Collections.newSetFromMap(new IdentityHashMap<TaskProcessor,Boolean>())
        result.addAll(values)
        return result
    }
}

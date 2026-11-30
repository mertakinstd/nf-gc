package mertakinstd.plugin

import groovyx.gpars.dataflow.DataflowBroadcast
import nextflow.Session
import nextflow.exception.ScriptRuntimeException
import nextflow.script.ChannelOut
import nextflow.script.WorkflowDef
import spock.lang.Specification

/**
 * A false "no workflow outputs" would let declared workflow outputs be
 * reclaimed, so each runtime surface yields either the exact channels or an
 * unresolved result.
 */
class GcWorkflowOutputsTest extends Specification {

    def 'resolves workflow-output channels from the session on Nextflow 26.04'() {
        given:
        def channel = new DataflowBroadcast()
        def session = Mock(Session) { getOutputs() >> [results: channel] }

        expect:
        GcWorkflowOutputs.of(session).channels == [channel]
    }

    def 'resolves workflow-output channels from the entry workflow on Nextflow 26.10'() {
        given:
        def channel = new DataflowBroadcast()
        def entry = Mock(WorkflowDef) { getOut() >> new ChannelOut([channel]) }

        expect:
        GcWorkflowOutputs.ofEntryFlow(entry).channels == [channel]
    }

    def 'an entry workflow that declares no output resolves to no channels'() {
        given:
        def entry = Mock(WorkflowDef) {
            getOut() >> { throw new ScriptRuntimeException("Workflow 'main' doesn't declare any output") }
        }

        expect:
        GcWorkflowOutputs.ofEntryFlow(entry).channels.isEmpty()
    }

    def 'a surface that fails to resolve stays unresolved instead of reporting no outputs'() {
        given:
        def session = Mock(Session) { getOutputs() >> { throw new IllegalStateException('broken outputs') } }

        expect:
        !GcWorkflowOutputs.of(session).resolved
    }
}

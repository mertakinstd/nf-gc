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

import java.lang.reflect.InvocationTargetException
import java.util.ArrayList
import java.util.Collection
import java.util.Collections
import java.util.List
import java.util.Map

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.Session
import nextflow.exception.ScriptRuntimeException
import nextflow.script.BaseScript
import nextflow.script.WorkflowDef

/**
 * The run's workflow-output write channels, resolved from whichever surface the
 * running Nextflow exposes. Nextflow 26.04 keeps them in `Session.getOutputs()`;
 * 26.10 removed that method and keeps them on the entry workflow's `out`.
 *
 * An unresolved result means the runtime offers neither surface or resolution
 * failed. Callers must then treat workflow-output provenance as untrusted, since
 * a false "no outputs" would let declared workflow outputs be reclaimed.
 */
@Slf4j
@CompileStatic
@PackageScope
final class GcWorkflowOutputs {

    private static final GcWorkflowOutputs UNRESOLVED = new GcWorkflowOutputs(null)
    private static final String NO_OUTPUTS_MESSAGE = "doesn't declare any output"

    /** Null when unresolved. */
    private final List<Object> channels

    private GcWorkflowOutputs(Collection<?> channels) {
        this.channels = channels == null
            ? null
            : Collections.unmodifiableList(new ArrayList<Object>(channels))
    }

    boolean isResolved() {
        return channels != null
    }

    /** True unless the run is known to declare no workflow output. */
    boolean isPresent() {
        return channels == null || !channels.isEmpty()
    }

    List<Object> getChannels() {
        if( channels == null )
            throw new IllegalStateException('Workflow outputs are unresolved')
        return channels
    }

    static GcWorkflowOutputs of(Session session) {
        if( session == null )
            return UNRESOLVED
        try {
            if( !session.respondsTo('getOutputs').isEmpty() ) {
                final Map outputs = session.getOutputs()
                return new GcWorkflowOutputs(outputs == null ? Collections.emptyList() : outputs.values())
            }

            final BaseScript script = session.getScript()
            if( script != null && !script.respondsTo('getEntryFlow').isEmpty() ) {
                final Object entry = script.getClass().getMethod('getEntryFlow').invoke(script)
                if( entry instanceof WorkflowDef )
                    return new GcWorkflowOutputs(entryFlowOutputs((WorkflowDef)entry))
            }
            log.warn 'nf-gc found no supported workflow-output surface in this Nextflow runtime; task outputs will be kept'
        }
        catch( Throwable e ) {
            final Throwable cause = e instanceof InvocationTargetException && e.cause != null ? e.cause : e
            log.warn 'nf-gc could not resolve workflow outputs; task outputs will be kept', cause
        }
        return UNRESOLVED
    }

    private static Collection<?> entryFlowOutputs(WorkflowDef entry) {
        try {
            return entry.getOut()
        }
        catch( ScriptRuntimeException e ) {
            if( e.message?.contains(NO_OUTPUTS_MESSAGE) )
                return Collections.emptyList()
            throw e
        }
    }
}

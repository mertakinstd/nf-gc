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
import nextflow.config.spec.ConfigOption
import nextflow.config.spec.ConfigScope
import nextflow.config.spec.ScopeName
import nextflow.script.dsl.Description

/**
 * Declares the public nf-gc configuration scope to Nextflow.
 */
@ScopeName(GcConfig.CONFIG_SCOPE)
@Description('Configures nf-gc garbage-collection behavior and run trace output')
@CompileStatic
final class GcConfigScope implements ConfigScope {

    @ConfigOption
    @Description('Garbage-collection dependency policy: artifact or process')
    String gc_mode = GcMode.ARTIFACT.configValue

    @ConfigOption
    @Description('Write a per-run GC event trace TSV (nf-gc-trace-<runName>.tsv)')
    boolean trace = true

    @ConfigOption
    @Description('Optional output directory for the GC trace TSV (defaults to the launch directory)')
    String trace_dir

    GcConfigScope() {}

    GcConfigScope(Map options) {
        final Object modeValue = options?.get(GcConfig.MODE_KEY)
        if( modeValue != null )
            this.gc_mode = modeValue.toString()
    }
}

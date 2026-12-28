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
import java.nio.file.Path
import java.util.regex.Pattern

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import nextflow.Session

/**
 * Resolves nf-gc public configuration from the Nextflow session.
 */
@CompileStatic
final class GcConfig {

    static final String CONFIG_SCOPE = 'nfGc'
    static final String MODE_KEY = 'gc_mode'
    static final String TRACE_KEY = 'trace'
    static final String TRACE_DIR_KEY = 'trace_dir'

    private static final Set<String> KNOWN_KEYS = Set.of(MODE_KEY, TRACE_KEY, TRACE_DIR_KEY)
    private static final Pattern URI_SCHEME = Pattern.compile('^[A-Za-z][A-Za-z0-9+.-]*://.*')

    final GcMode mode
    final boolean modeExplicit
    final boolean trace
    final String traceDir

    @PackageScope
    GcConfig(GcMode mode, boolean modeExplicit=true, boolean trace=false, String traceDir=null) {
        if( mode == null )
            throw new IllegalArgumentException('nf-gc gc_mode must not be null')
        this.mode = mode
        this.modeExplicit = modeExplicit
        this.trace = trace
        this.traceDir = traceDir
    }

    static GcConfig from(Session session) {
        final Object config = session?.config
        if( !(config instanceof Map) )
            return new GcConfig(GcMode.ARTIFACT, false, true, null)

        final Object pluginConfig = ((Map) config).get(CONFIG_SCOPE)
        if( pluginConfig == null )
            return new GcConfig(GcMode.ARTIFACT, false, true, null)

        if( !(pluginConfig instanceof Map) ) {
            throw new IllegalArgumentException(
                "nf-gc config '${CONFIG_SCOPE}' must be a configuration scope"
            )
        }

        final Map scope = (Map) pluginConfig
        for( Object key : scope.keySet() ) {
            final String name = key?.toString()
            if( !KNOWN_KEYS.contains(name) ) {
                throw new IllegalArgumentException(
                    "Unsupported nf-gc option '${CONFIG_SCOPE}.${name}'; expected one of: gc_mode, trace, trace_dir"
                )
            }
        }

        final Object rawMode = scope.get(MODE_KEY)
        final boolean modeExplicit = rawMode != null
        final boolean trace = parseBoolean(scope.get(TRACE_KEY), true, "${CONFIG_SCOPE}.${TRACE_KEY}")
        final String traceDir = parseDir(scope.get(TRACE_DIR_KEY), "${CONFIG_SCOPE}.${TRACE_DIR_KEY}")
        return new GcConfig(GcMode.parse(rawMode), modeExplicit, trace, traceDir)
    }

    private static boolean parseBoolean(Object raw, boolean defaultValue, String optionName) {
        if( raw == null )
            return defaultValue
        if( raw instanceof Boolean )
            return ((Boolean) raw).booleanValue()
        throw new IllegalArgumentException(
            "nf-gc option '${optionName}' must be a boolean (got ${raw.class.simpleName})"
        )
    }

    private static String parseDir(Object raw, String optionName) {
        if( raw == null )
            return null
        if( !(raw instanceof CharSequence) && !(raw instanceof Path) ) {
            throw new IllegalArgumentException(
                "nf-gc option '${optionName}' must be a directory path string (got ${raw.class.simpleName})"
            )
        }
        if( raw instanceof Path && ((Path) raw).fileSystem != FileSystems.default ) {
            throw new IllegalArgumentException(
                "nf-gc option '${optionName}' must be a local filesystem directory path (got '${raw}')"
            )
        }
        final String value = raw.toString().trim()
        if( value.isEmpty() ) {
            throw new IllegalArgumentException(
                "nf-gc option '${optionName}' must not be blank"
            )
        }
        if( URI_SCHEME.matcher(value).matches() ) {
            throw new IllegalArgumentException(
                "nf-gc option '${optionName}' must be a local filesystem directory path (got '${value}')"
            )
        }
        return value
    }
}

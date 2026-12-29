package mertakinstd.plugin

import java.nio.file.FileSystem
import java.nio.file.Path

import nextflow.Session
import spock.lang.Specification

/**
 * Public nf-gc configuration contract.
 */
class GcConfigTest extends Specification {

    def 'defaults gc_mode to artifact and trace to true when nf-gc config is absent or empty'() {
        given:
        def session = Mock(Session) {
            getConfig() >> rawConfig
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == GcMode.ARTIFACT
        config.trace
        config.trace_dir == null

        where:
        rawConfig << [[:], [nfGc: [:]]]
    }

    def 'resolves explicit gc_mode values'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: [gc_mode: rawMode]]
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == expectedMode

        where:
        rawMode    | expectedMode
        'process'  | GcMode.PROCESS
        'artifact' | GcMode.ARTIFACT
    }

    def 'rejects an unknown gc_mode instead of silently falling back'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: [gc_mode: 'unknown']]
        }

        when:
        GcConfig.from(session)

        then:
        def error = thrown(IllegalArgumentException)
        error.message.contains("Unsupported nf-gc gc_mode 'unknown'")
    }

    def 'rejects a malformed nf-gc configuration scope'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: 'process']
        }

        when:
        GcConfig.from(session)

        then:
        def error = thrown(IllegalArgumentException)
        error.message == "nf-gc config 'nfGc' must be a configuration scope"
    }

    def 'formal config scope exposes default options via no-arg constructor'() {
        when:
        def scope = new GcConfig()

        then:
        scope.gc_mode == 'artifact'
        scope.trace
        scope.trace_dir == null
    }

    def 'resolves trace toggle and optional trace_dir and rejects invalid values'() {
        given:
        def enabledWithDir = Mock(Session) {
            getConfig() >> [nfGc: [trace_dir: '/tmp/gc-traces']]
        }
        def disabled = Mock(Session) {
            getConfig() >> [nfGc: [trace: false]]
        }
        def badTrace = Mock(Session) {
            getConfig() >> [nfGc: [trace: 'yes']]
        }
        def blankDir = Mock(Session) {
            getConfig() >> [nfGc: [trace_dir: '   ']]
        }
        def remoteDir = Mock(Session) {
            getConfig() >> [nfGc: [trace_dir: 's3://bucket/traces']]
        }
        def remotePath = Mock(Path) {
            getFileSystem() >> Mock(FileSystem)
            toString() >> '/bucket/traces'
        }
        def remotePathSession = Mock(Session) {
            getConfig() >> [nfGc: [trace_dir: remotePath]]
        }
        def unknownKey = Mock(Session) {
            getConfig() >> [nfGc: [traceDir: '/tmp/typo']]
        }

        expect:
        GcConfig.from(enabledWithDir).trace
        GcConfig.from(enabledWithDir).trace_dir == '/tmp/gc-traces'
        !GcConfig.from(disabled).trace
        GcConfig.from(disabled).trace_dir == null

        when:
        GcConfig.from(badTrace)
        then:
        thrown(IllegalArgumentException)

        when:
        GcConfig.from(blankDir)
        then:
        thrown(IllegalArgumentException)

        when:
        GcConfig.from(remoteDir)
        then:
        def remoteErr = thrown(IllegalArgumentException)
        remoteErr.message.contains('local filesystem directory path')

        when:
        GcConfig.from(remotePathSession)
        then:
        def remotePathErr = thrown(IllegalArgumentException)
        remotePathErr.message.contains('local filesystem directory path')

        when:
        GcConfig.from(unknownKey)
        then:
        thrown(IllegalArgumentException)
    }
}

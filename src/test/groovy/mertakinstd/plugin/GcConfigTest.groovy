package mertakinstd.plugin

import java.nio.file.FileSystem
import java.nio.file.Path

import nextflow.Session
import spock.lang.Specification

/**
 * Public nf-gc configuration contract.
 */
class GcConfigTest extends Specification {

    def 'defaults gc_mode to artifact and trace to true when nf-gc config is absent'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [:]
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == GcMode.ARTIFACT
        !config.modeExplicit
        config.trace
        config.traceDir == null
    }

    def 'defaults gc_mode to artifact and trace to true when nfGc scope omits keys'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: [:]]
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == GcMode.ARTIFACT
        !config.modeExplicit
        config.trace
        config.traceDir == null
    }

    def 'resolves explicit process gc_mode'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: [gc_mode: 'process']]
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == GcMode.PROCESS
        config.modeExplicit
    }

    def 'resolves explicit artifact gc_mode'() {
        given:
        def session = Mock(Session) {
            getConfig() >> [nfGc: [gc_mode: 'artifact']]
        }

        when:
        def config = GcConfig.from(session)

        then:
        config.mode == GcMode.ARTIFACT
        config.modeExplicit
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

    def 'formal config scope defaults gc_mode to artifact'() {
        expect:
        new GcConfigScope().gc_mode == 'artifact'
    }

    def 'formal config scope preserves an explicit artifact mode'() {
        expect:
        new GcConfigScope([gc_mode: 'artifact']).gc_mode == 'artifact'
    }

    def 'formal config scope preserves an explicit process mode'() {
        expect:
        new GcConfigScope([gc_mode: 'process']).gc_mode == 'process'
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
        GcConfig.from(enabledWithDir).traceDir == '/tmp/gc-traces'
        !GcConfig.from(disabled).trace
        GcConfig.from(disabled).traceDir == null
        new GcConfigScope().trace
        new GcConfigScope().trace_dir == null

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

package mertakinstd.plugin

import java.nio.file.Files
import java.nio.file.Path

import nextflow.Session
import nextflow.processor.TaskProcessor
import spock.lang.Specification
import spock.lang.TempDir

class GcObserverTraceTest extends Specification {

    @TempDir
    Path tempDir

    def 'disables optional test trace cleanly when trace path is unwritable or parent is null'() {
        given:
        def unwritableParent = Files.createDirectories(tempDir.resolve('ro-parent'))
        def workDir = Files.createDirectories(unwritableParent.resolve('work'))
        unwritableParent.toFile().setWritable(false, false)
        def unwritableSession = Mock(Session) {
            getConfig() >> [env: [NF_GC_TEST_TRACE: 'true']]
            getWorkDir() >> workDir
        }
        def rootSession = Mock(Session) {
            getConfig() >> [env: [NF_GC_TEST_TRACE: 'true']]
            getWorkDir() >> Path.of('/')
        }
        def observer1 = new GcObserver(new GcConfig(GcMode.ARTIFACT))
        def observer2 = new GcObserver(new GcConfig(GcMode.ARTIFACT))

        when:
        observer1.onFlowCreate(unwritableSession)
        observer1.onFlowComplete()
        observer2.onFlowCreate(rootSession)
        observer2.onFlowComplete()

        then:
        noExceptionThrown()

        cleanup:
        unwritableParent.toFile().setWritable(true, true)
    }

    def 'disables GC cleanly without throwing when onFlowBegin initialization fails'() {
        given:
        def observer = new GcObserver(new GcConfig(GcMode.ARTIFACT))
        def session = Mock(Session) {
            getConfig() >> [:]
            getDag() >> null
            isSuccess() >> true
        }
        def process = Mock(TaskProcessor) { getName() >> 'PROC' }

        when:
        observer.onFlowCreate(session)
        observer.onFlowBegin()
        observer.onProcessTerminate(process)
        observer.onFlowComplete()

        then:
        noExceptionThrown()
    }
}

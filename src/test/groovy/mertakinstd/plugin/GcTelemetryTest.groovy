package mertakinstd.plugin

import java.nio.file.Files
import java.nio.file.Path

import nextflow.Session
import nextflow.processor.TaskProcessor
import spock.lang.Specification
import spock.lang.TempDir

class GcTelemetryTest extends Specification {

    @TempDir
    Path tempDir

    def 'streams exact live and counterfactual peak-disk metrics to trace TSV and summary line'() {
        given:
        def traceDir = tempDir.resolve('traces')
        def config = new GcConfig(GcMode.ARTIFACT, true, true, traceDir.toString())
        def telemetry = new GcTelemetry(config)
        def session = Mock(Session) { getRunName() >> 'focused_brenner' }
        def align = Mock(TaskProcessor) { getName() >> 'STAR_ALIGN' }
        def gb = 1024L * 1024L * 1024L
        def bam1 = Path.of('/work/s1.bam')
        def bam2 = Path.of('/work/s2.bam')
        def bam3 = Path.of('/work/s3.bam')
        def pub1 = Path.of('/work/s1.markdup.bam')
        def t0 = System.currentTimeMillis() - 100L

        when:
        telemetry.onFlowCreate(session)
        telemetry.onFlowBegin()
        /* s1 (10 GB) and s2 (10 GB) coexist -> live_tracked=20 GB */
        telemetry.onArtifactTracked('STAR_ALIGN', bam1, 10L * gb, 'DIRECT', t0, '1', 'STAR_ALIGN (s1)')
        telemetry.onArtifactTracked('STAR_ALIGN', bam2, 10L * gb, 'DIRECT', t0, '2', 'STAR_ALIGN (s2)')
        /* s1 deleted mid-run -> live_tracked drops to 10 GB */
        telemetry.onDeletions([deletedResult(align, bam1, 10L * gb, 'DIRECT', '1', 'STAR_ALIGN (s1)')])
        /* s3 (10 GB) born -> live_tracked=20 GB, cumulative_owned=30 GB */
        telemetry.onArtifactTracked('STAR_ALIGN', bam3, 10L * gb, 'DIRECT', t0, '3', 'STAR_ALIGN (s3)')
        /* markdup kept (4 GB) -> live_owned peaks at 24 GB vs cumulative_owned=34 GB */
        telemetry.onArtifactKept('MARKDUP', pub1, 4L * gb, GcArtifactRegistry.KEEP_PUBLISH_DIR, t0, '4', 'MARKDUP (s1)')
        telemetry.flush()
        /* s2 deleted mid-run -> live_tracked=10 GB, live_owned=14 GB */
        telemetry.onDeletions([deletedResult(align, bam2, 10L * gb, 'DIRECT', '2', 'STAR_ALIGN (s2)')])
        /* s3 deleted at flow_complete -> live_tracked=0, live_owned=4 GB */
        telemetry.beginFlowComplete()
        telemetry.onDeletions([deletedResult(align, bam3, 10L * gb, 'DIRECT', '3', 'STAR_ALIGN (s3)')])
        telemetry.onFlowComplete(true)

        def traceFile = traceDir.resolve('nf-gc-trace-focused_brenner.tsv')
        def lines = Files.readAllLines(traceFile)
        def summaryLine = telemetry.formatSummaryLine(true)

        then:
        Files.exists(traceFile)
        lines[0] == GcTelemetry.TRACE_HEADER
        lines.size() == 8 /* header + 3 TRACKED + 1 KEPT + 3 DELETED */
        lines.drop(1).every { it.split('\t', -1).length == 14 }
        lines[5].split('\t')[1] == 'KEPT'
        lines[5].split('\t')[9] == (24L * gb).toString()   /* peak live_owned_bytes */
        lines[5].split('\t')[10] == (34L * gb).toString()  /* cumulative_owned_bytes */
        lines[5].split('\t')[12] == GcArtifactRegistry.KEEP_PUBLISH_DIR
        lines[7].split('\t')[5] == 'flow_complete'
        lines[7].split('\t')[8] == '0'                     /* final live_tracked_bytes */
        lines[7].split('\t')[9] == (4L * gb).toString()    /* final live_owned_bytes */

        summaryLine == "nf-gc (mode=artifact): reclaimed 30.0 GB (3 deleted: 2 mid-run, 1 at completion; 1 kept) | peak live 24.0 GB vs 34.0 GB without GC (-29.4%) | trace: ${traceFile}"
        telemetry.formatSummaryLine(false).startsWith('nf-gc (mode=artifact, workflow failed):')
    }

    def 'opens trace lazily, avoids clobbering existing trace names, reports retained/failed items cleanly, and formats edge values'() {
        given:
        def traceDir = tempDir.resolve('traces')
        def session = Mock(Session) { getRunName() >> 'same_name' }
        def proc = Mock(TaskProcessor) { getName() >> 'PROC' }
        def now = System.currentTimeMillis()

        when: 'a preview or zero-event run completes without creating any file'
        def emptyRun = new GcTelemetry(new GcConfig(GcMode.ARTIFACT, true, true, traceDir.toString()))
        emptyRun.onFlowCreate(session)
        emptyRun.onFlowComplete(true)

        then:
        !Files.exists(traceDir)

        when: 'two runs share trace_dir and runName, with retained and failed outcomes'
        def run1 = new GcTelemetry(new GcConfig(GcMode.ARTIFACT, true, true, traceDir.toString()))
        run1.onFlowCreate(session)
        run1.onFlowBegin()
        run1.onArtifactTracked('PROC', Path.of('/work/a.bin'), 1048575L, 'DIRECT', now, '1', 'PROC (1)')
        run1.onArtifactTracked('PROC', Path.of('/work/b.bin'), 512L, 'DIRECT', now, '2', 'PROC (2)')
        run1.onDeletions([new GcArtifactRegistry.DeletionResult(
            proc, Path.of('/work/b.bin'), GcArtifactRegistry.DeleteStatus.FAILED, 'Permission denied',
            0L, 512L, now, '2', 'PROC (2)', 'DIRECT'
        )])
        run1.onFlowComplete(false)

        def run2 = new GcTelemetry(new GcConfig(GcMode.ARTIFACT, true, true, traceDir.toString()))
        run2.onFlowCreate(session)
        run2.onFlowBegin()
        /* 1 B freed out of 10 GB (<0.05%) must not print (-0.0%); zero-byte hardlink delete keeps live bytes intact */
        run2.onArtifactTracked('PROC', Path.of('/work/tiny.bin'), 1L, 'DIRECT', now, '2', 'PROC (2)')
        run2.onDeletions([deletedResult(proc, Path.of('/work/tiny.bin'), 1L, 'DIRECT', '2', 'PROC (2)')])
        run2.onArtifactTracked('PROC', Path.of('/work/huge.bin'), 10L * 1024L * 1024L * 1024L, 'DIRECT', now, '3', 'PROC (3)')
        run2.onDeletions([new GcArtifactRegistry.DeletionResult(
            proc, Path.of('/work/huge.bin'), GcArtifactRegistry.DeleteStatus.DELETED, null,
            0L, 10L * 1024L * 1024L * 1024L, now - 10L, '3', 'PROC (3)', 'DIRECT'
        )])
        run2.onFlowComplete(true)
        /* Late event after onFlowComplete must not reopen a new .3.tsv file */
        run2.onArtifactTracked('PROC', Path.of('/work/late.bin'), 64L, 'DIRECT', now, '4', 'PROC (4)')
        run2.flush()

        then:
        Files.exists(traceDir.resolve('nf-gc-trace-same_name.tsv'))
        Files.exists(traceDir.resolve('nf-gc-trace-same_name.2.tsv'))
        !Files.exists(traceDir.resolve('nf-gc-trace-same_name.3.tsv'))
        Files.readAllLines(traceDir.resolve('nf-gc-trace-same_name.tsv')).size() == 4
        run1.formatSummaryLine(false) ==
            "nf-gc (mode=artifact, workflow failed): reclaimed 0 B (0 deleted; 0 kept; 1 retained; 1 failed) | peak live 1.0 MB vs 1.0 MB without GC | trace: ${traceDir.resolve('nf-gc-trace-same_name.tsv')}"
        run2.formatSummaryLine(true) ==
            "nf-gc (mode=artifact): reclaimed 1 B (2 deleted: 2 mid-run, 0 at completion; 0 kept; 1 retained) | peak live 10.0 GB vs 10.0 GB without GC | trace: ${traceDir.resolve('nf-gc-trace-same_name.2.tsv')}"
        GcTelemetry.formatBytes(1048575L) == '1.0 MB'
    }

    def 'fails open when trace_dir is invalid or unwritable without aborting the workflow'() {
        given:
        def roDir = Files.createDirectories(tempDir.resolve('readonly'))
        roDir.toFile().setWritable(false, false)
        def now = System.currentTimeMillis()

        when: 'trace_dir contains an invalid NUL character'
        def badPathTelemetry = new GcTelemetry(new GcConfig(GcMode.ARTIFACT, true, true, "bad\u0000dir"))
        badPathTelemetry.onFlowCreate(Mock(Session) { getRunName() >> 'bad_path' })
        badPathTelemetry.onFlowBegin()
        badPathTelemetry.onArtifactTracked('PROC', Path.of('/work/a.txt'), 128L, 'DIRECT', now, '1', 'PROC (1)')
        badPathTelemetry.onFlowComplete(true)

        and: 'trace_dir is unwritable'
        def roTelemetry = new GcTelemetry(new GcConfig(GcMode.ARTIFACT, true, true, roDir.toString()))
        roTelemetry.onFlowCreate(Mock(Session) { getRunName() >> 'ro_run' })
        roTelemetry.onFlowBegin()
        roTelemetry.onArtifactTracked('PROC', Path.of('/work/a.txt'), 128L, 'DIRECT', now, '1', 'PROC (1)')
        roTelemetry.onFlowComplete(true)

        then:
        noExceptionThrown()
        !badPathTelemetry.formatSummaryLine(true).contains('| trace:')
        !roTelemetry.formatSummaryLine(true).contains('| trace:')

        cleanup:
        roDir.toFile().setWritable(true, true)
    }

    def 'sanitizes unsafe runName characters and falls back when runName is absent'() {
        expect:
        GcTelemetry.resolveRunSuffix('../weird/run name') == '_weird_run_name'
        GcTelemetry.resolveRunSuffix('focused_brenner') == 'focused_brenner'
        GcTelemetry.resolveRunSuffix(null) ==~ /\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}/
        GcTelemetry.resolveRunSuffix('...') ==~ /\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}/
    }

    private static GcArtifactRegistry.DeletionResult deletedResult(
        TaskProcessor proc,
        Path path,
        long bytes,
        String route,
        String taskId,
        String taskName
    ) {
        return new GcArtifactRegistry.DeletionResult(
            proc, path, GcArtifactRegistry.DeleteStatus.DELETED, null,
            bytes, bytes, System.currentTimeMillis() - 100L, taskId, taskName, route
        )
    }
}

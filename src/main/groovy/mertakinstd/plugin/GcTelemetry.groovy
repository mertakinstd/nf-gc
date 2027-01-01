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

import java.nio.charset.StandardCharsets
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import nextflow.Session
import org.slf4j.Logger
import org.slf4j.LoggerFactory

/**
 * Tracks owned-artifact live and peak footprint metrics, lazily streams the
 * per-run GC event trace TSV (`nf-gc-trace-<runName>.tsv`), and emits a
 * single-line end-of-run summary through Nextflow's console-visible logger
 * (`nextflow.gc`).
 *
 * All trace file I/O is fail-open: invalid paths, unwritable directories, or
 * write failures log a warning and disable trace file output without affecting
 * GC or workflow execution.
 */
@CompileStatic
@PackageScope
final class GcTelemetry {

    static final String TRACE_HEADER =
        'timestamp\tevent\tprocess\ttask_id\ttask_name\tphase\troute\tbytes\tlive_tracked_bytes\tlive_owned_bytes\tcumulative_owned_bytes\tlifetime_ms\treason\tpath'

    /* Logger prefix 'nextflow.*' passes Nextflow's ConsoleLoggerFilter so the
     * end-of-run summary and GC-disabled initialization warnings appear in both
     * the terminal and .nextflow.log while respecting -q and -ansi-log. */
    @PackageScope
    static final Logger SUMMARY_LOG = LoggerFactory.getLogger('nextflow.gc')

    private static final DateTimeFormatter FALLBACK_TIMESTAMP =
        DateTimeFormatter.ofPattern('yyyy-MM-dd_HH-mm-ss').withZone(ZoneOffset.UTC)
    private static final int MAX_COLLISION_ATTEMPTS = 1000

    private final GcConfig config
    private Path traceDirectory
    private String traceSuffix
    private Path tracePath
    private BufferedWriter traceWriter
    private boolean traceEnabled
    private boolean preview
    private boolean flowBegun
    private boolean flowCompleting
    private boolean flowCompleted

    private long trackedCount
    private long keptCount
    private long deletedCount
    private long deletedMidRunCount
    private long deletedAtFlowCompleteCount
    private long missingCount
    private long failedCount

    private long liveTrackedBytes
    private long cumulativeOwnedBytes
    private long peakLiveOwnedBytes
    private long keptBytes
    private long reclaimedBytes

    GcTelemetry(GcConfig config) {
        if( config == null )
            throw new IllegalArgumentException('nf-gc config must not be null')
        this.config = config
    }

    synchronized void onFlowCreate(Session session) {
        if( session != null && session.isPreview() ) {
            this.preview = true
            return
        }
        if( !config.trace )
            return

        try {
            final Path launchDir = session?.workflowMetadata?.launchDir != null
                ? session.workflowMetadata.launchDir.toAbsolutePath().normalize()
                : Path.of('').toAbsolutePath().normalize()
            this.traceDirectory = config.trace_dir != null
                ? launchDir.resolve(config.trace_dir).normalize()
                : launchDir
            this.traceSuffix = resolveRunSuffix(session?.runName)
            this.traceEnabled = true
        }
        catch( Exception e ) {
            SUMMARY_LOG.warn("nf-gc could not resolve GC trace path (${config.trace_dir ?: 'launchDir'}): ${e.message}; disabling trace output")
            disableTraceWriter()
        }
    }

    synchronized void onFlowBegin() {
        this.flowBegun = true
    }

    synchronized void onArtifactTracked(
        String processName,
        Path path,
        long bytes,
        String route,
        long timestampMs,
        String taskId,
        String taskName
    ) {
        final long size = Math.max(0L, bytes)
        trackedCount++
        liveTrackedBytes += size
        cumulativeOwnedBytes += size
        updatePeakLiveOwned()
        writeTraceLine(
            formatTimestamp(timestampMs), 'TRACKED', processName ?: '<unknown>', taskId, taskName,
            currentPhase(), route, size, 0L, '-', path
        )
    }

    synchronized void onArtifactKept(
        String processName,
        Path path,
        long bytes,
        String reason,
        long timestampMs,
        String taskId,
        String taskName
    ) {
        final long size = Math.max(0L, bytes)
        keptCount++
        keptBytes += size
        cumulativeOwnedBytes += size
        updatePeakLiveOwned()
        writeTraceLine(
            formatTimestamp(timestampMs), 'KEPT', processName ?: '<unknown>', taskId, taskName,
            currentPhase(), '-', size, 0L, reason ?: GcArtifactRegistry.KEEP_UNKNOWN, path
        )
    }

    synchronized void flush() {
        if( traceWriter == null )
            return
        try {
            traceWriter.flush()
        }
        catch( Exception e ) {
            SUMMARY_LOG.warn("nf-gc could not flush GC trace ${tracePath}; disabling trace output: ${e.message}")
            disableTraceWriter()
        }
    }

    synchronized void onDeletions(Collection<GcArtifactRegistry.DeletionResult> results) {
        if( results == null || results.isEmpty() )
            return

        final String phase = currentPhase()
        final long nowMs = System.currentTimeMillis()
        final String ts = Instant.ofEpochMilli(nowMs).toString()

        for( GcArtifactRegistry.DeletionResult result : results ) {
            final String proc = result.process?.name ?: '<unknown>'
            final long trackedSize = Math.max(0L, result.trackedBytes)
            final long lifetimeMs = result.createdAtMs > 0L ? Math.max(0L, nowMs - result.createdAtMs) : 0L

            switch( result.status ) {
            case GcArtifactRegistry.DeleteStatus.DELETED:
                final long deletedSize = Math.max(0L, result.bytes)
                deletedCount++
                reclaimedBytes += deletedSize
                if( flowCompleting )
                    deletedAtFlowCompleteCount++
                else
                    deletedMidRunCount++
                liveTrackedBytes = Math.max(0L, liveTrackedBytes - deletedSize)
                writeTraceLine(
                    ts, 'DELETED', proc, result.taskId, result.taskName,
                    phase, result.route, deletedSize, lifetimeMs, '-', result.path
                )
                break

            case GcArtifactRegistry.DeleteStatus.MISSING:
                missingCount++
                liveTrackedBytes = Math.max(0L, liveTrackedBytes - trackedSize)
                writeTraceLine(
                    ts, 'MISSING', proc, result.taskId, result.taskName,
                    phase, result.route, 0L, lifetimeMs, '-', result.path
                )
                break

            case GcArtifactRegistry.DeleteStatus.FAILED:
                final long partialBytes = Math.max(0L, result.bytes)
                failedCount++
                if( partialBytes > 0L ) {
                    reclaimedBytes += partialBytes
                    liveTrackedBytes = Math.max(0L, liveTrackedBytes - Math.min(trackedSize, partialBytes))
                }
                writeTraceLine(
                    ts, 'FAILED', proc, result.taskId, result.taskName,
                    phase, result.route, partialBytes, lifetimeMs, result.error ?: 'delete_failed', result.path
                )
                break
            }
        }

        flush()
    }

    synchronized void beginFlowComplete() {
        this.flowCompleting = true
    }

    synchronized void onFlowComplete(boolean workflowSuccess) {
        this.flowCompleted = true
        closeTraceWriterQuietly()
        if( preview || !flowBegun )
            return
        SUMMARY_LOG.info(formatSummaryLine(workflowSuccess))
    }

    synchronized String formatSummaryLine(boolean workflowSuccess) {
        final long retainedCount = Math.max(0L, trackedCount - deletedCount - missingCount - failedCount)
        final StringBuilder sb = new StringBuilder(160)
        sb.append('nf-gc (mode=').append(config.mode.configValue)
        if( !workflowSuccess )
            sb.append(', workflow failed')
        sb.append('): reclaimed ').append(formatBytes(reclaimedBytes)).append(' (')
        sb.append(deletedCount).append(' deleted')
        if( deletedCount > 0L ) {
            sb.append(': ')
                .append(deletedMidRunCount).append(' mid-run, ')
                .append(deletedAtFlowCompleteCount).append(' at completion')
        }
        sb.append('; ').append(keptCount).append(' kept')
        if( retainedCount > 0L )
            sb.append('; ').append(retainedCount).append(' retained')
        if( missingCount > 0L )
            sb.append('; ').append(missingCount).append(' missing')
        if( failedCount > 0L )
            sb.append('; ').append(failedCount).append(' failed')
        sb.append(') | peak live ').append(formatBytes(peakLiveOwnedBytes))
        if( cumulativeOwnedBytes > 0L ) {
            final long peakReduction = Math.max(0L, cumulativeOwnedBytes - peakLiveOwnedBytes)
            sb.append(' vs ').append(formatBytes(cumulativeOwnedBytes)).append(' without GC')
            final long tenthsPct = Math.round((peakReduction * 1000.0d) / cumulativeOwnedBytes)
            if( tenthsPct > 0L )
                sb.append(String.format(Locale.ROOT, ' (-%.1f%%)', tenthsPct / 10.0d))
        }
        if( traceEnabled && tracePath != null ) {
            final String displayPath = config.trace_dir != null
                ? tracePath.toString()
                : tracePath.fileName.toString()
            sb.append(' | trace: ').append(displayPath)
        }
        return sb.toString()
    }

    private long liveOwnedBytes() {
        return liveTrackedBytes + keptBytes
    }

    private void updatePeakLiveOwned() {
        final long live = liveOwnedBytes()
        if( live > peakLiveOwnedBytes )
            peakLiveOwnedBytes = live
    }

    private String currentPhase() {
        return flowCompleting ? 'flow_complete' : 'mid_run'
    }

    private void ensureTraceWriter() {
        if( !traceEnabled || flowCompleted || traceWriter != null )
            return
        Path candidate = null
        try {
            Files.createDirectories(traceDirectory)
            BufferedWriter writer = null
            for( int attempt = 1; attempt <= MAX_COLLISION_ATTEMPTS; attempt++ ) {
                final String fileName = attempt == 1
                    ? "nf-gc-trace-${traceSuffix}.tsv"
                    : "nf-gc-trace-${traceSuffix}.${attempt}.tsv"
                candidate = traceDirectory.resolve(fileName)
                try {
                    writer = Files.newBufferedWriter(
                        candidate,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE
                    )
                    break
                }
                catch( FileAlreadyExistsException ignored ) {
                }
            }
            if( writer == null ) {
                SUMMARY_LOG.warn("nf-gc could not allocate a unique GC trace file under ${traceDirectory}; disabling trace output")
                disableTraceWriter()
                return
            }
            this.tracePath = candidate
            this.traceWriter = writer
            writer.write(TRACE_HEADER)
            writer.newLine()
            writer.flush()
        }
        catch( Exception e ) {
            SUMMARY_LOG.warn("nf-gc could not initialize GC trace ${candidate ?: traceDirectory}; disabling trace output: ${e.message}")
            this.tracePath = null
            disableTraceWriter()
        }
    }

    private void writeTraceLine(
        String timestamp,
        String event,
        String processName,
        String taskId,
        String taskName,
        String phase,
        String route,
        long bytes,
        long lifetimeMs,
        String reason,
        Path path
    ) {
        ensureTraceWriter()
        if( traceWriter == null )
            return
        try {
            traceWriter.write(String.join(
                '\t',
                sanitize(timestamp),
                sanitize(event),
                sanitize(processName),
                sanitize(taskId ?: '-'),
                sanitize(taskName ?: processName),
                sanitize(phase),
                sanitize(route ?: '-'),
                Long.toString(bytes),
                Long.toString(liveTrackedBytes),
                Long.toString(liveOwnedBytes()),
                Long.toString(cumulativeOwnedBytes),
                Long.toString(lifetimeMs),
                sanitize(reason ?: '-'),
                sanitize(path?.toString() ?: '-')
            ))
            traceWriter.newLine()
        }
        catch( Exception e ) {
            SUMMARY_LOG.warn("nf-gc could not write GC trace ${tracePath}; disabling trace output: ${e.message}")
            disableTraceWriter()
        }
    }

    private void disableTraceWriter() {
        traceEnabled = false
        closeTraceWriterQuietly()
    }

    private void closeTraceWriterQuietly() {
        if( traceWriter == null )
            return
        try {
            traceWriter.close()
        }
        catch( IOException ignored ) {
        }
        finally {
            traceWriter = null
        }
    }

    static String resolveRunSuffix(String runName) {
        if( runName != null ) {
            final String cleaned = runName.trim().replaceAll('[^A-Za-z0-9._-]', '_').replaceAll('^\\.+', '')
            if( !cleaned.isEmpty() )
                return cleaned
        }
        return FALLBACK_TIMESTAMP.format(Instant.now())
    }

    private static String formatTimestamp(long epochMs) {
        return Instant.ofEpochMilli(epochMs > 0L ? epochMs : System.currentTimeMillis()).toString()
    }

    private static String sanitize(String value) {
        if( value == null || value.isEmpty() )
            return '-'
        return value.replace('\t', ' ').replace('\r', ' ').replace('\n', ' ')
    }

    static String formatBytes(long bytes) {
        final long safe = Math.max(0L, bytes)
        if( safe < 1024L )
            return "${safe} B".toString()
        final String[] units = ['KB', 'MB', 'GB', 'TB', 'PB'] as String[]
        double value = safe / 1024.0d
        int idx = 0
        while( Math.round(value * 10.0d) >= 10240L && idx < units.length - 1 ) {
            value /= 1024.0d
            idx++
        }
        return String.format(Locale.ROOT, '%.1f %s', value, units[idx])
    }
}

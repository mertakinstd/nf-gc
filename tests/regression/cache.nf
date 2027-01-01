nextflow.enable.dsl=2

params.scenario = 'stored_cache'
params.store_dir = null
params.publish_dir = null
params.consumer_tag = 'run1'

process STORED_CACHE {
    storeDir params.store_dir

    output:
    path 'cached.txt'

    script:
    """
    echo executed > cached.txt
    """
}

process CACHE_CONSUMER {
    input:
    path cached

    output:
    path 'done.txt'

    script:
    """
    cat "$cached" > done.txt
    """
}

process UPSTREAM_FOR_CACHED_RELAY {
    output:
    path 'upstream.txt'

    script:
    """
    echo upstream-payload > upstream.txt
    """
}

process STORED_RELAY {
    storeDir params.store_dir

    input:
    val upstream

    output:
    tuple path('marker.txt'), val(upstream)

    script:
    """
    echo executed > marker.txt
    """
}

process LATE_RELAY_CONSUMER {
    input:
    tuple path(marker), path(upstream)

    output:
    path 'done.txt'

    script:
    """
    sleep 2
    cat "$marker" "$upstream" > done.txt
    """
}

process RESUME_OPTIONAL_PRODUCER {
    publishDir params.publish_dir, mode: 'copy', pattern: 'main.txt'

    output:
    path 'main.txt', emit: main
    path 'opt.txt', optional: true, emit: opt

    script:
    """
    echo main-payload > main.txt
    echo opt-payload > opt.txt
    """
}

process RESUME_OPTIONAL_CONSUMER {
    publishDir params.publish_dir, mode: 'copy'

    input:
    path opt
    val tag

    output:
    path 'opt.result'

    script:
    """
    printf '%s:%s\n' "${tag}" "\$(cat "$opt")" > opt.result
    """
}

process RESUME_GLOB_PRODUCER {
    publishDir params.publish_dir, mode: 'copy', pattern: 'keep.part'

    output:
    path '*.part'

    script:
    """
    echo keep-payload > keep.part
    echo drop-payload > drop.part
    """
}

process RESUME_GLOB_CONSUMER {
    publishDir params.publish_dir, mode: 'copy'

    input:
    path parts
    val tag

    output:
    path 'glob.result'

    script:
    """
    {
        echo "${tag}"
        for f in \$(ls *.part | sort); do
            printf '%s=%s\n' "\$f" "\$(cat "\$f")"
        done
    } > glob.result
    """
}

process RESUME_PARTIAL_DIR_PRODUCER {
    output:
    path 'd'

    script:
    """
    mkdir -p d/sub
    echo dir-payload > d/sub/data.txt
    chmod 555 d
    """
}

process RESUME_PARTIAL_DIR_CONSUMER {
    publishDir params.publish_dir, mode: 'copy'

    input:
    path d
    val tag

    output:
    path 'dir.result'

    script:
    """
    printf '%s:%s\n' "${tag}" "\$(cat "$d/sub/data.txt")" > dir.result
    """
}

process RESUME_EXEC_CONTROL {
    output:
    path 'exec.txt'

    exec:
    task.workDir.resolve('exec.txt').text = 'exec-payload\n'
}

workflow {
    if( params.scenario == 'resume_reclaimed_outputs' ) {
        RESUME_OPTIONAL_PRODUCER()
        RESUME_OPTIONAL_CONSUMER(RESUME_OPTIONAL_PRODUCER.out.opt, params.consumer_tag)
        RESUME_GLOB_PRODUCER()
        RESUME_GLOB_CONSUMER(RESUME_GLOB_PRODUCER.out, params.consumer_tag)
        RESUME_PARTIAL_DIR_PRODUCER()
        RESUME_PARTIAL_DIR_CONSUMER(RESUME_PARTIAL_DIR_PRODUCER.out, params.consumer_tag)
        RESUME_EXEC_CONTROL()
    }
    else {
        cacheDir = file(params.store_dir)
        java.nio.file.Files.createDirectories(cacheDir)

        if( params.scenario == 'stored_relay' ) {
            java.nio.file.Files.writeString(cacheDir.resolve('marker.txt'), 'prebuilt-marker\n')
            UPSTREAM_FOR_CACHED_RELAY()
            STORED_RELAY(UPSTREAM_FOR_CACHED_RELAY.out)
            LATE_RELAY_CONSUMER(STORED_RELAY.out)
        }
        else {
            java.nio.file.Files.writeString(cacheDir.resolve('cached.txt'), 'prebuilt-cache\n')
            STORED_CACHE()
            CACHE_CONSUMER(STORED_CACHE.out)
        }
    }
}

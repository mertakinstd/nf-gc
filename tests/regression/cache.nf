nextflow.enable.dsl=2

params.scenario = 'stored_cache'
params.store_dir = null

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

workflow {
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

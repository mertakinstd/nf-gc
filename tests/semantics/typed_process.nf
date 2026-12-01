nextflow.enable.types = true

/* Typed (ProcessConfigV2) processes share the concrete-Path GC contract. */
process TYPED_PRODUCER {
    input:
    sample_id: String

    output:
    intermediate: Path = file("${sample_id}.intermediate")

    script:
    """
    echo ${sample_id} > ${sample_id}.intermediate
    """
}

/* Re-emits the staged intermediate under its staged name. Nextflow 26.04.0
 * cannot hash a re-emitted typed input in a downstream process. */
process TYPED_RELAY {
    input:
    intermediate: Path

    output:
    relayed: Path = file(intermediate.name)

    script:
    """
    true
    """
}

process TYPED_CONSUMER {
    input:
    intermediate: Path

    output:
    result: Path = file("${intermediate.baseName}.result")

    script:
    """
    cat ${intermediate} > ${intermediate.baseName}.result
    """
}

/* A typed output that names its input re-emits the upstream Path itself,
 * here into the workflow output. The sleep keeps its completion after the
 * intermediate reclaimed when TYPED_CONSUMER completes. */
process TYPED_RESULT_RELAY {
    input:
    result: Path

    output:
    relayed: Path = result

    script:
    """
    sleep 1
    """
}

/* One Path leaves through an ordinary output and a topic. */
process TYPED_TOPIC_SOURCE {
    output:
    shared: Path = file('shared.txt')

    topic:
    file('shared.txt') >> 'typed_topic'

    script:
    """
    echo topic-payload > shared.txt
    """
}

process TYPED_DIRECT_READER {
    input:
    shared: Path

    output:
    read: Path = file('direct.done')

    script:
    """
    cat ${shared} > direct.done
    """
}

process TYPED_TOPIC_READER {
    input:
    payload: String

    output:
    read: Path = file('topic.done')

    script:
    """
    sleep 2
    printf '%s\\n' '${payload}' > topic.done
    """
}

workflow {
    main:
    results = TYPED_RESULT_RELAY(TYPED_CONSUMER(TYPED_RELAY(TYPED_PRODUCER(channel.of('s1', 's2')))))

    TYPED_DIRECT_READER(TYPED_TOPIC_SOURCE())
    TYPED_TOPIC_READER(channel.topic('typed_topic').map { source -> source.text.trim() })

    publish:
    results = results
}

output {
    results {
        path 'results'
    }
}

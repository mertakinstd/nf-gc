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
    results = TYPED_CONSUMER(TYPED_PRODUCER(channel.of('s1', 's2')))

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

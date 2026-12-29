nextflow.enable.dsl=2

include { WORK as WORK_A; WORK as WORK_B } from './modules/worker'

params.scenario = null

process INNER_SINK {
    input:
    path source

    output:
    path 'inner.done'

    script:
    """
    cat "$source" > inner.done
    """
}

process OUTER_SINK {
    input:
    path source

    output:
    path 'outer.done'

    script:
    """
    cat "$source" > outer.done
    """
}

process ZERO_TASK {
    input:
    val value

    output:
    path 'zero.txt'

    script:
    """
    echo "$value" > zero.txt
    """
}

process ZERO_SINK {
    input:
    path source

    output:
    path 'zero.done'

    script:
    """
    cat "$source" > zero.done
    """
}

workflow INNER {
    take:
    values

    main:
    WORK_A(values)
    INNER_SINK(WORK_A.out)

    emit:
    result = INNER_SINK.out
}

process MIXED_FANOUT_SOURCE {
    input:
    val sample

    output:
    path 'shared.txt'

    script:
    """
    echo mixed-payload-${sample} > shared.txt
    """
}

process MIXED_FANOUT_CONSUMER {
    input:
    path source

    output:
    path 'done.txt'

    script:
    """
    cat "$source" > done.txt
    """
}

process VALUE_FILTER_SOURCE {
    output:
    path 'value.txt'

    script:
    """
    echo filter-payload > value.txt
    """
}

process VALUE_FILTER_CONSUMER {
    input:
    path source

    output:
    path 'consumed.done'

    script:
    """
    cat "$source" > consumed.done
    """
}

process FILTERED_EMPTY_PEER_CONSUMER {
    input:
    path source
    val peer

    output:
    path 'never.done'

    script:
    """
    cat "$source" > never.done
    """
}

process REPEAT_RELAY_SOURCE {
    input:
    val tag

    output:
    path 'shared.txt'

    script:
    """
    echo repeat-payload-${tag} > shared.txt
    """
}

process REPEAT_RELAY {
    input:
    tuple val(sample), path(source)

    output:
    tuple val(sample), path(source)

    script:
    """
    if [[ "${sample}" == "s2" ]]; then
        sleep 2
    fi
    """
}

process REPEAT_CONSUMER {
    input:
    tuple val(sample), path(source)

    output:
    path "${sample}.done"

    script:
    """
    if [[ "${sample}" == "s2" ]]; then
        sleep 1.5
    fi
    cat "$source" > ${sample}.done
    """
}

process EACH_SOURCE {
    output:
    path 'shared.txt'

    script:
    """
    echo each-shared > shared.txt
    """
}

process EACH_CONSUMER {
    input:
    each item
    path shared

    output:
    path "${item}.done"

    script:
    """
    if [[ "${item}" == "b" ]]; then
        sleep 1.5
    fi
    cat "$shared" > ${item}.done
    """
}

process WHEN_FALSE_SOURCE {
    output:
    path 'skipped.txt'

    script:
    """
    echo skipped > skipped.txt
    """
}

process WHEN_FALSE_CONSUMER {
    input:
    path source

    output:
    path 'never.done'

    when:
    false

    script:
    """
    cat "$source" > never.done
    """
}

def waitForFlowComplete(eventsFile) {
    (1..200).find {
        if( eventsFile.exists() && eventsFile.text.contains('FLOW_COMPLETE') )
            return true
        sleep(25)
        return false
    }
}

workflow {
    if( params.scenario == 'scoped_aliases' ) {
        INNER(Channel.of('inner'))
        WORK_B(Channel.of('outer'))
        OUTER_SINK(WORK_B.out)
    }
    else if( params.scenario == 'empty_channel' ) {
        ZERO_TASK(Channel.empty())
        ZERO_SINK(ZERO_TASK.out)
    }
    else if( params.scenario == 'mixed_fanout_operator_sink' ) {
        out = MIXED_FANOUT_SOURCE(Channel.of('s1'))
        MIXED_FANOUT_CONSUMER(out)
        out.map { p ->
            sleep(1500)
            p.text.trim()
        }.collectFile(name: "${params.sink_out}", newLine: true)
    }
    else if( params.scenario == 'value_filter_leaf' ) {
        def eventsFile = file("${workflow.launchDir}/nf-gc-events.tsv")
        val_out = VALUE_FILTER_SOURCE().first()
        VALUE_FILTER_CONSUMER(val_out)
        val_out.filter { p ->
            waitForFlowComplete(eventsFile)
            p.text.trim() == 'filter-payload'
        }
    }
    else if( params.scenario == 'unused_first_leaf' ) {
        VALUE_FILTER_SOURCE()
            .map { p -> p }
            .first()
    }
    else if( params.scenario == 'chained_value_filter_empty_peer' ) {
        def eventsFile = file("${workflow.launchDir}/nf-gc-events.tsv")
        val_out = VALUE_FILTER_SOURCE().first()
        def filtered = val_out.filter { p ->
            waitForFlowComplete(eventsFile)
            p.text.trim() == 'filter-payload'
        }
        FILTERED_EMPTY_PEER_CONSUMER(filtered, Channel.empty())
    }
    else if( params.scenario == 'repeated_relay_emission' ) {
        REPEAT_RELAY_SOURCE(Channel.of('x'))
        paired = Channel.of('s1', 's2').combine(REPEAT_RELAY_SOURCE.out)
        REPEAT_CONSUMER(REPEAT_RELAY(paired))
    }
    else if( params.scenario == 'each_input_fanout' ) {
        EACH_SOURCE()
        EACH_CONSUMER(['a', 'b'], EACH_SOURCE.out)
    }
    else if( params.scenario == 'when_false_consumer' ) {
        WHEN_FALSE_SOURCE()
        WHEN_FALSE_CONSUMER(WHEN_FALSE_SOURCE.out)
    }
}

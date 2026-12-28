nextflow.enable.dsl=2

params.scenario = 'default'
params.publish_dir = null
params.signal_file = null

process PRODUCE {
    tag "${sample}"

    input:
    val sample

    output:
    tuple val(sample), path("${sample}.inter.bin")

    script:
    """
    if [[ "${sample}" == "s2" && -n "${params.signal_file ?: ''}" ]]; then
        i=0
        while [[ ! -f "${params.signal_file}" && \$i -lt 50 ]]; do
            sleep 0.1
            i=\$((i + 1))
        done
        sleep 0.5
    fi
    dd if=/dev/zero of="${sample}.inter.bin" bs=1024 count=4 status=none
    """
}

process PUBLISH_OUT {
    tag "${sample}"
    publishDir params.publish_dir, mode: 'copy'

    input:
    tuple val(sample), path(inter)

    output:
    path "${sample}.final.bin"

    script:
    """
    test -s "$inter"
    dd if=/dev/zero of="${sample}.final.bin" bs=1024 count=1 status=none
    if [[ "${sample}" == "s1" && -n "${params.signal_file ?: ''}" ]]; then
        touch "${params.signal_file}"
    fi
    """
}

process BIG_DIR {
    output:
    path 'many_files'

    script:
    """
    python3 -c '
import os
os.makedirs("many_files", exist_ok=True)
data = b"0" * 10
for i in range(4200):
    with open(f"many_files/f{i:04d}.txt", "wb") as fh:
        fh.write(data)
'
    """
}

process HARDLINK_SIBLINGS {
    output:
    path 'link_a.bin', emit: link_a
    path 'link_b.bin', emit: link_b

    script:
    """
    dd if=/dev/zero of=link_a.bin bs=1024 count=10 status=none
    ln link_a.bin link_b.bin
    """
}

process OVERLAP_OUT {
    output:
    path 'bundle'
    path 'bundle/payload.bin'

    script:
    """
    mkdir -p bundle
    dd if=/dev/zero of=bundle/payload.bin bs=1024 count=8 status=none
    """
}

process CONSUME_FIRST {
    input:
    path d
    path a

    output:
    val 'first_done'

    script:
    """
    test -d "$d"
    test -s "$a"
    """
}

process CONSUME_SECOND {
    input:
    val gate
    path b

    output:
    val 'second_done'

    script:
    """
    test -n "$gate"
    test -s "$b"
    """
}

workflow {
    if( params.scenario == 'accounting' ) {
        BIG_DIR()
        HARDLINK_SIBLINGS()
        OVERLAP_OUT()
        CONSUME_FIRST(BIG_DIR.out, HARDLINK_SIBLINGS.out.link_a)
        CONSUME_SECOND(CONSUME_FIRST.out, HARDLINK_SIBLINGS.out.link_b)
    }
    else {
        PRODUCE(Channel.of('s1', 's2'))
        PUBLISH_OUT(PRODUCE.out)
    }
}

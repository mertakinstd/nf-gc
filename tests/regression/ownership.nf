nextflow.enable.dsl=2

params.scenario = null
params.external_path = null

process COPY_EXTERNAL_DEFAULT {
    input:
    path external

    output:
    path 'generated.txt'

    script:
    """
    cat "$external" > generated.txt
    """
}

process COPY_EXTERNAL_STAGE_COPY {
    stageInMode 'copy'

    input:
    path external

    output:
    path 'generated.txt'

    script:
    """
    cat "$external" > generated.txt
    """
}

process GENERATED_SOURCE {
    output:
    path 'source.txt'

    script:
    """
    echo generated > source.txt
    """
}

process PASSTHROUGH_DEFAULT {
    input:
    path source

    output:
    path 'source.txt', includeInputs: true

    script:
    """
    test -f source.txt
    """
}

process PASSTHROUGH_STAGE_COPY {
    stageInMode 'copy'

    input:
    path source

    output:
    path 'source.txt', includeInputs: true

    script:
    """
    test -f source.txt
    """
}


process GENERATED_DIRECTORY_SOURCE {
    output:
    path 'bundle'

    script:
    """
    mkdir bundle
    echo upstream > bundle/item.txt
    echo extra > bundle/extra.txt
    """
}


process NESTED_UPSTREAM_REEMIT {
    input:
    path bundle

    output:
    path 'bundle/item.txt'

    script:
    """
    test -f "$bundle/item.txt"
    """
}


process NESTED_EXTERNAL_REEMIT {
    input:
    path bundle

    output:
    path 'bundle/item.txt'

    script:
    """
    test -f "$bundle/item.txt"
    """
}

process READ_LATE {
    input:
    path source

    output:
    path 'consumed.txt'

    script:
    """
    sleep 2
    cat "$source" > consumed.txt
    """
}

process SYMLINK_OUTPUT {
    input:
    val external_path

    output:
    path 'link.txt'

    script:
    """
    ln -s "$external_path" link.txt
    """
}

process DIRECTORY_WITH_EXTERNAL_SYMLINK {
    input:
    val external_path

    output:
    path 'bundle'

    script:
    """
    mkdir bundle
    echo local > bundle/local.txt
    ln -s "$external_path" bundle/external.txt
    """
}

process SYMLINK_ANCESTOR_DESCENDANT {
    input:
    val external_dir

    output:
    path 'alias/item.txt', emit: item
    path 'independent.txt', emit: independent

    script:
    """
    ln -s "$external_dir" alias
    test -f alias/item.txt
    echo independent > independent.txt
    """
}

process READ_LINK {
    input:
    path source

    output:
    path 'read.txt'

    script:
    """
    cat "$source" > read.txt
    """
}

process READ_DIRECTORY {
    input:
    path bundle

    output:
    path 'read.txt'

    script:
    """
    cat "$bundle/local.txt" "$bundle/external.txt" > read.txt
    """
}

process GLOB_SOURCE {
    output:
    path '*.txt'

    script:
    """
    echo one > one.txt
    echo two > two.txt
    echo tool-log > tool.log
    """
}

process READ_GLOB {
    input:
    path files

    output:
    path 'combined.txt'

    script:
    """
    cat *.txt > combined.txt
    """
}

process OPTIONAL_SOURCE {
    output:
    path 'main.txt', emit: main
    path 'optional.txt', optional: true, emit: optional

    script:
    """
    echo main > main.txt
    """
}

process READ_OPTIONAL_MAIN {
    input:
    path main

    output:
    path 'done.txt'

    script:
    """
    cat "$main" > done.txt
    """
}

process MULTI_OUTPUT_SOURCE {
    output:
    path 'sample.bam', emit: bam
    path 'sample.bai', emit: bai

    script:
    """
    echo bam > sample.bam
    echo bai > sample.bai
    echo tool-log > align.log
    echo scratch > scratch.tmp
    """
}

process READ_PAIR {
    input:
    path bam
    path bai

    output:
    path 'done.txt'

    script:
    """
    cat "$bam" "$bai" > done.txt
    """
}

process TUPLE_SOURCE {
    input:
    val sample

    output:
    tuple val(sample), path("${sample}.bam"), path("${sample}.bai")

    script:
    """
    echo bam > ${sample}.bam
    echo bai > ${sample}.bai
    """
}

process READ_TUPLE {
    input:
    tuple val(sample), path(bam), path(bai)

    output:
    path 'done.txt'

    script:
    """
    cat "$bam" "$bai" > done.txt
    """
}

process DIRECTORY_OUTPUT_SOURCE {
    output:
    path 'index'

    script:
    """
    mkdir -p index/nested
    echo index > index/data.bin
    echo nested > index/nested/data.bin
    echo tool-log > tool.log
    """
}

process READ_INDEX {
    input:
    path index

    output:
    path 'done.txt'

    script:
    """
    cat "$index/data.bin" "$index/nested/data.bin" > done.txt
    """
}

process OPAQUE_ALIAS_SOURCE {
    output:
    path 'opaque-source.txt'

    script:
    """
    echo opaque > opaque-source.txt
    """
}

process OPAQUE_ALIAS_CONSUMER {
    input:
    val source_path

    output:
    path 'opaque.done'

    script:
    """
    sleep 1
    cat "$source_path" > opaque.done
    """
}

process VAL_PASSTHROUGH {
    input:
    val source

    output:
    val source

    script:
    """
    true
    """
}

process FAST_DIR_READER {
    input:
    path bundle

    output:
    path 'fast.done'

    script:
    """
    cat "$bundle/item.txt" > fast.done
    """
}

process ENCLOSING_DIR_STAGE {
    input:
    path 'bundle/source.txt'

    output:
    path 'bundle'

    script:
    """
    echo note > bundle/note.txt
    """
}

process SYMLINKED_LOCAL_DIR_STAGE {
    input:
    path 'run_dir/source.txt'

    output:
    path 'final'

    script:
    """
    echo note > run_dir/note.txt
    ln -s run_dir final
    """
}

process CHILD_IN_DIR_SOURCE {
    input:
    val item

    output:
    path 'd/x.txt', emit: child
    path 'other.txt', emit: sibling

    script:
    """
    mkdir d
    echo child-payload-${item} > d/x.txt
    echo sibling-payload-${item} > other.txt
    """
}

process FAST_CHILD_READER {
    input:
    path child

    output:
    path 'fast.done'

    script:
    """
    cat "$child" > fast.done
    """
}

process SLOW_PARENT_DIR_RELAY {
    input:
    path dir

    output:
    path 'd/x.txt'

    script:
    """
    sleep 2
    cat "$dir/x.txt" > /dev/null
    """
}

process SLOW_WHOLE_DIR_RELAY {
    input:
    path dir

    output:
    path "$dir", includeInputs: true

    script:
    """
    sleep 2
    test -f "$dir/x.txt"
    """
}

process SLOW_PARENT_DIR_READER {
    input:
    path dir

    output:
    path 'slow.done'

    script:
    """
    sleep 2
    cat "$dir/x.txt" > slow.done
    """
}

process LEGACY_VAL_STAGED_INPUT_RELAY {
    input:
    path 'in.txt'

    output:
    val(file("${task.workDir}/in.txt"))

    script:
    """
    test -f in.txt
    """
}

process LEGACY_VAL_STAGED_INPUT_ALIAS_RELAY {
    input:
    path 'in.txt'

    output:
    val(file("${task.workDir}/alias.txt"))

    script:
    """
    ln -s in.txt alias.txt
    """
}

process DIR_WITH_DANGLING_LOCAL_LINK {
    input:
    path 'in.txt'

    output:
    path 'outdir'

    script:
    """
    cat in.txt > /dev/null
    mkdir outdir
    echo ok > outdir/data.txt
    ln -s missing_local outdir/broken
    """
}

process LEGACY_VAL_WORK_FILE_SOURCE {
    input:
    val item

    output:
    path 'd_path.txt', emit: unused_path
    path 'd_val.txt', emit: unused_val
    val(file("${task.workDir}/d_path.txt")), emit: ref_path
    val(file("${task.workDir}/d_val.txt")), emit: ref_val

    script:
    """
    echo path-payload-${item} > d_path.txt
    echo val-payload-${item} > d_val.txt
    """
}

process READ_LATE_BUNDLE {
    input:
    path bundle

    output:
    path 'consumed.txt'

    script:
    """
    sleep 2
    cat "$bundle/source.txt" "$bundle/note.txt" > consumed.txt
    """
}

workflow {
    if( params.scenario in ['external_default', 'external_stage_copy', 'external_reemit'] ) {
        external = file(params.external_path)
        java.nio.file.Files.createDirectories(external.parent)
        java.nio.file.Files.writeString(external, 'external-data\n')
    }

    if( params.scenario == 'nested_external_reemit' ) {
        external_dir = file(params.external_path)
        java.nio.file.Files.createDirectories(external_dir)
        java.nio.file.Files.writeString(external_dir.resolve('item.txt'), 'external-nested\n')
    }

    if( params.scenario == 'external_default' ) {
        COPY_EXTERNAL_DEFAULT(external)
        READ_LATE(COPY_EXTERNAL_DEFAULT.out)
    }
    else if( params.scenario == 'external_stage_copy' ) {
        COPY_EXTERNAL_STAGE_COPY(external)
        READ_LATE(COPY_EXTERNAL_STAGE_COPY.out)
    }
    else if( params.scenario == 'external_reemit' ) {
        PASSTHROUGH_DEFAULT(external)
        READ_LATE(PASSTHROUGH_DEFAULT.out)
    }
    else if( params.scenario == 'passthrough_default_ownership' ) {
        GENERATED_SOURCE()
        PASSTHROUGH_DEFAULT(GENERATED_SOURCE.out)
        READ_LATE(PASSTHROUGH_DEFAULT.out)
    }
    else if( params.scenario == 'passthrough_stage_copy' ) {
        GENERATED_SOURCE()
        PASSTHROUGH_STAGE_COPY(GENERATED_SOURCE.out)
        READ_LATE(PASSTHROUGH_STAGE_COPY.out)
    }
    else if( params.scenario == 'passthrough_terminal_ownership' ) {
        GENERATED_SOURCE()
        PASSTHROUGH_DEFAULT(GENERATED_SOURCE.out)
    }
    else if( params.scenario == 'nested_external_reemit' ) {
        NESTED_EXTERNAL_REEMIT(external_dir)
        READ_LATE(NESTED_EXTERNAL_REEMIT.out)
    }
    else if( params.scenario == 'nested_generated_reemit' ) {
        GENERATED_DIRECTORY_SOURCE()
        NESTED_UPSTREAM_REEMIT(GENERATED_DIRECTORY_SOURCE.out)
        READ_LATE(NESTED_UPSTREAM_REEMIT.out)
    }
    else if( params.scenario == 'symlink_output' ) {
        external = file(params.external_path)
        java.nio.file.Files.createDirectories(external.parent)
        java.nio.file.Files.writeString(external, 'external-target\n')
        SYMLINK_OUTPUT(external.toString())
        READ_LINK(SYMLINK_OUTPUT.out)
    }
    else if( params.scenario == 'directory_symlink' ) {
        external = file(params.external_path)
        java.nio.file.Files.createDirectories(external.parent)
        java.nio.file.Files.writeString(external, 'external-target\n')
        DIRECTORY_WITH_EXTERNAL_SYMLINK(external.toString())
        READ_DIRECTORY(DIRECTORY_WITH_EXTERNAL_SYMLINK.out)
    }
    else if( params.scenario == 'symlink_ancestor_descendant' ) {
        external_dir = file(params.external_path)
        java.nio.file.Files.createDirectories(external_dir)
        java.nio.file.Files.writeString(external_dir.resolve('item.txt'), 'external-symlink-descendant\n')
        SYMLINK_ANCESTOR_DESCENDANT(external_dir.toString())
        READ_LATE(SYMLINK_ANCESTOR_DESCENDANT.out.independent)
    }
    else if( params.scenario == 'glob_outputs' ) {
        GLOB_SOURCE()
        READ_GLOB(GLOB_SOURCE.out)
    }
    else if( params.scenario == 'optional_absent' ) {
        OPTIONAL_SOURCE()
        READ_OPTIONAL_MAIN(OPTIONAL_SOURCE.out.main)
    }
    else if( params.scenario == 'multi_output_side_files' ) {
        MULTI_OUTPUT_SOURCE()
        READ_PAIR(MULTI_OUTPUT_SOURCE.out.bam, MULTI_OUTPUT_SOURCE.out.bai)
    }
    else if( params.scenario == 'tuple_outputs' ) {
        TUPLE_SOURCE(Channel.of('sample1'))
        READ_TUPLE(TUPLE_SOURCE.out)
    }
    else if( params.scenario == 'directory_output' ) {
        DIRECTORY_OUTPUT_SOURCE()
        READ_INDEX(DIRECTORY_OUTPUT_SOURCE.out)
    }
    else if( params.scenario == 'opaque_path_alias' ) {
        OPAQUE_ALIAS_SOURCE()
        alias = OPAQUE_ALIAS_SOURCE.out.map { path -> path.toString() }
        OPAQUE_ALIAS_CONSUMER(alias)
    }
    else if( params.scenario == 'legacy_val_passthrough' ) {
        GENERATED_SOURCE()
        VAL_PASSTHROUGH(GENERATED_SOURCE.out)
        READ_LATE(VAL_PASSTHROUGH.out)
    }
    else if( params.scenario == 'directory_child_active_hold' ) {
        GENERATED_DIRECTORY_SOURCE()
        FAST_DIR_READER(GENERATED_DIRECTORY_SOURCE.out)
        READ_LATE(GENERATED_DIRECTORY_SOURCE.out.map { dir -> dir.resolve('item.txt') })
    }
    else if( params.scenario == 'directory_enclosing_staged_input' ) {
        GENERATED_SOURCE()
        ENCLOSING_DIR_STAGE(GENERATED_SOURCE.out)
        READ_LATE_BUNDLE(ENCLOSING_DIR_STAGE.out)
    }
    else if( params.scenario == 'symlinked_local_dir_staged_input' ) {
        GENERATED_SOURCE()
        SYMLINKED_LOCAL_DIR_STAGE(GENERATED_SOURCE.out)
        READ_LATE_BUNDLE(SYMLINKED_LOCAL_DIR_STAGE.out)
    }
    else if( params.scenario == 'parent_dir_hold_reexport' ) {
        CHILD_IN_DIR_SOURCE(Channel.of(1))
        FAST_CHILD_READER(CHILD_IN_DIR_SOURCE.out.child)
        SLOW_PARENT_DIR_RELAY(CHILD_IN_DIR_SOURCE.out.child.map { it.parent })
        READ_LATE(SLOW_PARENT_DIR_RELAY.out)
    }
    else if( params.scenario == 'parent_dir_exact_reexport' ) {
        CHILD_IN_DIR_SOURCE(Channel.of(1))
        FAST_CHILD_READER(CHILD_IN_DIR_SOURCE.out.child)
        SLOW_WHOLE_DIR_RELAY(CHILD_IN_DIR_SOURCE.out.child.map { it.parent })
        SLOW_PARENT_DIR_READER(SLOW_WHOLE_DIR_RELAY.out)
    }
    else if( params.scenario == 'parent_dir_hold_plain' ) {
        CHILD_IN_DIR_SOURCE(Channel.of(1))
        FAST_CHILD_READER(CHILD_IN_DIR_SOURCE.out.child)
        SLOW_PARENT_DIR_READER(CHILD_IN_DIR_SOURCE.out.child.map { it.parent })
    }
    else if( params.scenario == 'legacy_val_work_file_output' ) {
        LEGACY_VAL_WORK_FILE_SOURCE(Channel.of(1))
        READ_LATE(LEGACY_VAL_WORK_FILE_SOURCE.out.ref_path)
        OPAQUE_ALIAS_CONSUMER(LEGACY_VAL_WORK_FILE_SOURCE.out.ref_val)
    }
    else if( params.scenario == 'legacy_val_staged_input' ) {
        GENERATED_SOURCE()
        LEGACY_VAL_STAGED_INPUT_RELAY(GENERATED_SOURCE.out)
        READ_LATE(LEGACY_VAL_STAGED_INPUT_RELAY.out)
    }
    else if( params.scenario == 'legacy_val_staged_input_alias' ) {
        GENERATED_SOURCE()
        LEGACY_VAL_STAGED_INPUT_ALIAS_RELAY(GENERATED_SOURCE.out)
        READ_LATE(LEGACY_VAL_STAGED_INPUT_ALIAS_RELAY.out)
    }
    else if( params.scenario == 'directory_dangling_local_symlink' ) {
        GENERATED_SOURCE()
        DIR_WITH_DANGLING_LOCAL_LINK(GENERATED_SOURCE.out)
    }
}

/*
 * mapreduce.h - tiny self-made MapReduce framework in C (v2).
 *
 * Changes from v1 (WordCount):
 *   - values are strings instead of long
 *   - several input files (one per laptop); each file is cut into splits
 *   - the combiner also runs while mapping, whenever a partition buffer
 *     grows too big (like a Hadoop "spill"), so memory stays small
 *   - mr_input_name() tells the mapper which file its line comes from
 *
 * The user writes map() and reduce(). The framework does the rest:
 * splitting, scheduling map/reduce tasks on threads, partitioning
 * (hash(key) % R), intermediate files on disk, shuffle & sort, output.
 */
#ifndef MAPREDUCE_H
#define MAPREDUCE_H

#include <stddef.h>

typedef struct mr_ctx mr_ctx;

/* Emit one <key, value> pair. key must not contain '\t' or '\n',
 * value must not contain '\n'. */
void mr_emit(mr_ctx *ctx, const char *key, const char *value);

/* Name of the input file the current map task reads (without folder
 * and extension), e.g. "laptop1" for "data/laptop1.txt". */
const char *mr_input_name(mr_ctx *ctx);

/* map(): called once per input line. */
typedef void (*mr_mapper)(const char *line, mr_ctx *ctx);

/* reduce(): called once per distinct key with all its values.
 * The values array may be reordered by the reducer. */
typedef void (*mr_reducer)(const char *key, char **values, size_t n,
                           mr_ctx *ctx);

typedef struct {
    const char **inputs;      /* input files                                */
    int n_inputs;
    int splits_per_input;     /* map tasks per file: M = n_inputs * splits  */
    int n_reduce;             /* R: number of reduce tasks / partitions     */
    const char *work_dir;     /* intermediate: work_dir/map-i-part-j.txt    */
    const char *output_dir;   /* results:      output_dir/part-j.txt        */
    mr_mapper mapper;
    mr_reducer reducer;
    mr_reducer combiner;      /* optional, or NULL                          */
    int verbose;
} mr_job;

/* Run the whole job. Returns 0 on success. */
int mr_run(const mr_job *job);

#endif

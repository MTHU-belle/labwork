/*
 * mapreduce.h - a tiny, self-made MapReduce framework in C.
 *
 * The user only writes two functions, map() and reduce().
 * The framework (master) handles everything else:
 *   - splitting the input into M splits (on line boundaries)
 *   - scheduling M map tasks and R reduce tasks on worker threads
 *   - partitioning intermediate <key, value> pairs: hash(key) % R
 *   - persisting intermediate results to local disk
 *   - shuffle & sort (group values that share the same key)
 *   - writing one output file per reducer
 */
#ifndef MAPREDUCE_H
#define MAPREDUCE_H

#include <stddef.h>

/* Opaque context handed to the user code; pass it back to emit(). */
typedef struct mr_ctx mr_ctx;

/* Emit one intermediate (from map) or final (from reduce) pair. */
void mr_emit(mr_ctx *ctx, const char *key, long value);

/* map(): called once per input line. */
typedef void (*mr_mapper)(const char *line, mr_ctx *ctx);

/* reduce(): called once per distinct key with all its values. */
typedef void (*mr_reducer)(const char *key, const long *values, size_t n,
                           mr_ctx *ctx);

typedef struct {
    const char *input_path;   /* text file to process                    */
    const char *work_dir;     /* intermediate files: work_dir/map-i-j.txt */
    const char *output_dir;   /* results:            output_dir/part-j.txt*/
    int n_map;                /* M: number of map tasks / splits          */
    int n_reduce;             /* R: number of reduce tasks / partitions   */
    mr_mapper mapper;
    mr_reducer reducer;
    mr_reducer combiner;      /* optional local reduce after map, or NULL */
    int verbose;
} mr_job;

/* Run the whole job. Returns 0 on success. */
int mr_run(const mr_job *job);

#endif

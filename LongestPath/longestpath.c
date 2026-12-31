/*
 * longestpath.c - find the longest path(s) in the output of `find /`
 * of several laptops, with the tiny MapReduce framework.
 *
 * Usage: longestpath [-s splits_per_file] [-r n_reduce] laptop1.txt laptop2.txt ...
 *
 *   map(line)                -> <"longest", "laptop \t path">
 *   combiner/reduce(key, vs) -> only the value(s) whose path is the longest
 *
 * Length = number of characters (UTF-8 code points) of the path.
 * Ties are kept, so the output can contain several paths.
 */
#include "mapreduce.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define KEY "longest"

/* number of UTF-8 characters (bytes that are not 10xxxxxx) */
static size_t utf8_len(const char *s)
{
    size_t n = 0;
    for (; *s; s++)
        if (((unsigned char)*s & 0xC0) != 0x80) n++;
    return n;
}

/* value = "laptop\tpath" -> path */
static const char *path_of(const char *value)
{
    const char *tab = strchr(value, '\t');
    return tab ? tab + 1 : value;
}

/* map(): one line of `find /` = one full path */
static void lp_map(const char *line, mr_ctx *ctx)
{
    const char *laptop = mr_input_name(ctx);
    char *value;
    size_t a, b;

    if (!*line) return;                      /* skip empty lines */
    a = strlen(laptop);
    b = strlen(line);
    value = malloc(a + b + 2);
    if (!value) return;
    memcpy(value, laptop, a);
    value[a] = '\t';
    memcpy(value + a + 1, line, b + 1);
    mr_emit(ctx, KEY, value);
    free(value);
}

static int str_cmp(const void *a, const void *b)
{
    return strcmp(*(char *const *)a, *(char *const *)b);
}

/* reduce(): keep only the longest path(s), without duplicates.
 * Also used as combiner: max is associative and commutative. */
static void lp_reduce(const char *key, char **values, size_t n, mr_ctx *ctx)
{
    size_t i, best = 0;
    for (i = 0; i < n; i++) {
        size_t len = utf8_len(path_of(values[i]));
        if (len > best) best = len;
    }
    qsort(values, n, sizeof *values, str_cmp);
    for (i = 0; i < n; i++) {
        if (utf8_len(path_of(values[i])) != best) continue;
        if (i > 0 && strcmp(values[i], values[i - 1]) == 0) continue;
        mr_emit(ctx, key, values[i]);
    }
}

static void print_result(const char *out_dir, int n_reduce)
{
    char path[1024], line[65536];
    int r, first = 1;
    for (r = 0; r < n_reduce; r++) {
        FILE *f;
        snprintf(path, sizeof path, "%s/part-%d.txt", out_dir, r);
        f = fopen(path, "r");
        if (!f) continue;
        while (fgets(line, sizeof line, f)) {
            char *laptop = strchr(line, '\t'), *p;
            size_t n = strlen(line);
            if (n && line[n - 1] == '\n') line[n - 1] = '\0';
            if (!laptop) continue;
            laptop++;
            p = strchr(laptop, '\t');
            if (!p) continue;
            *p++ = '\0';
            if (first) {
                printf("Longest path(s): %lu characters\n", (unsigned long)utf8_len(p));
                first = 0;
            }
            printf("  [%s] %s\n", laptop, p);
        }
        fclose(f);
    }
    if (first) printf("no path found\n");
}

int main(int argc, char **argv)
{
    mr_job job;
    int i = 1;

    memset(&job, 0, sizeof job);
    job.splits_per_input = 2;
    job.n_reduce = 1;
    while (i + 1 < argc && argv[i][0] == '-') {
        if (strcmp(argv[i], "-s") == 0) job.splits_per_input = atoi(argv[i + 1]);
        else if (strcmp(argv[i], "-r") == 0) job.n_reduce = atoi(argv[i + 1]);
        else break;
        i += 2;
    }
    if (i >= argc) {
        fprintf(stderr, "usage: %s [-s splits_per_file] [-r n_reduce] laptop1.txt [laptop2.txt ...]\n", argv[0]);
        return 1;
    }
    job.inputs = (const char **)(argv + i);
    job.n_inputs = argc - i;
    job.work_dir = "intermediate";
    job.output_dir = "output";
    job.mapper = lp_map;
    job.reducer = lp_reduce;
    job.combiner = lp_reduce;
    job.verbose = 1;

    if (mr_run(&job)) return 1;
    print_result(job.output_dir, job.n_reduce);
    return 0;
}

/*
 * wordcount.c - Word Count on top of the tiny MapReduce framework.
 *
 * Usage: wordcount <input.txt> [n_map] [n_reduce] [output_dir]
 *
 * The user code is only map() and reduce(); everything else
 * (splitting, scheduling, shuffle & sort, files) is done by mapreduce.c.
 */
#include "mapreduce.h"

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* map(line) -> <word, 1> for every word in the line.
 * A word is a maximal run of letters/digits, lower-cased, so
 * "witch-bitches," gives <witch,1> <bitches,1>. */
static void wc_map(const char *line, mr_ctx *ctx)
{
    char word[256];
    size_t n = 0;
    const char *p = line;
    for (;; p++) {
        unsigned char c = (unsigned char)*p;
        if (c && isalnum(c)) {
            if (n < sizeof word - 1) word[n++] = (char)tolower(c);
        } else {
            if (n) {
                word[n] = '\0';
                mr_emit(ctx, word, 1);
                n = 0;
            }
            if (!c) break;
        }
    }
}

/* reduce(word, [c1, c2, ...]) -> <word, c1 + c2 + ...>
 * Also used as the combiner: summing is associative and commutative. */
static void wc_reduce(const char *key, const long *values, size_t n, mr_ctx *ctx)
{
    long sum = 0;
    size_t i;
    for (i = 0; i < n; i++) sum += values[i];
    mr_emit(ctx, key, sum);
}

/* --- Pretty print: merge part-*.txt and sort by count desc ---------- */
typedef struct { char word[256]; long count; } entry;

static int by_count(const void *a, const void *b)
{
    const entry *x = a, *y = b;
    if (x->count != y->count) return x->count < y->count ? 1 : -1;
    return strcmp(x->word, y->word);
}

static void print_result(const char *out_dir, int n_reduce, int top)
{
    entry *e = NULL;
    size_t n = 0, cap = 0, i;
    long total = 0;
    int r;
    char path[1024];

    for (r = 0; r < n_reduce; r++) {
        FILE *f;
        snprintf(path, sizeof path, "%s/part-%d.txt", out_dir, r);
        f = fopen(path, "r");
        if (!f) continue;
        for (;;) {
            if (n == cap) {
                cap = cap ? cap * 2 : 256;
                e = realloc(e, cap * sizeof *e);
                if (!e) { fclose(f); return; }
            }
            if (fscanf(f, "%255s %ld", e[n].word, &e[n].count) != 2) break;
            total += e[n].count;
            n++;
        }
        fclose(f);
    }
    qsort(e, n, sizeof *e, by_count);
    printf("%lu distinct words, %ld words in total\n", (unsigned long)n, total);
    for (i = 0; i < n && (top <= 0 || (int)i < top); i++)
        printf("<%s, %ld>\n", e[i].word, e[i].count);
    free(e);
}

int main(int argc, char **argv)
{
    mr_job job;
    if (argc < 2) {
        fprintf(stderr, "usage: %s <input.txt> [n_map=4] [n_reduce=2] [output_dir=output]\n", argv[0]);
        return 1;
    }
    memset(&job, 0, sizeof job);
    job.input_path = argv[1];
    job.n_map = argc > 2 ? atoi(argv[2]) : 4;
    job.n_reduce = argc > 3 ? atoi(argv[3]) : 2;
    job.output_dir = argc > 4 ? argv[4] : "output";
    job.work_dir = "intermediate";
    job.mapper = wc_map;
    job.reducer = wc_reduce;
    job.combiner = wc_reduce;
    job.verbose = 1;

    if (mr_run(&job)) return 1;
    print_result(job.output_dir, job.n_reduce, 20);
    return 0;
}

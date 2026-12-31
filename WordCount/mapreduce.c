/*
 * mapreduce.c - implementation of the tiny MapReduce framework.
 *
 * Execution model (one process, one thread per task):
 *
 *   master: load input, cut it into M splits on '\n' boundaries
 *   map phase:     M threads, task i runs map() on every line of split i,
 *                  pairs go to partition hash(key) % R, (optional combiner),
 *                  then each partition is written to work_dir/map-i-part-j.txt
 *   barrier:       master waits for every map task (join)
 *   reduce phase:  R threads, task j reads map-*-part-j.txt (shuffle),
 *                  sorts pairs by key (sort), calls reduce() once per key,
 *                  writes output_dir/part-j.txt
 *
 * Fault tolerance: a task that fails is simply re-executed by the master
 * (map tasks have no dependencies; reduce tasks only depend on intermediate
 * files that are already persisted on disk).
 */
#include "mapreduce.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <direct.h>
#include <windows.h>
#define MKDIR(p) _mkdir(p)
typedef HANDLE thread_t;
#else
#include <pthread.h>
#include <sys/stat.h>
#define MKDIR(p) mkdir((p), 0755)
typedef pthread_t thread_t;
#endif

#define MAX_RETRIES 3

/* ------------------------------------------------------------------ */
/* Dynamic list of <key, value> pairs                                  */
/* ------------------------------------------------------------------ */
typedef struct {
    char *key;
    long value;
} kv_t;

typedef struct {
    kv_t *items;
    size_t len, cap;
} kv_list;

static int kv_push(kv_list *l, const char *key, long value)
{
    if (l->len == l->cap) {
        size_t ncap = l->cap ? l->cap * 2 : 64;
        kv_t *n = realloc(l->items, ncap * sizeof *n);
        if (!n) return -1;
        l->items = n;
        l->cap = ncap;
    }
    l->items[l->len].key = malloc(strlen(key) + 1);
    if (!l->items[l->len].key) return -1;
    strcpy(l->items[l->len].key, key);
    l->items[l->len].value = value;
    l->len++;
    return 0;
}

static void kv_free(kv_list *l)
{
    size_t i;
    for (i = 0; i < l->len; i++) free(l->items[i].key);
    free(l->items);
    l->items = NULL;
    l->len = l->cap = 0;
}

static int kv_cmp(const void *a, const void *b)
{
    return strcmp(((const kv_t *)a)->key, ((const kv_t *)b)->key);
}

/* ------------------------------------------------------------------ */
/* Context given to user code                                          */
/* ------------------------------------------------------------------ */
enum { CTX_MAP, CTX_LIST, CTX_FILE };

struct mr_ctx {
    int mode;
    int n_parts;        /* CTX_MAP: number of partitions (R)          */
    kv_list *parts;     /* CTX_MAP: one list per partition             */
    kv_list *list;      /* CTX_LIST: combiner output                   */
    FILE *out;          /* CTX_FILE: reducer output                    */
    int error;
};

/* djb2 string hash, used by the partitioner */
static unsigned long hash_str(const char *s)
{
    unsigned long h = 5381;
    int c;
    while ((c = (unsigned char)*s++)) h = h * 33 + c;
    return h;
}

void mr_emit(mr_ctx *ctx, const char *key, long value)
{
    switch (ctx->mode) {
    case CTX_MAP: {
        int p = (int)(hash_str(key) % (unsigned long)ctx->n_parts);
        if (kv_push(&ctx->parts[p], key, value)) ctx->error = 1;
        break;
    }
    case CTX_LIST:
        if (kv_push(ctx->list, key, value)) ctx->error = 1;
        break;
    case CTX_FILE:
        if (fprintf(ctx->out, "%s\t%ld\n", key, value) < 0) ctx->error = 1;
        break;
    }
}

/* Sort a list, group equal keys, and feed every group to fn(). */
static int group_and_apply(kv_list *l, mr_reducer fn, mr_ctx *ctx)
{
    size_t i = 0, j, k;
    long *vals = NULL;
    size_t vcap = 0;

    qsort(l->items, l->len, sizeof(kv_t), kv_cmp);
    while (i < l->len) {
        j = i;
        while (j < l->len && strcmp(l->items[j].key, l->items[i].key) == 0) j++;
        if (j - i > vcap) {
            long *n = realloc(vals, (j - i) * sizeof *n);
            if (!n) { free(vals); return -1; }
            vals = n;
            vcap = j - i;
        }
        for (k = i; k < j; k++) vals[k - i] = l->items[k].value;
        fn(l->items[i].key, vals, j - i, ctx);
        if (ctx->error) { free(vals); return -1; }
        i = j;
    }
    free(vals);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Tasks                                                               */
/* ------------------------------------------------------------------ */
typedef struct {
    const mr_job *job;
    int id;
    const char *begin, *end;   /* map task: the split [begin, end) */
    int status;                /* 0 = ok, -1 = failed                */
} task_t;

static void inter_path(char *buf, size_t sz, const mr_job *job, int m, int r)
{
    snprintf(buf, sz, "%s/map-%d-part-%d.txt", job->work_dir, m, r);
}

static int run_map_task(task_t *t)
{
    const mr_job *job = t->job;
    mr_ctx ctx;
    kv_list *parts;
    char *line = NULL;
    size_t lcap = 0;
    const char *p = t->begin;
    long n_lines = 0, n_pairs = 0;
    int r, rc = 0;

    parts = calloc((size_t)job->n_reduce, sizeof *parts);
    if (!parts) return -1;
    memset(&ctx, 0, sizeof ctx);
    ctx.mode = CTX_MAP;
    ctx.n_parts = job->n_reduce;
    ctx.parts = parts;

    /* 1. map(): once per line of the split */
    while (p < t->end) {
        const char *nl = memchr(p, '\n', (size_t)(t->end - p));
        size_t len = nl ? (size_t)(nl - p) : (size_t)(t->end - p);
        if (len + 1 > lcap) {
            char *n = realloc(line, len + 1);
            if (!n) { rc = -1; goto done; }
            line = n;
            lcap = len + 1;
        }
        memcpy(line, p, len);
        line[len] = '\0';
        if (len && line[len - 1] == '\r') line[len - 1] = '\0';
        job->mapper(line, &ctx);
        if (ctx.error) { rc = -1; goto done; }
        n_lines++;
        p += len + (nl ? 1 : 0);
    }

    /* 2. optional combiner: local reduce of each partition */
    if (job->combiner) {
        for (r = 0; r < job->n_reduce; r++) {
            kv_list combined = {0};
            mr_ctx cctx;
            memset(&cctx, 0, sizeof cctx);
            cctx.mode = CTX_LIST;
            cctx.list = &combined;
            if (group_and_apply(&parts[r], job->combiner, &cctx)) {
                kv_free(&combined);
                rc = -1;
                goto done;
            }
            kv_free(&parts[r]);
            parts[r] = combined;
        }
    }

    /* 3. persist each partition to local disk */
    for (r = 0; r < job->n_reduce; r++) {
        char path[1024];
        size_t i;
        FILE *f;
        inter_path(path, sizeof path, job, t->id, r);
        f = fopen(path, "w");
        if (!f) { rc = -1; goto done; }
        for (i = 0; i < parts[r].len; i++)
            fprintf(f, "%s\t%ld\n", parts[r].items[i].key, parts[r].items[i].value);
        n_pairs += (long)parts[r].len;
        if (fclose(f)) { rc = -1; goto done; }
    }
    if (job->verbose)
        fprintf(stderr, "[map %d] %ld lines -> %ld pairs\n", t->id, n_lines, n_pairs);

done:
    for (r = 0; r < job->n_reduce; r++) kv_free(&parts[r]);
    free(parts);
    free(line);
    return rc;
}

static int run_reduce_task(task_t *t)
{
    const mr_job *job = t->job;
    kv_list all = {0};
    char path[1024], buf[4096];
    mr_ctx ctx;
    int m, rc = 0;
    FILE *out;

    /* 1. shuffle: fetch partition id from every mapper */
    for (m = 0; m < job->n_map; m++) {
        FILE *f;
        inter_path(path, sizeof path, job, m, t->id);
        f = fopen(path, "r");
        if (!f) { kv_free(&all); return -1; }
        while (fgets(buf, sizeof buf, f)) {
            char *tab = strchr(buf, '\t');
            if (!tab) continue;
            *tab = '\0';
            if (kv_push(&all, buf, strtol(tab + 1, NULL, 10))) {
                fclose(f);
                kv_free(&all);
                return -1;
            }
        }
        fclose(f);
    }

    /* 2. sort + group, 3. reduce() once per key */
    snprintf(path, sizeof path, "%s/part-%d.txt", job->output_dir, t->id);
    out = fopen(path, "w");
    if (!out) { kv_free(&all); return -1; }
    memset(&ctx, 0, sizeof ctx);
    ctx.mode = CTX_FILE;
    ctx.out = out;
    if (group_and_apply(&all, job->reducer, &ctx)) rc = -1;
    if (fclose(out)) rc = -1;
    if (job->verbose)
        fprintf(stderr, "[reduce %d] %lu pairs in\n", t->id, (unsigned long)all.len);
    kv_free(&all);
    return rc;
}

/* ------------------------------------------------------------------ */
/* Portable threads                                                    */
/* ------------------------------------------------------------------ */
typedef int (*task_fn)(task_t *);
typedef struct { task_fn fn; task_t *task; } thread_arg;

static void task_body(thread_arg *a)
{
    int attempt;
    for (attempt = 1; attempt <= MAX_RETRIES; attempt++) {
        a->task->status = a->fn(a->task);
        if (a->task->status == 0) return;
        fprintf(stderr, "task %d failed (attempt %d), retrying\n", a->task->id, attempt);
    }
}

#ifdef _WIN32
static DWORD WINAPI thread_main(LPVOID p) { task_body((thread_arg *)p); return 0; }
static int thread_start(thread_t *t, thread_arg *a)
{
    *t = CreateThread(NULL, 0, thread_main, a, 0, NULL);
    return *t ? 0 : -1;
}
static void thread_join(thread_t t) { WaitForSingleObject(t, INFINITE); CloseHandle(t); }
#else
static void *thread_main(void *p) { task_body((thread_arg *)p); return NULL; }
static int thread_start(thread_t *t, thread_arg *a) { return pthread_create(t, NULL, thread_main, a); }
static void thread_join(thread_t t) { pthread_join(t, NULL); }
#endif

/* Start n tasks in parallel and wait for all of them (barrier). */
static int run_phase(task_t *tasks, int n, task_fn fn)
{
    thread_t *th = malloc((size_t)n * sizeof *th);
    thread_arg *args = malloc((size_t)n * sizeof *args);
    char *started = calloc((size_t)n, 1);
    int i, rc = 0;
    if (!th || !args || !started) { free(th); free(args); free(started); return -1; }
    for (i = 0; i < n; i++) {
        args[i].fn = fn;
        args[i].task = &tasks[i];
        if (thread_start(&th[i], &args[i]) == 0) started[i] = 1;
        else task_body(&args[i]);               /* no thread: run inline */
    }
    for (i = 0; i < n; i++) if (started[i]) thread_join(th[i]);
    for (i = 0; i < n; i++) if (tasks[i].status) rc = -1;
    free(th);
    free(args);
    free(started);
    return rc;
}

/* ------------------------------------------------------------------ */
/* Master                                                              */
/* ------------------------------------------------------------------ */
static char *read_file(const char *path, size_t *size)
{
    FILE *f = fopen(path, "rb");
    char *buf;
    long n;
    if (!f) return NULL;
    fseek(f, 0, SEEK_END);
    n = ftell(f);
    fseek(f, 0, SEEK_SET);
    buf = malloc((size_t)n + 1);
    if (buf && fread(buf, 1, (size_t)n, f) != (size_t)n) { free(buf); buf = NULL; }
    fclose(f);
    if (buf) { buf[n] = '\0'; *size = (size_t)n; }
    return buf;
}

static int ensure_dir(const char *path)
{
    if (MKDIR(path) == 0 || errno == EEXIST) return 0;
    return -1;
}

int mr_run(const mr_job *job)
{
    size_t size, chunk;
    char *data;
    task_t *maps, *reds;
    const char *cur;
    int i, rc = -1;

    if (job->n_map < 1 || job->n_reduce < 1 || !job->mapper || !job->reducer) return -1;
    if (ensure_dir(job->work_dir) || ensure_dir(job->output_dir)) {
        fprintf(stderr, "cannot create %s or %s\n", job->work_dir, job->output_dir);
        return -1;
    }
    data = read_file(job->input_path, &size);
    if (!data) { fprintf(stderr, "cannot read %s\n", job->input_path); return -1; }

    maps = calloc((size_t)job->n_map, sizeof *maps);
    reds = calloc((size_t)job->n_reduce, sizeof *reds);
    if (!maps || !reds) goto out;

    /* split input into M pieces of ~equal size, cut after a '\n' */
    chunk = size / (size_t)job->n_map + 1;
    cur = data;
    for (i = 0; i < job->n_map; i++) {
        const char *end = (i == job->n_map - 1) ? data + size : cur + chunk;
        if (end > data + size) end = data + size;
        while (end < data + size && end > data && end[-1] != '\n') end++;
        maps[i].job = job;
        maps[i].id = i;
        maps[i].begin = cur;
        maps[i].end = end;
        cur = end;
    }

    if (job->verbose) fprintf(stderr, "== map phase: %d tasks\n", job->n_map);
    if (run_phase(maps, job->n_map, run_map_task)) { fprintf(stderr, "map phase failed\n"); goto out; }

    for (i = 0; i < job->n_reduce; i++) { reds[i].job = job; reds[i].id = i; }
    if (job->verbose) fprintf(stderr, "== reduce phase: %d tasks\n", job->n_reduce);
    if (run_phase(reds, job->n_reduce, run_reduce_task)) { fprintf(stderr, "reduce phase failed\n"); goto out; }

    rc = 0;
out:
    free(maps);
    free(reds);
    free(data);
    return rc;
}

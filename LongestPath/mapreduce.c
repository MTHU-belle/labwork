/*
 * mapreduce.c - implementation of the tiny MapReduce framework (v2).
 *
 *   master:       read every input file, cut each one into splits on '\n'
 *   map phase:    one thread per split; map() on every line; pairs go to
 *                 partition hash(key) % R; the combiner shrinks a partition
 *                 whenever it grows past SPILL_LIMIT and once at the end;
 *                 partitions are written to work_dir/map-i-part-j.txt
 *   barrier:      master joins all map threads
 *   reduce phase: one thread per partition j; read map-*-part-j.txt
 *                 (shuffle), sort by key, reduce() per key,
 *                 write output_dir/part-j.txt
 *   faults:       a failed task is re-executed (up to MAX_RETRIES times)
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
#define SPILL_LIMIT 4096

static char *str_dup(const char *s)
{
    size_t n = strlen(s) + 1;
    char *d = malloc(n);
    if (d) memcpy(d, s, n);
    return d;
}

/* ------------------------------------------------------------------ */
/* Dynamic list of <key, value> pairs                                  */
/* ------------------------------------------------------------------ */
typedef struct { char *key, *value; } kv_t;
typedef struct { kv_t *items; size_t len, cap; } kv_list;

static int kv_push(kv_list *l, const char *key, const char *value)
{
    if (l->len == l->cap) {
        size_t ncap = l->cap ? l->cap * 2 : 64;
        kv_t *n = realloc(l->items, ncap * sizeof *n);
        if (!n) return -1;
        l->items = n;
        l->cap = ncap;
    }
    l->items[l->len].key = str_dup(key);
    l->items[l->len].value = str_dup(value);
    if (!l->items[l->len].key || !l->items[l->len].value) {
        free(l->items[l->len].key);
        free(l->items[l->len].value);
        return -1;
    }
    l->len++;
    return 0;
}

static void kv_free(kv_list *l)
{
    size_t i;
    for (i = 0; i < l->len; i++) { free(l->items[i].key); free(l->items[i].value); }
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
    int n_parts;            /* CTX_MAP */
    kv_list *parts;         /* CTX_MAP */
    mr_reducer combiner;    /* CTX_MAP */
    const char *input_name; /* CTX_MAP */
    kv_list *list;          /* CTX_LIST */
    FILE *out;              /* CTX_FILE */
    int error;
};

static unsigned long hash_str(const char *s)   /* djb2 */
{
    unsigned long h = 5381;
    int c;
    while ((c = (unsigned char)*s++)) h = h * 33 + c;
    return h;
}

/* Sort a list by key, group equal keys, call fn(key, values, n, ctx). */
static int group_and_apply(kv_list *l, mr_reducer fn, mr_ctx *ctx)
{
    size_t i = 0, j, k, vcap = 0;
    char **vals = NULL;

    qsort(l->items, l->len, sizeof(kv_t), kv_cmp);
    while (i < l->len) {
        j = i;
        while (j < l->len && strcmp(l->items[j].key, l->items[i].key) == 0) j++;
        if (j - i > vcap) {
            char **n = realloc(vals, (j - i) * sizeof *n);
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

/* Replace list *l by combiner(l). */
static int combine(kv_list *l, mr_reducer combiner)
{
    kv_list out = {0};
    mr_ctx c;
    memset(&c, 0, sizeof c);
    c.mode = CTX_LIST;
    c.list = &out;
    if (group_and_apply(l, combiner, &c)) { kv_free(&out); return -1; }
    kv_free(l);
    *l = out;
    return 0;
}

void mr_emit(mr_ctx *ctx, const char *key, const char *value)
{
    switch (ctx->mode) {
    case CTX_MAP: {
        int p = (int)(hash_str(key) % (unsigned long)ctx->n_parts);
        kv_list *l = &ctx->parts[p];
        if (kv_push(l, key, value)) { ctx->error = 1; break; }
        if (ctx->combiner && l->len >= SPILL_LIMIT && combine(l, ctx->combiner))
            ctx->error = 1;
        break;
    }
    case CTX_LIST:
        if (kv_push(ctx->list, key, value)) ctx->error = 1;
        break;
    case CTX_FILE:
        if (fprintf(ctx->out, "%s\t%s\n", key, value) < 0) ctx->error = 1;
        break;
    }
}

const char *mr_input_name(mr_ctx *ctx)
{
    return ctx->input_name ? ctx->input_name : "";
}

/* Read one line of any length (without '\n'); returns 0 at EOF. */
static int read_line(FILE *f, char **buf, size_t *cap)
{
    size_t len = 0;
    if (!*buf) {
        *cap = 1024;
        *buf = malloc(*cap);
        if (!*buf) return 0;
    }
    while (fgets(*buf + len, (int)(*cap - len), f)) {
        len += strlen(*buf + len);
        if (len && (*buf)[len - 1] == '\n') { (*buf)[len - 1] = '\0'; return 1; }
        if (len + 1 >= *cap) {
            char *n = realloc(*buf, *cap * 2);
            if (!n) return 0;
            *buf = n;
            *cap *= 2;
        }
    }
    return len > 0;
}

/* ------------------------------------------------------------------ */
/* Tasks                                                               */
/* ------------------------------------------------------------------ */
typedef struct {
    const mr_job *job;
    int id;
    const char *begin, *end;   /* map: split [begin, end)  */
    const char *input_name;    /* map: laptop name          */
    int status;
} task_t;

static void inter_path(char *buf, size_t sz, const mr_job *job, int m, int r)
{
    snprintf(buf, sz, "%s/map-%d-part-%d.txt", job->work_dir, m, r);
}

static int n_map_tasks(const mr_job *job)
{
    return job->n_inputs * job->splits_per_input;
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
    ctx.combiner = job->combiner;
    ctx.input_name = t->input_name;

    /* 1. map() on every line of the split */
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

    /* 2. final combine + 3. persist partitions to local disk */
    for (r = 0; r < job->n_reduce; r++) {
        char path[1024];
        size_t i;
        FILE *f;
        if (job->combiner && combine(&parts[r], job->combiner)) { rc = -1; goto done; }
        inter_path(path, sizeof path, job, t->id, r);
        f = fopen(path, "w");
        if (!f) { rc = -1; goto done; }
        for (i = 0; i < parts[r].len; i++)
            fprintf(f, "%s\t%s\n", parts[r].items[i].key, parts[r].items[i].value);
        n_pairs += (long)parts[r].len;
        if (fclose(f)) { rc = -1; goto done; }
    }
    if (job->verbose)
        fprintf(stderr, "[map %d] %s: %ld lines -> %ld pairs\n",
                t->id, t->input_name, n_lines, n_pairs);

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
    char path[1024], *line = NULL;
    size_t lcap = 0;
    mr_ctx ctx;
    int m, rc = 0;
    FILE *out;

    /* 1. shuffle: fetch partition t->id from every map task */
    for (m = 0; m < n_map_tasks(job); m++) {
        FILE *f;
        inter_path(path, sizeof path, job, m, t->id);
        f = fopen(path, "r");
        if (!f) { rc = -1; goto done; }
        while (read_line(f, &line, &lcap)) {
            char *tab = strchr(line, '\t');
            if (!tab) continue;
            *tab = '\0';
            if (kv_push(&all, line, tab + 1)) { fclose(f); rc = -1; goto done; }
        }
        fclose(f);
    }

    /* 2. sort + group, 3. reduce() once per key */
    snprintf(path, sizeof path, "%s/part-%d.txt", job->output_dir, t->id);
    out = fopen(path, "w");
    if (!out) { rc = -1; goto done; }
    memset(&ctx, 0, sizeof ctx);
    ctx.mode = CTX_FILE;
    ctx.out = out;
    if (group_and_apply(&all, job->reducer, &ctx)) rc = -1;
    if (fclose(out)) rc = -1;
    if (job->verbose)
        fprintf(stderr, "[reduce %d] %lu pairs in\n", t->id, (unsigned long)all.len);
done:
    kv_free(&all);
    free(line);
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
        else task_body(&args[i]);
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
    return (MKDIR(path) == 0 || errno == EEXIST) ? 0 : -1;
}

/* "data/laptop1.txt" -> "laptop1" */
static char *base_name(const char *path)
{
    const char *s = path, *p;
    char *name, *dot;
    for (p = path; *p; p++) if (*p == '/' || *p == '\\') s = p + 1;
    name = str_dup(s);
    if (name && (dot = strrchr(name, '.')) && dot != name) *dot = '\0';
    return name;
}

int mr_run(const mr_job *job)
{
    int M, i, s, rc = -1;
    char **data = NULL, **names = NULL;
    task_t *maps = NULL, *reds = NULL;

    if (job->n_inputs < 1 || job->splits_per_input < 1 || job->n_reduce < 1 ||
        !job->mapper || !job->reducer) return -1;
    if (ensure_dir(job->work_dir) || ensure_dir(job->output_dir)) {
        fprintf(stderr, "cannot create %s or %s\n", job->work_dir, job->output_dir);
        return -1;
    }
    M = n_map_tasks(job);
    data = calloc((size_t)job->n_inputs, sizeof *data);
    names = calloc((size_t)job->n_inputs, sizeof *names);
    maps = calloc((size_t)M, sizeof *maps);
    reds = calloc((size_t)job->n_reduce, sizeof *reds);
    if (!data || !names || !maps || !reds) goto out;

    /* split every input file into splits_per_input pieces */
    for (i = 0; i < job->n_inputs; i++) {
        size_t size, chunk;
        const char *cur;
        data[i] = read_file(job->inputs[i], &size);
        names[i] = base_name(job->inputs[i]);
        if (!data[i] || !names[i]) { fprintf(stderr, "cannot read %s\n", job->inputs[i]); goto out; }
        chunk = size / (size_t)job->splits_per_input + 1;
        cur = data[i];
        for (s = 0; s < job->splits_per_input; s++) {
            task_t *t = &maps[i * job->splits_per_input + s];
            const char *end = (s == job->splits_per_input - 1) ? data[i] + size : cur + chunk;
            if (end > data[i] + size) end = data[i] + size;
            while (end < data[i] + size && end > data[i] && end[-1] != '\n') end++;
            t->job = job;
            t->id = i * job->splits_per_input + s;
            t->begin = cur;
            t->end = end;
            t->input_name = names[i];
            cur = end;
        }
    }

    if (job->verbose) fprintf(stderr, "== map phase: %d tasks\n", M);
    if (run_phase(maps, M, run_map_task)) { fprintf(stderr, "map phase failed\n"); goto out; }

    for (i = 0; i < job->n_reduce; i++) { reds[i].job = job; reds[i].id = i; }
    if (job->verbose) fprintf(stderr, "== reduce phase: %d tasks\n", job->n_reduce);
    if (run_phase(reds, job->n_reduce, run_reduce_task)) { fprintf(stderr, "reduce phase failed\n"); goto out; }
    rc = 0;

out:
    if (data) for (i = 0; i < job->n_inputs; i++) free(data[i]);
    if (names) for (i = 0; i < job->n_inputs; i++) free(names[i]);
    free(data);
    free(names);
    free(maps);
    free(reds);
    return rc;
}

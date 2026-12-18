#include <errno.h>
#include <pthread.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#include "../os-crawler-framework/api.h"

typedef struct {
    char **items;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    int closed;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} url_queue_t;

/*
 * Initializes a queue with the requested capacity.
 * Returns 0 on success or a positive errno/pthread error code.
 */
int url_queue_init(url_queue_t *queue, size_t capacity) {
    if (queue == NULL || capacity == 0) {
        return EINVAL;
    }

    memset(queue, 0, sizeof(*queue));
    queue->items = calloc(capacity, sizeof(*queue->items));
    if (queue->items == NULL) {
        return ENOMEM;
    }
    queue->capacity = capacity;

    int error = pthread_mutex_init(&queue->mutex, NULL);
    if (error != 0) {
        free(queue->items);
        memset(queue, 0, sizeof(*queue));
        return error;
    }

    error = pthread_cond_init(&queue->not_empty, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&queue->mutex);
        free(queue->items);
        memset(queue, 0, sizeof(*queue));
        return error;
    }

    error = pthread_cond_init(&queue->not_full, NULL);
    if (error != 0) {
        pthread_cond_destroy(&queue->not_empty);
        pthread_mutex_destroy(&queue->mutex);
        free(queue->items);
        memset(queue, 0, sizeof(*queue));
        return error;
    }

    return 0;
}

/*
 * Adds url, waiting while the queue is full.
 * Ownership of url transfers to the queue only on return 0. Returns 1 if
 * the queue has been shut down, or a negative pthread error code on error.
 */
int url_queue_push(url_queue_t *queue, char *url) {
    if (queue == NULL || url == NULL) {
        return -EINVAL;
    }

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        return -error;
    }

    while (queue->count == queue->capacity && !queue->closed) {
        error = pthread_cond_wait(&queue->not_full, &queue->mutex);
        if (error != 0) {
            pthread_mutex_unlock(&queue->mutex);
            return -error;
        }
    }

    if (queue->closed) {
        pthread_mutex_unlock(&queue->mutex);
        return 1;
    }

    queue->items[queue->tail] = url;
    queue->tail = (queue->tail + 1) % queue->capacity;
    queue->count++;
    pthread_cond_signal(&queue->not_empty);
    pthread_mutex_unlock(&queue->mutex);
    return 0;
}

/*
 * Removes a URL, waiting while the queue is empty.
 * Returns 1 with *url set when an item is removed, 0 when shut down and
 * drained, or a negative pthread error code on error. The caller owns a
 * removed URL and must eventually free it.
 */
int url_queue_pop(url_queue_t *queue, char **url) {
    if (queue == NULL || url == NULL) {
        return -EINVAL;
    }
    *url = NULL;

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        return -error;
    }

    while (queue->count == 0 && !queue->closed) {
        error = pthread_cond_wait(&queue->not_empty, &queue->mutex);
        if (error != 0) {
            pthread_mutex_unlock(&queue->mutex);
            return -error;
        }
    }

    if (queue->count == 0) {
        pthread_mutex_unlock(&queue->mutex);
        return 0;
    }

    *url = queue->items[queue->head];
    queue->items[queue->head] = NULL;
    queue->head = (queue->head + 1) % queue->capacity;
    queue->count--;
    pthread_cond_signal(&queue->not_full);
    pthread_mutex_unlock(&queue->mutex);
    return 1;
}

/*
 * Stops new pushes and wakes all threads waiting on either condition.
 * Consumers may continue draining URLs already in the queue.
 */
int url_queue_shutdown(url_queue_t *queue) {
    if (queue == NULL) {
        return EINVAL;
    }

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        return error;
    }

    queue->closed = 1;
    int broadcast_error = pthread_cond_broadcast(&queue->not_empty);
    int full_error = pthread_cond_broadcast(&queue->not_full);
    int unlock_error = pthread_mutex_unlock(&queue->mutex);

    if (broadcast_error != 0) {
        return broadcast_error;
    }
    if (full_error != 0) {
        return full_error;
    }
    return unlock_error;
}

/*
 * Call only after all threads using the queue have exited. Frees URLs still
 * queued, then releases the queue's storage and pthread synchronization.
 */
int url_queue_destroy(url_queue_t *queue) {
    if (queue == NULL || queue->items == NULL) {
        return EINVAL;
    }

    int error = url_queue_shutdown(queue);
    if (error != 0) {
        return error;
    }

    for (size_t i = 0; i < queue->count; i++) {
        size_t index = (queue->head + i) % queue->capacity;
        free(queue->items[index]);
    }

    free(queue->items);
    queue->items = NULL;
    queue->capacity = 0;
    queue->count = 0;

    int not_full_error = pthread_cond_destroy(&queue->not_full);
    int not_empty_error = pthread_cond_destroy(&queue->not_empty);
    int mutex_error = pthread_mutex_destroy(&queue->mutex);

    if (not_full_error != 0) {
        return not_full_error;
    }
    if (not_empty_error != 0) {
        return not_empty_error;
    }
    return mutex_error;
}

typedef struct {
    char *url;
    char *content;
} downloaded_page_t;

typedef struct page_node {
    downloaded_page_t page;
    struct page_node *next;
} page_node_t;

typedef struct {
    page_node_t *head;
    page_node_t *tail;
    int closed;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
} page_queue_t;

/*
 * Initializes an empty, unbounded page queue.
 * Returns 0 on success or a positive errno/pthread error code.
 */
int page_queue_init(page_queue_t *queue) {
    if (queue == NULL) {
        return EINVAL;
    }

    memset(queue, 0, sizeof(*queue));

    int error = pthread_mutex_init(&queue->mutex, NULL);
    if (error != 0) {
        return error;
    }

    error = pthread_cond_init(&queue->not_empty, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&queue->mutex);
        memset(queue, 0, sizeof(*queue));
        return error;
    }

    return 0;
}

/*
 * Adds a downloaded page without waiting for capacity. Ownership of url and
 * content transfers to the queue only on return 0. Returns 1 if shut down,
 * or a negative pthread error code on error.
 */
int page_queue_push(page_queue_t *queue, char *url, char *content) {
    if (queue == NULL || url == NULL || content == NULL) {
        return -EINVAL;
    }

    page_node_t *node = malloc(sizeof(*node));
    if (node == NULL) {
        return -ENOMEM;
    }
    node->page.url = url;
    node->page.content = content;
    node->next = NULL;

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        free(node);
        return -error;
    }

    if (queue->closed) {
        pthread_mutex_unlock(&queue->mutex);
        free(node);
        return 1;
    }

    error = pthread_cond_signal(&queue->not_empty);
    if (error != 0) {
        pthread_mutex_unlock(&queue->mutex);
        free(node);
        return -error;
    }

    if (queue->tail == NULL) {
        queue->head = node;
    } else {
        queue->tail->next = node;
    }
    queue->tail = node;

    pthread_mutex_unlock(&queue->mutex);
    return 0;
}

/*
 * Removes a downloaded page, waiting while the queue is empty.
 * Returns 1 with page populated when an item is removed, 0 when shut down
 * and drained, or a negative pthread error code on error. The caller owns
 * both returned strings and must eventually free them.
 */
int page_queue_pop(page_queue_t *queue, downloaded_page_t *page) {
    if (queue == NULL || page == NULL) {
        return -EINVAL;
    }
    page->url = NULL;
    page->content = NULL;

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        return -error;
    }

    while (queue->head == NULL && !queue->closed) {
        error = pthread_cond_wait(&queue->not_empty, &queue->mutex);
        if (error != 0) {
            pthread_mutex_unlock(&queue->mutex);
            return -error;
        }
    }

    if (queue->head == NULL) {
        pthread_mutex_unlock(&queue->mutex);
        return 0;
    }

    page_node_t *node = queue->head;
    queue->head = node->next;
    if (queue->head == NULL) {
        queue->tail = NULL;
    }
    *page = node->page;
    free(node);

    error = pthread_mutex_unlock(&queue->mutex);
    if (error != 0) {
        return -error;
    }
    return 1;
}

/*
 * Stops new pushes and wakes all waiting parsers. Parsers can drain pages
 * already in the queue; subsequent pops return 0 once it is empty.
 */
int page_queue_shutdown(page_queue_t *queue) {
    if (queue == NULL) {
        return EINVAL;
    }

    int error = pthread_mutex_lock(&queue->mutex);
    if (error != 0) {
        return error;
    }

    queue->closed = 1;
    int broadcast_error = pthread_cond_broadcast(&queue->not_empty);
    int unlock_error = pthread_mutex_unlock(&queue->mutex);
    if (broadcast_error != 0) {
        return broadcast_error;
    }
    return unlock_error;
}

/*
 * Call only after all threads using the queue have exited. Frees queued
 * URLs and contents, then releases the queue's nodes and synchronization.
 */
int page_queue_destroy(page_queue_t *queue) {
    if (queue == NULL) {
        return EINVAL;
    }

    int error = page_queue_shutdown(queue);
    if (error != 0) {
        return error;
    }

    page_node_t *node = queue->head;
    while (node != NULL) {
        page_node_t *next = node->next;
        free(node->page.url);
        free(node->page.content);
        free(node);
        node = next;
    }
    queue->head = NULL;
    queue->tail = NULL;

    int cond_error = pthread_cond_destroy(&queue->not_empty);
    int mutex_error = pthread_mutex_destroy(&queue->mutex);
    if (cond_error != 0) {
        return cond_error;
    }
    return mutex_error;
}

typedef struct {
    size_t outstanding;
    int failed;
    url_queue_t *url_queue;
    page_queue_t *page_queue;
    pthread_mutex_t mutex;
    pthread_cond_t changed;
} crawl_state_t;

static int crawl_state_add_work(crawl_state_t *state) {
    int error = pthread_mutex_lock(&state->mutex);
    if (error != 0) {
        return error;
    }

    if (state->failed || state->outstanding == (size_t)-1) {
        int work_error = state->failed ? ECANCELED : EOVERFLOW;
        pthread_mutex_unlock(&state->mutex);
        return work_error;
    }

    state->outstanding++;
    error = pthread_mutex_unlock(&state->mutex);
    return error;
}

static int crawl_state_complete_work(crawl_state_t *state) {
    int error = pthread_mutex_lock(&state->mutex);
    if (error != 0) {
        return error;
    }

    if (state->outstanding == 0) {
        pthread_mutex_unlock(&state->mutex);
        return EINVAL;
    }

    state->outstanding--;
    if (state->outstanding == 0) {
        error = pthread_cond_broadcast(&state->changed);
        if (error != 0) {
            pthread_mutex_unlock(&state->mutex);
            return error;
        }
    }

    return pthread_mutex_unlock(&state->mutex);
}

static void crawl_state_fail(crawl_state_t *state) {
    pthread_mutex_lock(&state->mutex);
    state->failed = 1;
    pthread_cond_broadcast(&state->changed);
    pthread_mutex_unlock(&state->mutex);

    url_queue_shutdown(state->url_queue);
    page_queue_shutdown(state->page_queue);
}

typedef struct {
    url_queue_t *url_queue;
    page_queue_t *page_queue;
    crawl_state_t *state;
    char *(*fetch_fn)(const char *link);
} downloader_context_t;

typedef struct {
    downloader_context_t *context;
    int error;
} downloader_worker_arg_t;

/*
 * Downloads URLs until the bounded queue is shut down and drained.
 * The worker argument's error field is owned by this thread and should be
 * inspected after pthread_join.
 */
void *downloader_worker(void *argument) {
    downloader_worker_arg_t *worker = argument;
    if (worker == NULL) {
        return NULL;
    }

    worker->error = 0;
    downloader_context_t *context = worker->context;
    if (context == NULL || context->url_queue == NULL ||
        context->page_queue == NULL || context->state == NULL ||
        context->fetch_fn == NULL) {
        worker->error = EINVAL;
        return NULL;
    }

    for (;;) {
        char *url = NULL;
        int status = url_queue_pop(context->url_queue, &url);
        if (status == 0) {
            return NULL;
        }
        if (status < 0) {
            worker->error = -status;
            crawl_state_fail(context->state);
            return NULL;
        }

        char *content = context->fetch_fn(url);
        if (content == NULL) {
            free(url);
            int error = crawl_state_complete_work(context->state);
            if (error != 0) {
                worker->error = error;
                crawl_state_fail(context->state);
                return NULL;
            }
            continue;
        }

        status = page_queue_push(context->page_queue, url, content);
        if (status == 0) {
            continue;
        }

        free(url);
        free(content);
        worker->error = status == 1 ? ECANCELED : -status;
        crawl_state_fail(context->state);
        return NULL;
    }
}

typedef struct visited_url {
    char *url;
    struct visited_url *next;
} visited_url_t;

typedef struct {
    visited_url_t *head;
    pthread_mutex_t mutex;
} visited_set_t;

typedef struct {
    page_queue_t *page_queue;
    url_queue_t *url_queue;
    visited_set_t *visited;
    crawl_state_t *state;
    void (*edge_fn)(const char *from, const char *to);
} parser_context_t;

typedef struct {
    parser_context_t *context;
    int error;
} parser_worker_arg_t;

/*
 * Initializes an empty visited set.
 * Returns 0 on success or a positive errno/pthread error code.
 */
int visited_set_init(visited_set_t *visited) {
    if (visited == NULL) {
        return EINVAL;
    }

    visited->head = NULL;
    return pthread_mutex_init(&visited->mutex, NULL);
}

/*
 * Adds a copy of url if not already present. Returns 1 if newly inserted,
 * 0 if already present, or a negative errno/pthread error code on failure.
 */
int visited_set_add(visited_set_t *visited, const char *url) {
    if (visited == NULL || url == NULL) {
        return -EINVAL;
    }

    visited_url_t *entry = malloc(sizeof(*entry));
    if (entry == NULL) {
        return -ENOMEM;
    }
    entry->url = strdup(url);
    if (entry->url == NULL) {
        free(entry);
        return -ENOMEM;
    }

    int error = pthread_mutex_lock(&visited->mutex);
    if (error != 0) {
        free(entry->url);
        free(entry);
        return -error;
    }

    for (visited_url_t *current = visited->head; current != NULL;
         current = current->next) {
        if (strcmp(current->url, url) == 0) {
            pthread_mutex_unlock(&visited->mutex);
            free(entry->url);
            free(entry);
            return 0;
        }
    }

    entry->next = visited->head;
    visited->head = entry;
    error = pthread_mutex_unlock(&visited->mutex);
    if (error != 0) {
        return -error;
    }
    return 1;
}

/*
 * Call only after all threads using the set have exited.
 */
int visited_set_destroy(visited_set_t *visited) {
    if (visited == NULL) {
        return EINVAL;
    }

    visited_url_t *entry = visited->head;
    while (entry != NULL) {
        visited_url_t *next = entry->next;
        free(entry->url);
        free(entry);
        entry = next;
    }
    visited->head = NULL;
    return pthread_mutex_destroy(&visited->mutex);
}

static int parser_process_page(parser_context_t *context,
                              const downloaded_page_t *page) {
    static const char link_prefix[] = "<a href=\"";
    const size_t prefix_length = sizeof(link_prefix) - 1;
    const char *cursor = page->content;

    while ((cursor = strstr(cursor, link_prefix)) != NULL) {
        const char *url_start = cursor + prefix_length;
        const char *quote = strchr(url_start, '"');
        if (quote == NULL) {
            break;
        }
        if (quote[1] != '>') {
            cursor = quote + 1;
            continue;
        }

        const char *closing_tag = strstr(quote + 2, "</a>");
        if (closing_tag == NULL) {
            cursor = quote + 2;
            continue;
        }

        size_t url_length = (size_t)(quote - url_start);
        if (url_length == 0) {
            cursor = closing_tag + sizeof("</a>") - 1;
            continue;
        }

        char *url = malloc(url_length + 1);
        if (url == NULL) {
            return ENOMEM;
        }
        memcpy(url, url_start, url_length);
        url[url_length] = '\0';

        // Report every edge. The visited set only suppresses repeated fetches.
        context->edge_fn(page->url, url);

        int is_new = visited_set_add(context->visited, url);
        if (is_new < 0) {
            free(url);
            return -is_new;
        }
        if (is_new) {
            // Count the URL before publishing it to a downloader.
            int error = crawl_state_add_work(context->state);
            if (error != 0) {
                free(url);
                return error;
            }

            int status = url_queue_push(context->url_queue, url);
            if (status != 0) {
                free(url);
                crawl_state_complete_work(context->state);
                return status == 1 ? ECANCELED : -status;
            }
        } else {
            free(url);
        }

        cursor = closing_tag + sizeof("</a>") - 1;
    }

    return 0;
}

/*
 * Parses pages until the page queue is shut down and drained. The worker
 * argument's error field is owned by this thread and should be inspected
 * after pthread_join.
 */
void *parser_worker(void *argument) {
    parser_worker_arg_t *worker = argument;
    if (worker == NULL) {
        return NULL;
    }

    worker->error = 0;
    parser_context_t *context = worker->context;
    if (context == NULL || context->page_queue == NULL ||
        context->url_queue == NULL || context->visited == NULL ||
        context->state == NULL || context->edge_fn == NULL) {
        worker->error = EINVAL;
        return NULL;
    }

    for (;;) {
        downloaded_page_t page;
        int status = page_queue_pop(context->page_queue, &page);
        if (status == 0) {
            return NULL;
        }
        if (status < 0) {
            worker->error = -status;
            crawl_state_fail(context->state);
            return NULL;
        }

        int error = parser_process_page(context, &page);
        free(page.url);
        free(page.content);
        if (error != 0) {
            worker->error = error;
            crawl_state_fail(context->state);
        }

        int completion_error = crawl_state_complete_work(context->state);
        if (completion_error != 0) {
            if (worker->error == 0) {
                worker->error = completion_error;
            }
            crawl_state_fail(context->state);
        }

        if (error != 0) {
            return NULL;
        }
        if (completion_error != 0) {
            return NULL;
        }
    }
}

int crawl(const char *start_url, int download_workers, int parse_workers,
          int work_queue_size, char *(*fetch_fn)(const char *link),
          void (*edge_fn)(const char *from, const char *to)) {
    if (start_url == NULL || start_url[0] == '\0' ||
        download_workers <= 0 || parse_workers <= 0 ||
        work_queue_size <= 0 || fetch_fn == NULL || edge_fn == NULL) {
        return -1;
    }

    url_queue_t url_queue;
    page_queue_t page_queue;
    visited_set_t visited;
    crawl_state_t state;
    int url_queue_ready = 0;
    int page_queue_ready = 0;
    int visited_ready = 0;
    int state_mutex_ready = 0;
    int state_cond_ready = 0;
    int result = -1;

    pthread_t *download_threads = NULL;
    pthread_t *parse_threads = NULL;
    downloader_worker_arg_t *download_args = NULL;
    parser_worker_arg_t *parse_args = NULL;
    int download_created = 0;
    int parse_created = 0;

    int error = url_queue_init(&url_queue, (size_t)work_queue_size);
    if (error != 0) {
        goto cleanup;
    }
    url_queue_ready = 1;

    error = page_queue_init(&page_queue);
    if (error != 0) {
        goto cleanup;
    }
    page_queue_ready = 1;

    error = visited_set_init(&visited);
    if (error != 0) {
        goto cleanup;
    }
    visited_ready = 1;

    memset(&state, 0, sizeof(state));
    state.url_queue = &url_queue;
    state.page_queue = &page_queue;
    error = pthread_mutex_init(&state.mutex, NULL);
    if (error != 0) {
        goto cleanup;
    }
    state_mutex_ready = 1;

    error = pthread_cond_init(&state.changed, NULL);
    if (error != 0) {
        goto cleanup;
    }
    state_cond_ready = 1;

    int added = visited_set_add(&visited, start_url);
    if (added != 1) {
        goto cleanup;
    }

    char *root_url = strdup(start_url);
    if (root_url == NULL) {
        goto cleanup;
    }
    state.outstanding = 1;
    error = url_queue_push(&url_queue, root_url);
    if (error != 0) {
        free(root_url);
        state.outstanding = 0;
        goto cleanup;
    }

    download_threads = calloc((size_t)download_workers,
                              sizeof(*download_threads));
    parse_threads = calloc((size_t)parse_workers, sizeof(*parse_threads));
    download_args = calloc((size_t)download_workers, sizeof(*download_args));
    parse_args = calloc((size_t)parse_workers, sizeof(*parse_args));
    if (download_threads == NULL || parse_threads == NULL ||
        download_args == NULL || parse_args == NULL) {
        crawl_state_fail(&state);
        goto join_workers;
    }

    downloader_context_t downloader_context = {
        .url_queue = &url_queue,
        .page_queue = &page_queue,
        .state = &state,
        .fetch_fn = fetch_fn
    };
    parser_context_t parser_context = {
        .page_queue = &page_queue,
        .url_queue = &url_queue,
        .visited = &visited,
        .state = &state,
        .edge_fn = edge_fn
    };

    for (int i = 0; i < parse_workers; i++) {
        parse_args[i].context = &parser_context;
        error = pthread_create(&parse_threads[i], NULL, parser_worker,
                               &parse_args[i]);
        if (error != 0) {
            crawl_state_fail(&state);
            goto join_workers;
        }
        parse_created++;
    }

    for (int i = 0; i < download_workers; i++) {
        download_args[i].context = &downloader_context;
        error = pthread_create(&download_threads[i], NULL, downloader_worker,
                               &download_args[i]);
        if (error != 0) {
            crawl_state_fail(&state);
            goto join_workers;
        }
        download_created++;
    }

    error = pthread_mutex_lock(&state.mutex);
    if (error != 0) {
        crawl_state_fail(&state);
        goto join_workers;
    }
    while (state.outstanding > 0 && !state.failed) {
        error = pthread_cond_wait(&state.changed, &state.mutex);
        if (error != 0) {
            state.failed = 1;
            break;
        }
    }
    int crawl_failed = state.failed;
    pthread_mutex_unlock(&state.mutex);

    if (crawl_failed) {
        crawl_state_fail(&state);
    } else {
        result = 0;
    }

join_workers:
    if (url_queue_ready) {
        url_queue_shutdown(&url_queue);
    }
    if (page_queue_ready) {
        page_queue_shutdown(&page_queue);
    }

    for (int i = 0; i < parse_created; i++) {
        if (pthread_join(parse_threads[i], NULL) != 0 ||
            parse_args[i].error != 0) {
            result = -1;
        }
    }
    for (int i = 0; i < download_created; i++) {
        if (pthread_join(download_threads[i], NULL) != 0 ||
            download_args[i].error != 0) {
            result = -1;
        }
    }

cleanup:
    free(parse_args);
    free(download_args);
    free(parse_threads);
    free(download_threads);

    if (state_cond_ready) {
        pthread_cond_destroy(&state.changed);
    }
    if (state_mutex_ready) {
        pthread_mutex_destroy(&state.mutex);
    }
    if (visited_ready) {
        visited_set_destroy(&visited);
    }
    if (page_queue_ready) {
        page_queue_destroy(&page_queue);
    }
    if (url_queue_ready) {
        url_queue_destroy(&url_queue);
    }

    return result;
}

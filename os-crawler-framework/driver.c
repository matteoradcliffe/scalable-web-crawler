#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

#include "api.h"

// Fetch the entire contents of file `name` located in directory `dir`.
// Returns a malloc'ed null-terminated buffer containing the file contents.
// Caller must free() the returned pointer.
// Returns NULL on error.
char* fetch(const char* dir, const char* name) {
    if (!dir || !name) {
        fprintf(stderr, "fetch: invalid arguments\n");
        return NULL;
    }

    // Construct full path: dir + "/" + name
    size_t len_dir = strlen(dir);
    size_t len_name = strlen(name);
    size_t len_path = len_dir + 1 + len_name + 1;
    char* path = malloc(len_path);
    if (!path) {
        perror("malloc");
        return NULL;
    }
    snprintf(path, len_path, "%s/%s", dir, name);

    FILE* f = fopen(path, "rb");
    free(path);
    if (!f) {
        fprintf(stderr, "fetch: cannot open file '%s/%s': %s\n",
                dir, name, strerror(errno));
        return NULL;
    }

    // Determine file size
    if (fseek(f, 0, SEEK_END) != 0) {
        perror("fseek");
        fclose(f);
        return NULL;
    }
    long size = ftell(f);
    if (size < 0) {
        perror("ftell");
        fclose(f);
        return NULL;
    }
    rewind(f);

    // Allocate buffer (+1 for null terminator)
    char* buf = malloc((size_t)size + 1);
    if (!buf) {
        perror("malloc");
        fclose(f);
        return NULL;
    }

    // Read file contents
    size_t nread = fread(buf, 1, (size_t)size, f);
    if (nread != (size_t)size) {
        fprintf(stderr, "fetch: short read (expected %ld, got %zu)\n", size, nread);
        free(buf);
        fclose(f);
        return NULL;
    }
    buf[size] = '\0'; // Null-terminate for convenience
    fclose(f);
    return buf;
}

const char* DEFAULT_TEST_DIR = "test3";
const char* test_dir = NULL;

char* fetch_dir(const char* link) {
    return fetch(test_dir, link);
}


// Print an edge "from:to" to stdout
void report_edge(const char* from, const char* to) {
    if (!from || !to) return;
    printf("edge %s:%s\n", from, to);
}


int main(int argc, char** argv) {
    const char* rootname = "root"; 

    if (argc >= 2 ) {
        test_dir = argv[1];
    } else {
        test_dir = DEFAULT_TEST_DIR;
    }
    
    crawl(
        rootname,          // start_url
        4,                 // download_workers
        4,                 // parse_workers
        10,                // queue_size
        fetch_dir,        // fetch_fn
        report_edge       // edge_fn
    );

    return 0;
}

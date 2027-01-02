/* Fails write, pwrite and pwrite64 with EIO on any file whose path contains
   FAULT_MATCH while the file FAULT_TRIGGER exists. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>

static int faulted(int fd) {
    const char *trigger = getenv("FAULT_TRIGGER"), *match = getenv("FAULT_MATCH");
    if (!trigger || !match || access(trigger, F_OK) != 0) return 0;
    char link[64], path[4096];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return 0;
    path[n] = 0;
    return strstr(path, match) != NULL;
}

#define WRAP(name, sig, args)                              \
    ssize_t name sig {                                     \
        static ssize_t (*real) sig;                        \
        if (!real) real = dlsym(RTLD_NEXT, #name);         \
        if (faulted(fd)) { errno = EIO; return -1; }       \
        return real args;                                  \
    }

WRAP(write, (int fd, const void *b, size_t c), (fd, b, c))
WRAP(pwrite, (int fd, const void *b, size_t c, off_t o), (fd, b, c, o))
WRAP(pwrite64, (int fd, const void *b, size_t c, off_t o), (fd, b, c, o))

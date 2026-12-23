/* A store on a disk that refuses, that says it failed though it stored, and that is slow, for a program that knows nothing of it.
 *
 *     cc -shared -fPIC -O1 -o badstore.so badstore.c -ldl
 *     BADSTORE_UNDER=/a/table/ BADSTORE_RATES=/a/file LD_PRELOAD=badstore.so program
 *
 * A file comes to be in the store when it is given its name (`rename`, `linkat`), and goes when that is taken (`unlink`). Of
 * a thousand such calls for a path under BADSTORE_UNDER, as many as the first number in the file of rates are refused, the
 * second are done and said to have failed, the third are done after up to three seconds, or as many as a fourth number says. The file is read at every call.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/random.h>
#include <unistd.h>

enum { DONE, REFUSED, UNTRUE };

static unsigned drawn(void) {
    unsigned x = 0;
    return getrandom(&x, sizeof x, 0) == sizeof x ? x : 0;
}

static int fate(const char *path) {
    const char *under = getenv("BADSTORE_UNDER"), *rates = getenv("BADSTORE_RATES");
    int refused = 0, untrue = 0, slow = 0, most = 3;
    if (!under || !rates || !strstr(path, under)) return DONE;
    FILE *f = fopen(rates, "r");
    if (!f) return DONE;
    if (fscanf(f, "%d %d %d %d", &refused, &untrue, &slow, &most) < 3) refused = untrue = slow = 0;
    fclose(f);
    if ((int)(drawn() % 1000) < slow) usleep(drawn() % (most * 1000000));
    int x = drawn() % 1000;
    return x < refused ? REFUSED : x < refused + untrue ? UNTRUE : DONE;
}

static int said(int how, int got) {
    if (how == UNTRUE && got == 0) { errno = EIO; return -1; }
    return got;
}

int rename(const char *from, const char *to) {
    int (*real)(const char *, const char *) = dlsym(RTLD_NEXT, "rename"), how = fate(to);
    if (how == REFUSED) { errno = EIO; return -1; }
    return said(how, real(from, to));
}

int linkat(int a, const char *from, int b, const char *to, int flags) {
    int (*real)(int, const char *, int, const char *, int) = dlsym(RTLD_NEXT, "linkat"), how = fate(to);
    if (how == REFUSED) { errno = EIO; return -1; }
    return said(how, real(a, from, b, to, flags));
}

int unlink(const char *path) {
    int (*real)(const char *) = dlsym(RTLD_NEXT, "unlink"), how = strchr(path, '#') ? DONE : fate(path);
    if (how == REFUSED) { errno = EIO; return -1; }
    return said(how, real(path));
}

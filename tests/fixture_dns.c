/* Test-only resolver: preserve the HTTPS hostname/SNI while using the local issuer. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <netdb.h>
#include <string.h>

int getaddrinfo(const char *node, const char *service, const struct addrinfo *hints, struct addrinfo **result) {
    static int (*next)(const char *, const char *, const struct addrinfo *, struct addrinfo **);
    if (!next) next = dlsym(RTLD_NEXT, "getaddrinfo");
    if (node && strcmp(node, "issuer.mcp-qa.test") == 0) node = "127.0.0.1";
    return next(node, service, hints, result);
}

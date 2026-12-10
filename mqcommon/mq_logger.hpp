#pragma once

#include <iostream>
#include <ctime>
#include <cstdio>

namespace MQ
{
#define DBG_LEVEL 0
#define INF_LEVEL 1
#define ERR_LEVEL 2
#define DEFAULT_LEVEL DBG_LEVEL

#define LOG(lev_str, level, format, ...)                                                                   \
    do                                                                                                     \
    {                                                                                                      \
        if (level >= DEFAULT_LEVEL)                                                                        \
        {                                                                                                  \
            time_t t = time(nullptr);                                                                      \
            struct tm *ptm = localtime(&t);                                                                \
            char time_str[32];                                                                             \
            strftime(time_str, sizeof(time_str), "%H:%M:%S", ptm);                                         \
            printf("[%s][%s][%s:%d]\t" format "\n", lev_str, time_str, __FILE__, __LINE__, ##__VA_ARGS__); \
        }                                                                                                  \
    } while (0)

#define DLOG(format, ...) LOG("DBG", DBG_LEVEL, format, ##__VA_ARGS__)
#define ILOG(format, ...) LOG("INF", INF_LEVEL, format, ##__VA_ARGS__)
#define ELOG(format, ...) LOG("ERR", ERR_LEVEL, format, ##__VA_ARGS__)

    // DLOG("Hello World");
    // ILOG("Hello World");
    // ELOG("Hello World");

    // DLOG("Debug value: %d", 42);
    // ILOG("User: %s, age: %d", "Alice", 25);
    // ELOG("Error: %s (code: %d)", "File not found", 404);
}
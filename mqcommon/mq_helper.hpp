#pragma once

#include <iostream>
#include <cstdlib>
#include <string>
#include <vector>
#include <sqlite3.h>
#include <random>
#include <sstream>
#include <iomanip>
#include <atomic>
#include <unistd.h>
#include <sys/stat.h>
#include <fstream>
#include <cstring>
#include <cerrno>
#include <fcntl.h>

#include "mq_logger.hpp"

namespace MQ
{

    class SqliteHelper
    {
    public:
        typedef int (*SqliteCallback)(void *, int, char **, char **);

        SqliteHelper(const std::string &dbfile) : _dbfile(dbfile), _handler(nullptr)
        {
        }

        bool open(int sage_leve = SQLITE_OPEN_FULLMUTEX)
        {
            int ret = sqlite3_open_v2(_dbfile.c_str(), &_handler, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE | sage_leve, nullptr);
            if (ret != SQLITE_OK)
            {
                ELOG("创建/打开sqlite数据库失败 %s", sqlite3_errmsg(_handler));
                return false;
            }

            return true;
        }

        bool exec(const std::string &sql, SqliteCallback cb, void *arg)
        {
            int ret = sqlite3_exec(_handler, sql.c_str(), cb, arg, nullptr);
            if (ret != SQLITE_OK)
            {
                ELOG("%s \n执行语句失败: %s", sql.c_str(), sqlite3_errmsg(_handler));
                return false;
            }

            return true;
        }

        bool close()
        {
            if (_handler)
                sqlite3_close_v2(_handler);
            return true;
        }

        ~SqliteHelper()
        {
            close();
        }
    private:
        std::string _dbfile;
        sqlite3 *_handler;
    };

    class StrHelper
    {
    public:
        static size_t split(const std::string &str, const std::string &sep, std::vector<std::string> &result)
        {
            ssize_t pos, idx = 0;
            while (idx < str.size())
            {
                pos = str.find(sep, idx);
                if (pos == std::string::npos)
                {
                    result.push_back(str.substr(idx));
                    return result.size();
                }

                if (pos == idx)
                {
                    idx += sep.size();
                    continue;
                }
                result.push_back(str.substr(idx, pos - idx));
                idx = pos + sep.size();
            }
            return result.size();
        }
    };

    class UUIDHelper
    {
    public:
        static std::string uuid()
        {
            std::random_device rd;

            std::mt19937_64 gernator(rd());
            std::uniform_int_distribution<int> distribution(0, 255);
            std::stringstream ss;
            for (int i = 0; i < 8; i++)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << distribution(gernator);
                if (i == 3 || i == 5 || i == 7)
                {
                    ss << "-";
                }
            }

            static std::atomic<size_t> seq(1);
            size_t num = seq.fetch_add(1);
            for (int i = 7; i >= 0; i--)
            {
                ss << std::setw(2) << std::setfill('0') << std::hex << ((num >> (i * 8)) & 0xff);
                if (i == 6)
                    ss << "-";
            }

            return ss.str();
        }
    };

    class FileHelper
    {
    public:
        FileHelper(const std::string &filename) : _filename(filename)
        {
        }

        bool exists()
        {
            struct stat st;
            return stat(_filename.c_str(), &st) == 0;
        }

        size_t size()
        {
            struct stat st;
            int ret = stat(_filename.c_str(), &st);
            if (ret < 0)
            {
                return 0;
            }
            return st.st_size;
        }

        bool read(char *body, size_t offset, size_t len)
        {
            // 1. 打开文件
            std::ifstream ifs(_filename, std::ios::binary | std::ios::in);
            if (ifs.is_open() == false)
            {
                ELOG("%s 文件打开失败", _filename.c_str());
                return false;
            }
            // 2. 跳转到文件读写位置
            ifs.seekg(offset, std::ios::beg);
            // 3. 当前文件数据
            ifs.read(body, len);
            if (ifs.good() == false)
            {
                ELOG("%s 文件读取失败", _filename.c_str());
                ifs.close();
                return false;
            }
            // 4. 关闭文件
            ifs.close();
            return true;
        }

        bool read(std::string &body)
        {
            size_t fsize = this->size();
            body.resize(fsize);
            return read(&body[0] , 0 , fsize);
        }

        bool write(const char *body, size_t offset, size_t len)
        {
            //  1. 打开文件
            std::fstream ffs(_filename, std::ios::binary | std::ios::in | std::ios::out);
            if (ffs.is_open() == false)
            {
                ELOG("%s 文件打开失败", _filename.c_str());
                return false;
            }
            // 2. 跳转到文件指定位置(需要文件的读权限)
            ffs.seekp(offset, std::ios::beg);
            // 3. 写入数据
            ffs.write(body, len);
            if (ffs.good() == false)
            {
                ELOG("%s 文件数据写入失败", _filename.c_str());
                ffs.close();
                return false;
            }
            // 4. 关闭文件
            ffs.close();
            return true;
        }

        bool write(std::string &body)
        {
            return write(body.c_str(), 0, body.size());
        }

        bool fdatasync()
        {
            int fd = ::open(_filename.c_str(), O_WRONLY);
            if (fd < 0)
            {
                if (errno == ENOENT)
                    return true;
                ELOG("%s 文件打开失败 %s", _filename.c_str(), strerror(errno));
                return false;
            }
            int ret = ::fdatasync(fd);
            if (ret < 0)
            {
                ELOG("%s fdatasync 失败 %s", _filename.c_str(), strerror(errno));
                ::close(fd);
                return false;
            }
            ::close(fd);
            return true;
        }

        static std::string parentDirectory(const std::string filename)
        {
            // aaa/bb/ccc/ddd/yl.txt
            size_t pos = filename.find_last_of("/");
            if (pos == std::string::npos)
            {
                return "./";
            }
            std::string path = filename.substr(0, pos);
            return path;
        }

        bool rename(const std::string &nname)
        {
            return (::rename(_filename.c_str(), nname.c_str()) == 0);
        }

        static bool createFile(const std::string &_filename)
        {
            // 使用 ios::in | ios::out，文件不存在时不会创建
            std::fstream ofs(_filename, std::ios::binary | std::ios::out);
            if (ofs.is_open() == false)
            {
                ELOG("%s 文件打开失败", _filename.c_str());
                return false;
            }
            ofs.close();
            return true;
        }

        static bool removeFile(const std::string &_filename)
        {
            return (::remove(_filename.c_str()) == 0);
        }

        static bool createDirectory(const std::string &path)
        {
            // aaa/bb/ccc/ddd/
            size_t pos, idx = 0;
            while (idx < path.size())
            {
                pos = path.find("/", idx);
                if (pos == std::string::npos)
                {
                    return (mkdir(path.c_str(), 0775) == 0);
                }
                std::string subpath = path.substr(0, pos);
                int ret = mkdir(subpath.c_str(), 0775);
                if (ret != 0 && errno != EEXIST)
                {
                    ELOG("目录创建 %s 失败 %s", subpath.c_str() , strerror(errno));
                    return false;
                }
                idx = pos + 1;
            }
            return true;
        }

        static bool removeDirectory(const std::string &path)
        {
            std::string cmd = "rm -rf " + path;
            return (system(cmd.c_str()) != -1);
        }

    private:
        std::string _filename;
    };
}
#pragma once

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <thread>
#include <chrono>
#include <condition_variable>
#include <future>
#include <utility>
#include <cstdlib>
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_logger.hpp"

namespace MQ
{
    // 单次刷盘数据阈值
    static const size_t GROUP_SYNC_BATCH = 500;
    // 消息最长等待时间，超过刷盘
    static const long GROUP_SYNC_INTERVAL_MS = 50;

    static size_t envNumber(const char *key, size_t default_value)
    {
        const char *value = getenv(key);
        if (value == nullptr)
            return default_value;
        long n = strtol(value, nullptr, 10);
        return n > 0 ? (size_t)n : default_value;
    }

    class GroupCommit
    {
    public:
        using ptr = std::shared_ptr<GroupCommit>;

        GroupCommit(const std::string &filename)
            : _file_name(filename), _file_size(FileHelper(filename).size())
        {
            _sync_batch = envNumber("MQ_SYNC_BATCH", GROUP_SYNC_BATCH);
            _sync_interval_ms = (long)envNumber("MQ_SYNC_INTERVAL_MS", (size_t)GROUP_SYNC_INTERVAL_MS);
            _first_unsynced = std::chrono::steady_clock::now();
            _flusher = std::thread(&GroupCommit::flushLoop, this);
        }

        ~GroupCommit() { stop(); }

        bool append(const std::string &data, size_t &offset)
        {
            auto item = std::make_shared<Item>();
            item->_data = data;
            auto fut = item->_promise.get_future();

            bool is_leader = false;
            {
                std::lock_guard<std::mutex> lock(_mutex);
                _commit_queue.push_back(item);
                if (!_active_queue)
                {
                    _active_queue = true;
                    is_leader = true;
                }
            }
            if (is_leader)
                Commit();

            auto res = fut.get();
            offset = res.second;
            return res.first;
        }

        bool overwrite(const char *data, size_t offset, size_t len)
        {
            std::lock_guard<std::mutex> io(_write_mutex);
            if (!FileHelper(_file_name).write(data, offset, len))
            {
                DLOG("组提交原地覆写失败: offset=%lld , size=%lld", (long long)offset, (long long)len);
                return false;
            }
            accountUnsynced(1);
            return true;
        }

        void flush()
        {
            size_t dummy = 0;
            append("", dummy);
            forceSync();
        }

        void stop()
        {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_stopped)
                    return;
                _stopped = true;
            }
            _sync_cv.notify_all();
            if (_flusher.joinable())
                _flusher.join();
            forceSync();
        }

    private:
        struct Item
        {
            std::string _data;
            std::promise<std::pair<bool, size_t>> _promise;
        };

        void Commit()
        {
            while (true)
            {
                std::vector<std::shared_ptr<Item>> batch;
                size_t base = 0, total = 0, items = 0;
                {
                    std::lock_guard<std::mutex> lock(_mutex);
                    // 队列为空则退出，并标记当前无 leader 在处理
                    if (_commit_queue.empty())
                    {
                        _active_queue = false;
                        return;
                    }
                    // 一次性把当前队列取走，允许新的 append 继续入队
                    batch.swap(_commit_queue);
                    base = _file_size; // 本批写入的起始偏移
                    for (auto &it : batch)
                    {
                        total += it->_data.size();
                        if (!it->_data.empty())
                            items++;
                    }
                    _file_size = base + total; // 空间使用大小
                }

                // 拼接数据，一次 write 写入
                std::string buffer;
                buffer.reserve(total);
                for (auto &it : batch)
                    buffer.append(it->_data);

                bool ok = true;
                if (!buffer.empty())
                {
                    std::lock_guard<std::mutex> io(_write_mutex);
                    ok = FileHelper(_file_name).write(buffer.c_str(), base, buffer.size());
                    if (!ok)
                        DLOG("组提交批量写入失败: offset=%lld , size=%lld",
                             (long long)base, (long long)buffer.size());
                }

                size_t off = base;
                for (auto &it : batch)
                {
                    it->_promise.set_value({ok, off});
                    off += it->_data.size();
                }

                if (ok && items > 0)
                    accountUnsynced(items);
            }
        }

        void accountUnsynced(size_t n)
        {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_unsynced == 0)
                    _first_unsynced = std::chrono::steady_clock::now();
                _unsynced += n;
            }
            _sync_cv.notify_one();
        }

        void flushLoop()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            while (!_stopped)
            {
                if (_unsynced == 0)
                {
                    _sync_cv.wait_for(lock,
                                      std::chrono::milliseconds(_sync_interval_ms),
                                      [&]
                                      { return _stopped || _unsynced > 0; });
                }
                else if (_unsynced < _sync_batch)
                {
                    auto deadline = _first_unsynced + std::chrono::milliseconds(_sync_interval_ms);
                    _sync_cv.wait_until(lock, deadline,
                                        [&]
                                        { return _stopped || _unsynced >= _sync_batch; });
                }
                if (_stopped)
                    break;
                if (_unsynced == 0)
                    continue;

                // 判断是否满足刷盘条件：条数达到阈值 或 超过时间间隔
                auto now = std::chrono::steady_clock::now();
                bool due = (_unsynced >= _sync_batch) ||
                           (now - _first_unsynced >= std::chrono::milliseconds(_sync_interval_ms));
                if (!due)
                    continue;

                size_t n = _unsynced;
                _unsynced = 0;
                lock.unlock();
                {
                    std::lock_guard<std::mutex> io(_write_mutex);
                    if (!FileHelper(_file_name).fdatasync())
                    {
                        std::lock_guard<std::mutex> lk(_mutex);
                        if (_unsynced == 0)
                            _first_unsynced = std::chrono::steady_clock::now();
                        _unsynced += n;
                    }
                }
                lock.lock();
            }
        }

        bool forceSync()
        {
            size_t n;
            {
                std::lock_guard<std::mutex> lock(_mutex);
                n = _unsynced;
                _unsynced = 0;
            }
            if (n == 0)
                return true;
            std::lock_guard<std::mutex> io(_write_mutex);
            if (!FileHelper(_file_name).fdatasync())
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_unsynced == 0)
                    _first_unsynced = std::chrono::steady_clock::now();
                _unsynced += n;
                return false;
            }
            return true;
        }

        std::mutex _mutex;
        std::mutex _write_mutex;
        std::string _file_name;                           // 目标文件路径
        size_t _file_size;                                // 文件当前大小
        std::vector<std::shared_ptr<Item>> _commit_queue; // 待提交队列
        bool _active_queue{false};                        // 是否已有 leader 在处理队列

        size_t _sync_batch;                                    // 刷盘条数阈值
        long _sync_interval_ms;                                // 刷盘间隔
        size_t _unsynced{0};                                   // 已写入的未 fdatasync 的条数
        std::chrono::steady_clock::time_point _first_unsynced; // 最老数据的停留时间
        bool _stopped{false};                                  // 请求是否停止
        std::thread _flusher;                                  // 刷盘线程
        std::condition_variable _sync_cv;
    };
}
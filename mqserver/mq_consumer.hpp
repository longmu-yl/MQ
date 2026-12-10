#ifndef __M_CONSUMER_H__
#define __M_CONSUMER_H__
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include <iostream>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <vector>
#include <functional>
#include <atomic>
#include <unordered_set>

namespace MQ
{
    using ConsumerCallback = std::function<void(const std::string, const BasicProperties *bp, const std::string)>;

    // 服务端默认的消费者未确认窗口大小
    constexpr uint32_t DEFAULT_PREFETCH = 64;
    // 服务端 NACK 最大重试次数
    constexpr uint32_t DEFAULT_MAX_RETRY = 3;
    // 单队列同时处于"已派发未执行"状态的投递任务上限
    constexpr int MAX_INFLIGHT_TASKS = 1024;

    struct Consumer
    {
        using ptr = std::shared_ptr<Consumer>;
        std::string tag;   // 消费者标识
        std::string qname; // 消费者订阅的队列名称
        bool auto_ack;     // 自动确认标志
        ConsumerCallback callback;

        uint32_t prefetch = DEFAULT_PREFETCH;  // 允许的最大未确认消息数
        std::atomic<uint32_t> unacked_count{0}; // 当前已投递未确认的消息数
        std::unordered_set<std::string> _unacked_ids;
        std::mutex _unacked_mutex;

        Consumer()
        {
            DLOG("new Consumer: %p", this);
        }
        Consumer(const std::string &ctag, const std::string &queue_name, bool ack_flag,
                 const ConsumerCallback &cb, uint32_t pf = DEFAULT_PREFETCH)
            : tag(ctag), qname(queue_name), auto_ack(ack_flag), callback(std::move(cb)),
              prefetch(pf == 0 ? DEFAULT_PREFETCH : pf)
        {
            DLOG("new Consumer: %p, prefetch=%u", this, prefetch);
        }
        ~Consumer()
        {
            DLOG("del Consumer: %p", this);
        }

        // 窗口是否还有空闲: 未确认数 < prefetch
        bool windowAvailable() const
        {
            return unacked_count.load(std::memory_order_relaxed) < prefetch;
        }
        // 剩余窗口
        uint32_t windowLeft() const
        {
            uint32_t used = unacked_count.load(std::memory_order_relaxed);
            return used >= prefetch ? 0 : (prefetch - used);
        }
        void onDelivered()
        {
            unacked_count.fetch_add(1, std::memory_order_relaxed);
        }
        void onAcked()
        {
            uint32_t cur = unacked_count.load(std::memory_order_relaxed);
            while (cur > 0 && !unacked_count.compare_exchange_weak(cur, cur - 1, std::memory_order_relaxed))
            {
            }
        }

        void trackUnacked(const std::string &msg_id)
        {
            std::lock_guard<std::mutex> lock(_unacked_mutex);
            _unacked_ids.insert(msg_id);
        }
        void untrackUnacked(const std::string &msg_id)
        {
            std::lock_guard<std::mutex> lock(_unacked_mutex);
            _unacked_ids.erase(msg_id);
        }
        // 取出并清空未确认消息 id 列表(调用方负责重回队列)
        std::vector<std::string> takeUnacked()
        {
            std::lock_guard<std::mutex> lock(_unacked_mutex);
            std::vector<std::string> ids(_unacked_ids.begin(), _unacked_ids.end());
            _unacked_ids.clear();
            return ids;
        }
    };

    // 以消费者为单元的消费者管理结构
    class QueueConsumer
    {
    public:
        using ptr = std::shared_ptr<QueueConsumer>;
        QueueConsumer(const std::string qname) : _qname(qname), _rr_seq(0), _inflight(0) {}

        // 新增消费者
        Consumer::ptr create(const std::string ctag, const std::string queue_name, bool ack_flag,
                             const ConsumerCallback &cb, uint32_t prefetch = DEFAULT_PREFETCH)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto &consumer : _consumers)
            {
                if (consumer->tag == ctag)
                {
                    return Consumer::ptr();
                }
            }
            auto consumer = std::make_shared<Consumer>(ctag, queue_name, ack_flag, cb, prefetch);
            _consumers.push_back(consumer);
            return consumer;
        }

        // 移除消费者
        void remove(const std::string &ctag)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto it = _consumers.begin(); it != _consumers.end(); it++)
            {
                if ((*it)->tag == ctag)
                {
                    _consumers.erase(it);
                    return;
                }
            }
            return;
        }

        // 获取消费者
        Consumer::ptr choose()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            if (_consumers.size() == 0)
            {
                return Consumer::ptr();
            }
            int idx = _rr_seq % _consumers.size();
            _rr_seq++;
            return _consumers[idx];
        }

        // 轮转挑选一个"窗口未满"的消费者; 全部窗口已满则返回空(此时不应再取消息)
        Consumer::ptr chooseAvailable()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            size_t n = _consumers.size();
            if (n == 0)
            {
                return Consumer::ptr();
            }
            for (size_t i = 0; i < n; i++)
            {
                size_t idx = (_rr_seq + i) % n;
                if (_consumers[idx]->windowAvailable())
                {
                    _rr_seq = idx + 1;
                    return _consumers[idx];
                }
            }
            return Consumer::ptr();
        }

        // 所有消费者剩余窗口之和
        uint32_t totalWindowLeft()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            uint32_t sum = 0;
            for (auto &c : _consumers)
            {
                sum += c->windowLeft();
            }
            return sum;
        }

        // 按 tag 查找消费者
        Consumer::ptr find(const std::string &ctag)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto &c : _consumers)
            {
                if (c->tag == ctag)
                {
                    return c;
                }
            }
            return Consumer::ptr();
        }

        // 尝试预留 n 个投递任务, 返回实际预留到的数量
        int reserve(int n)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            int room = MAX_INFLIGHT_TASKS - _inflight;
            if (room <= 0)
            {
                return 0;
            }
            int got = (n < room) ? n : room;
            _inflight += got;
            return got;
        }
        // 任务开始执行 / 提前退出时归还配额
        void release(int n = 1)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _inflight -= n;
            if (_inflight < 0)
            {
                _inflight = 0;
            }
        }
        int inflight()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _inflight;
        }

        bool empty()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _consumers.empty();
        }

        bool exists(const std::string &ctag)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            for (auto it = _consumers.begin(); it != _consumers.end(); it++)
            {
                if ((*it)->tag == ctag)
                {
                    return true;
                }
            }
            return false;
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _consumers.clear();
            _rr_seq = 0;
            _inflight = 0;
        }

    private:
        std::string _qname;
        std::mutex _mutex;
        uint64_t _rr_seq; // 轮转序号
        int _inflight;    // 已派发未执行的投递任务数
        std::vector<Consumer::ptr> _consumers;
    };

    class ConsumerManager
    {
    public:
        using ptr = std::shared_ptr<ConsumerManager>;
        ConsumerManager() {}

        void initQueueConsumer(const std::string &qname)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _qconsumers.find(qname);
            if (it != _qconsumers.end())
            {
                return;
            }
            auto qconsumer = std::make_shared<QueueConsumer>(qname);
            _qconsumers.insert(std::make_pair(qname, qconsumer));
        }

        void destorQueueConsumer(const std::string &qname)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _qconsumers.erase(qname);
        }

        // 获取队列的消费者管理句柄
        QueueConsumer::ptr getQueueConsumer(const std::string &qname)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _qconsumers.find(qname);
            if (it == _qconsumers.end())
            {
                return QueueConsumer::ptr();
            }
            return it->second;
        }

        Consumer::ptr create(const std::string ctag, const std::string queue_name, bool ack_flag,
                             const ConsumerCallback &cb, uint32_t prefetch = DEFAULT_PREFETCH)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    DLOG("未找到队列%s 的管理句柄", queue_name.c_str());
                    return Consumer::ptr();
                }
                qcp = it->second;
            }
            return qcp->create(ctag, queue_name, ack_flag, cb, prefetch);
        }

        void remove(const std::string ctag, const std::string queue_name)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    DLOG("未找到队列%s 的管理句柄", queue_name.c_str());
                    return;
                }
                qcp = it->second;
            }
            qcp->remove(ctag);
        }

        Consumer::ptr choose(const std::string &queue_name)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    DLOG("未找到队列%s 的管理句柄", queue_name.c_str());
                    return Consumer::ptr();
                }
                qcp = it->second;
            }
            return qcp->choose();
        }

        // 按 tag 查找消费者
        Consumer::ptr find(const std::string &ctag, const std::string &queue_name)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    return Consumer::ptr();
                }
                qcp = it->second;
            }
            return qcp->find(ctag);
        }

        bool empty(const std::string &queue_name)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    DLOG("未找到队列%s 的管理句柄", queue_name.c_str());
                    return false;
                }
                qcp = it->second;
            }
            return qcp->empty();
        }

        bool exists(const std::string &ctag, const std::string &queue_name)
        {
            QueueConsumer::ptr qcp;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _qconsumers.find(queue_name);
                if (it == _qconsumers.end())
                {
                    DLOG("未找到队列%s 的管理句柄", queue_name.c_str());
                    return false;
                }
                qcp = it->second;
            }
            return qcp->exists(ctag);
        }

        void clear()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _qconsumers.clear();
        }

    private:
        std::mutex _mutex;
        std::unordered_map<std::string, QueueConsumer::ptr> _qconsumers;
    };
}

#endif

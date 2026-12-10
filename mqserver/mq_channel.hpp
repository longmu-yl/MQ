#ifndef __M_CHANNEL_H__
#define __M_CHANNEL_H__
#include "muduo/net/TcpConnection.h"
#include "muduo/proto/codec.h"
#include "muduo/proto/dispatcher.h"
#include "../mqcommon/mq_logger.hpp"
#include "../mqcommon/mq_helper.hpp"
#include "../mqcommon/mq_msg.pb.h"
#include "../mqcommon/mq_proto.pb.h"
#include "../mqcommon/mq_threadpool.hpp"
#include "mq_consumer.hpp"
#include "mq_host.hpp"
#include "mq_route.hpp"
#include <atomic>

namespace MQ
{
    using ProtobufCodecPtr = std::shared_ptr<ProtobufCodec>;
    using openChannelRequestPtr = std::shared_ptr<openChannelRequest>;
    using closeChannelRequestPtr = std::shared_ptr<closeChannelRequest>;
    using declareExchangeRequestPtr = std::shared_ptr<declareExchangeRequest>;
    using deleteExchangeRequestPtr = std::shared_ptr<deleteExchangeRequest>;
    using declareQueueRequestPtr = std::shared_ptr<declareQueueRequest>;
    using deleteQueueRequestPtr = std::shared_ptr<deleteQueueRequest>;
    using queueBindRequestPtr = std::shared_ptr<queueBindRequest>;
    using queueUnBindRequestPtr = std::shared_ptr<queueUnBindRequest>;
    using basicPublishRequestPtr = std::shared_ptr<basicPublishRequest>;
    using basicAckRequestPtr = std::shared_ptr<basicAckRequest>;
    using basicNackRequestPtr = std::shared_ptr<basicNackRequest>;
    using basicConsumeRequestPtr = std::shared_ptr<basicConsumeRequest>;
    using basicCancelRequestPtr = std::shared_ptr<basicCancelRequest>;

    constexpr const char *DLX_EXCHANGE = "dlx.exchange";
    constexpr const char *DLX_QUEUE = "dlx.queue";
    constexpr const char *DLX_BINDING_KEY = "#";

    class Channel : public std::enable_shared_from_this<Channel>
    {
    public:
        using ptr = std::shared_ptr<Channel>;
        Channel(const std::string &id,
                const VirtualHost::ptr &host,
                const ConsumerManager::ptr &cmp,
                const ProtobufCodecPtr &codec,
                const muduo::net::TcpConnectionPtr &conn,
                const threadpool::ptr &pool)
            : _cid(id),
              _conn(conn),
              _codec(codec),
              _cmp(cmp),
              _host(host),
              _pool(pool),
              _closed(false)
        {
            DLOG("new Channel: %p", this);
        }

        ~Channel()
        {
            _closed.store(true, std::memory_order_release);
            if (_consumer.get() != nullptr)
            {
                rollbackUnacked(_consumer->qname, _consumer);
                _cmp->remove(_consumer->tag, _consumer->qname);
            }
            DLOG("delete Channel : %p", this);
        }

        void markClosed()
        {
            _closed.store(true, std::memory_order_release);
        }

        // 交换机的声明与删除
        void declareExchange(const declareExchangeRequestPtr &req)
        {
            Exchange::ptr exist = _host->selectExchange(req->exchange_name());
            if (exist.get() != nullptr &&
                (exist->type != req->exchange_type() || exist->durable != req->durable()))
            {
                DLOG("声明交换机失败,%s 已存在且属性不一致(已存在 type=%d durable=%d, 请求 type=%d durable=%d)",
                     req->exchange_name().c_str(), (int)exist->type, (int)exist->durable,
                     (int)req->exchange_type(), (int)req->durable());
                return basicResponse(false, req->rid(), req->cid());
            }
            bool ret = _host->declareExchange(req->exchange_name(),
                                              req->exchange_type(), req->durable(),
                                              req->auto_delete(), req->args());
            return basicResponse(ret, req->rid(), req->cid());
        }

        void deleteExchange(const deleteExchangeRequestPtr &req)
        {
            _host->deleteExchange(req->exchange_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        // 队列的声明与删除
        void declareQueue(const declareQueueRequestPtr &req)
        {
            bool ret = _host->declareQueue(req->queue_name(), req->durable(),
                                           req->exclusive(), req->auto_delete(), req->args());

            if (ret == false)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            // 初始化消费者管理句柄
            _cmp->initQueueConsumer(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        void deleteQueue(const deleteQueueRequestPtr &req)
        {
            _cmp->destorQueueConsumer(req->queue_name());
            _host->deleteQueue(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        // 队列的绑定与解绑
        void queueBind(const queueBindRequestPtr &req)
        {
            bool ret = _host->Bind(req->exchange_name(), req->queue_name(), req->binding_key());
            return basicResponse(ret, req->rid(), req->cid());
        }

        void queueUnBind(const queueUnBindRequestPtr &req)
        {
            _host->unBind(req->exchange_name(), req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        // 消息发布
        void basicPublish(const basicPublishRequestPtr &req)
        {
            auto ep = _host->selectExchange(req->exchange_name());
            if (ep.get() == nullptr)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            MsgQueueBindingMapPtr mqbp_ptr = _host->exchangeBindings(req->exchange_name());
            if (mqbp_ptr.get() == nullptr)
            {
                DLOG("交换机 %s 尚无可路由的绑定, 消息丢弃", req->exchange_name().c_str());
                return basicResponse(true, req->rid(), req->cid());
            }
            MsgQueueBindingMap mqbp = *mqbp_ptr;
            BasicProperties *properties = nullptr;
            std::string routing_key;
            if (req->has_properties())
            {
                properties = req->mutable_properties();
                routing_key = properties->routing_key();
            }

            for (auto &binding : mqbp)
            {
                if (Router::route(ep->type, routing_key, binding.second->binding_key))
                {
                    _host->basicPublish(binding.first, properties, req->body());
                    kickConsume(binding.first);
                }
            }
            return basicResponse(true, req->rid(), req->cid());
        }

        void basicAck(const basicAckRequestPtr &req)
        {
            _host->basicAck(req->queue_name(), req->message_id());
            releaseWindow(req->queue_name(), req->consumer_tag(), req->message_id());
            kickConsume(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

        void basicNack(const basicNackRequestPtr &req)
        {
            const std::string &qname = req->queue_name();
            const std::string &msgid = req->message_id();

            MessagePtr mp = _host->peekWaitAck(qname, msgid);
            if (mp.get() == nullptr)
            {
                DLOG("NACK 失败, 未找到待确认消息 %s/%s", qname.c_str(), msgid.c_str());
                return basicResponse(false, req->rid(), req->cid());
            }

            uint32_t tried = mp->payload().properties().retry_count();
            bool retry = req->requeue() && tried < DEFAULT_MAX_RETRY;

            if (retry)
            {
                if (!_host->requeue(qname, msgid))
                {
                    DLOG("NACK 重入队失败 %s/%s", qname.c_str(), msgid.c_str());
                    return basicResponse(false, req->rid(), req->cid());
                }
                DLOG("消息重试 %s/%s, 第 %u 次", qname.c_str(), msgid.c_str(), tried + 1);
            }
            else
            {
                BasicProperties bp = mp->payload().properties();
                bp.set_routing_key(qname); 
                bool ok = _host->basicPublish(DLX_QUEUE, &bp, mp->payload().body());
                if (!ok)
                {
                    DLOG("死信投递失败, 消息保留在原队列 %s/%s", qname.c_str(), msgid.c_str());
                    return basicResponse(false, req->rid(), req->cid());
                }
                _host->basicAck(qname, msgid);
                DLOG("消息转死信 %s/%s (已重试 %u 次)", qname.c_str(), msgid.c_str(), tried);
            }

            releaseWindow(qname, req->consumer_tag(), msgid);
            kickConsume(qname);
            return basicResponse(true, req->rid(), req->cid());
        }

        // 订阅队列消息
        void basicConsume(const basicConsumeRequestPtr &req)
        {
            bool ret = _host->existsQueue(req->queue_name());
            if (ret == false)
            {
                return basicResponse(false, req->rid(), req->cid());
            }
            auto cb = std::bind(&Channel::callback, this, std::placeholders::_1,
                                std::placeholders::_2, std::placeholders::_3);
            uint32_t pf = req->prefetch_count() == 0 ? DEFAULT_PREFETCH : req->prefetch_count();
            _consumer = _cmp->create(req->consumer_tag(), req->queue_name(), req->auto_ack(), cb, pf);
            if (_consumer.get() == nullptr)
            {
                DLOG("订阅失败, 消费者标识 %s 已存在", req->consumer_tag().c_str());
                return basicResponse(false, req->rid(), req->cid());
            }
            basicResponse(true, req->rid(), req->cid());
            kickConsume(req->queue_name());
            return;
        }

        // 取消订阅
        void basicCancel(const basicCancelRequestPtr &req)
        {
            Consumer::ptr cp = _cmp->find(req->consumer_tag(), req->queue_name());
            rollbackUnacked(req->queue_name(), cp);
            _cmp->remove(req->consumer_tag(), req->queue_name());
            kickConsume(req->queue_name());
            return basicResponse(true, req->rid(), req->cid());
        }

    private:
        void callback(const std::string tag, const BasicProperties *bp, const std::string &body)
        {
            basicConsumeResponse resp;
            resp.set_cid(_cid);
            resp.set_body(body);
            resp.set_consumer_tag(tag);
            if (bp)
            {
                resp.mutable_properties()->set_id(bp->id());
                resp.mutable_properties()->set_delivery_mode(bp->delivery_mode());
                resp.mutable_properties()->set_routing_key(bp->routing_key());
                resp.mutable_properties()->set_retry_count(bp->retry_count());
            }
            _codec->send(_conn, resp);
        }

        void releaseWindow(const std::string &qname, const std::string &ctag, const std::string &msgid = "")
        {
            if (ctag.empty())
            {
                return;
            }
            Consumer::ptr cp = _cmp->find(ctag, qname);
            if (cp.get() != nullptr)
            {
                if (!msgid.empty())
                {
                    cp->untrackUnacked(msgid);
                }
                cp->onAcked();
            }
        }

        void rollbackUnacked(const std::string &qname, Consumer::ptr &cp)
        {
            if (cp.get() == nullptr)
            {
                return;
            }
            std::vector<std::string> ids = cp->takeUnacked();
            for (auto &id : ids)
            {
                if (!_host->requeue(qname, id, false))
                {
                    DLOG("回滚未确认消息失败 %s/%s", qname.c_str(), id.c_str());
                }
            }
            if (!ids.empty())
            {
                DLOG("消费者 %s 退出, 回滚 %zu 条未确认消息到队列 %s",
                     cp->tag.c_str(), ids.size(), qname.c_str());
            }
        }

        void kickConsume(const std::string &qname)
        {
            QueueConsumer::ptr qcp = _cmp->getQueueConsumer(qname);
            if (qcp.get() == nullptr || qcp->empty())
            {
                return;
            }
            uint32_t window = qcp->totalWindowLeft();
            if (window == 0)
            {
                return;
            }
            size_t depth = _host->queueDepth(qname);
            if (depth == 0)
            {
                return;
            }
            int pending = qcp->inflight();
            size_t remaining = depth > (size_t)pending ? depth - (size_t)pending : 0;
            if (remaining == 0)
            {
                return;
            }
            size_t want = remaining < (size_t)window ? remaining : (size_t)window;
            int granted = qcp->reserve((int)want);
            if (granted <= 0)
            {
                return;
            }
            std::weak_ptr<Channel> weak = weak_from_this();
            _pool->push([weak, qname, qcp, granted]()
                        {
                            Channel::ptr self = weak.lock();
                            if (!self || self->_closed.load(std::memory_order_acquire))
                            {
                                qcp->release(granted);
                                return;
                            }
                            for (int i = 0; i < granted; i++)
                            {
                                if (self->_closed.load(std::memory_order_acquire))
                                {
                                    qcp->release(granted - i);
                                    return;
                                }
                                self->consume(qname);
                            } });
        }

        void consume(const std::string qname)
        {
            QueueConsumer::ptr qcp = _cmp->getQueueConsumer(qname);
            bool need_kick = false;
            {
                struct Guard
                {
                    QueueConsumer::ptr q;
                    ~Guard()
                    {
                        if (q)
                            q->release();
                    }
                } guard{qcp};

                if (qcp.get() == nullptr)
                {
                    return;
                }

                Consumer::ptr cp = qcp->chooseAvailable();
                if (cp.get() == nullptr)
                {
                    return;
                }

                MessagePtr mp = _host->basicConsume(qname);
                if (mp.get() == nullptr)
                {
                    return;
                }

                cp->onDelivered();
                if (cp->auto_ack == false)
                {
                    cp->trackUnacked(mp->payload().properties().id());
                }
                cp->callback(cp->tag, mp->mutable_payload()->mutable_properties(), mp->payload().body());

                if (cp->auto_ack == true)
                {
                    _host->basicAck(qname, mp->payload().properties().id());
                    cp->onAcked();
                    need_kick = true;
                }
            } 
            if (need_kick)
            {
                kickConsume(qname);
            }
        }

        void basicResponse(bool ok, const std::string &rid, const std::string &cid)
        {
            basicCommonResponse resp;
            resp.set_rid(rid);
            resp.set_cid(cid);
            resp.set_ok(ok);
            _codec->send(_conn, resp);
        }

    private:
        std::string _cid;
        Consumer::ptr _consumer;
        muduo::net::TcpConnectionPtr _conn;
        ProtobufCodecPtr _codec;
        ConsumerManager::ptr _cmp;
        VirtualHost::ptr _host;
        threadpool::ptr _pool;
        std::atomic<bool> _closed;
    };

    class ChannelManager
    {
    public:
        using ptr = std::shared_ptr<ChannelManager>;
        ChannelManager() {}

        bool openChannel(const std::string &id,
                         const VirtualHost::ptr &host,
                         const ConsumerManager::ptr &cmp,
                         const ProtobufCodecPtr &codec,
                         const muduo::net::TcpConnectionPtr &conn,
                         const threadpool::ptr &pool)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channel.find(id);
            if (it != _channel.end())
            {
                DLOG("信道%s 已经存在", id.c_str());
                return false;
            }
            auto channel = std::make_shared<Channel>(id, host, cmp, codec, conn, pool);
            _channel.insert(std::make_pair(id, channel));
            return true;
        }

        void closeChannel(const std::string &id)
        {
            Channel::ptr ch;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _channel.find(id);
                if (it != _channel.end())
                {
                    ch = it->second;
                    _channel.erase(it);
                }
            }
            if (ch)
            {
                ch->markClosed();
            }
        }

        void closeAll()
        {
            std::vector<Channel::ptr> all;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                for (auto &kv : _channel)
                {
                    all.push_back(kv.second);
                }
                _channel.clear();
            }
            for (auto &ch : all)
            {
                ch->markClosed();
            }
        }

        Channel::ptr getChannel(const std::string &id)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _channel.find(id);
            if (it == _channel.end())
            {
                return Channel::ptr();
            }
            return it->second;
        }

    private:
        std::mutex _mutex;
        std::unordered_map<std::string, Channel::ptr> _channel;
    };
}

#endif

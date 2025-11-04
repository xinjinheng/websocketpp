#include <websocketpp/config/core.hpp>

#include <websocketpp/server.hpp>

#include <iostream>
#include <set>
#include <map>
#include <queue>
#include <vector>
#include <string>
#include <sstream>
#include <memory>
#include <cstdint>
#include <algorithm>
#include <chrono>

#include <websocketpp/common/thread.hpp>
#include <websocketpp/json.hpp>

typedef websocketpp::server<websocketpp::config::core> server;

using websocketpp::connection_hdl;
using websocketpp::lib::placeholders::_1;
using websocketpp::lib::placeholders::_2;
using websocketpp::lib::bind;

using websocketpp::lib::thread;
using websocketpp::lib::mutex;
using websocketpp::lib::lock_guard;
using websocketpp::lib::unique_lock;
using websocketpp::lib::condition_variable;
using websocketpp::json::value;
using websocketpp::json::array;

// 定义消息优先级
enum class message_priority {
    LOW = 0,
    MEDIUM = 1,
    HIGH = 2
};

// 定义消息类型
enum class message_type {
    NORMAL = 0,
    SUBSCRIBE = 1,
    UNSUBSCRIBE = 2,
    BROADCAST = 3,
    FILE_CHUNK = 4,
    FILE_REQUEST = 5,
    FILE_RESPONSE = 6
};

// 定义文件传输状态
struct file_transfer_state {
    std::string file_id;
    uint64_t total_size;
    uint32_t total_chunks;
    uint32_t received_chunks;
    std::vector<char> data;
    std::set<uint32_t> missing_chunks;
};

// 定义消息结构
struct message {
    std::string id;
    message_type type;
    std::string topic;
    std::string content;
    message_priority priority;
    uint64_t timestamp;
    std::string sender_id;
    
    // 文件分片相关字段
    std::string file_id;
    uint32_t chunk_index;
    uint32_t total_chunks;
    uint64_t chunk_size;
    uint64_t file_size;
    std::string file_name;
    std::vector<char> binary_data;
};

// 定义连接状态
struct connection_state {
    std::string client_id;
    std::set<std::string> subscribed_topics;
    std::map<std::string, file_transfer_state> file_transfers;
    uint64_t last_seen;
    bool is_connected;
};

/* on_open insert connection_hdl into channel
 * on_close remove connection_hdl from channel
 * on_message queue send to all channels
 */

enum action_type {
    SUBSCRIBE,
    UNSUBSCRIBE,
    MESSAGE,
    BROADCAST,
    CLIENT_DISCONNECTED,
    CLIENT_RECONNECTED,
    FILE_TRANSFER_REQUEST,
    FILE_TRANSFER_CHUNK
};

struct action {
    action(action_type t, connection_hdl h) : type(t), hdl(h) {} 
    action(action_type t, connection_hdl h, server::message_ptr m)
      : type(t), hdl(h), msg(m) {} 
    action(action_type t, connection_hdl h, const message& m)
      : type(t), hdl(h), message(m) {} 
    action(action_type t, const message& m)
      : type(t), message(m) {} 

    action_type type;
    websocketpp::connection_hdl hdl;
    server::message_ptr msg;
    message message;
};

class broadcast_server {
public:
    broadcast_server() : m_next_message_id(1), m_next_client_id(1), m_file_chunk_size(1024 * 1024) { // 1MB默认分片大小
        // Initialize Asio Transport
        m_server.init_asio();

        // Register handler callbacks
        m_server.set_open_handler(bind(&broadcast_server::on_open,this,::_1));
        m_server.set_close_handler(bind(&broadcast_server::on_close,this,::_1));
        m_server.set_message_handler(bind(&broadcast_server::on_message,this,::_1,::_2));
        
        // 启动消息处理线程
        m_message_thread = thread(bind(&broadcast_server::process_messages,&(*this)));
        
        // 启动优先级消息发送线程
        m_priority_thread = thread(bind(&broadcast_server::process_priority_messages,&(*this)));
    }

    ~broadcast_server() {
        m_server.stop_listening();
        m_server.stop();
        
        // 通知所有线程退出
        m_action_cond.notify_all();
        m_priority_cond.notify_all();
        
        if (m_message_thread.joinable()) {
            m_message_thread.join();
        }
        
        if (m_priority_thread.joinable()) {
            m_priority_thread.join();
        }
    }

    void run(uint16_t port) {
        // listen on specified port
        m_server.listen(port);

        // Start the server accept loop
        m_server.start_accept();

        // Start the ASIO io_service run loop
        try {
            m_server.run();
        } catch (const std::exception & e) {
            std::cout << e.what() << std::endl;
        }
    }

    void on_open(connection_hdl hdl) {
        {
            lock_guard<mutex> guard(m_action_lock);
            m_actions.push(action(SUBSCRIBE,hdl));
        }
        m_action_cond.notify_one();
    }

    void on_close(connection_hdl hdl) {
        {
            lock_guard<mutex> guard(m_action_lock);
            m_actions.push(action(UNSUBSCRIBE,hdl));
        }
        m_action_cond.notify_one();
    }

    void on_message(connection_hdl hdl, server::message_ptr msg) {
        // queue message up for sending by processing thread
        {
            lock_guard<mutex> guard(m_action_lock);
            m_actions.push(action(MESSAGE,hdl,msg));
        }
        m_action_cond.notify_one();
    }

    // 解析客户端消息
    message parse_message(const std::string& msg_str) {
        message msg;
        try {
            value root = value::parse(msg_str);
            
            if (root.has_field("id")) {
                msg.id = root["id"].as_string();
            } else {
                msg.id = generate_message_id();
            }
            
            if (root.has_field("type")) {
                std::string type_str = root["type"].as_string();
                if (type_str == "subscribe") {
                    msg.type = message_type::SUBSCRIBE;
                } else if (type_str == "unsubscribe") {
                    msg.type = message_type::UNSUBSCRIBE;
                } else if (type_str == "broadcast") {
                    msg.type = message_type::BROADCAST;
                } else if (type_str == "file_request") {
                    msg.type = message_type::FILE_REQUEST;
                } else if (type_str == "file_response") {
                    msg.type = message_type::FILE_RESPONSE;
                } else {
                    msg.type = message_type::NORMAL;
                }
            }
            
            if (root.has_field("topic")) {
                msg.topic = root["topic"].as_string();
            }
            
            if (root.has_field("content")) {
                msg.content = root["content"].as_string();
            }
            
            if (root.has_field("priority")) {
                std::string priority_str = root["priority"].as_string();
                if (priority_str == "high") {
                    msg.priority = message_priority::HIGH;
                } else if (priority_str == "medium") {
                    msg.priority = message_priority::MEDIUM;
                } else {
                    msg.priority = message_priority::LOW;
                }
            }
            
            if (root.has_field("timestamp")) {
                msg.timestamp = root["timestamp"].as_uint64();
            } else {
                msg.timestamp = get_current_timestamp();
            }
            
            if (root.has_field("sender_id")) {
                msg.sender_id = root["sender_id"].as_string();
            }
            
            // 文件传输相关字段
            if (root.has_field("file_id")) {
                msg.file_id = root["file_id"].as_string();
            }
            
            if (root.has_field("chunk_index")) {
                msg.chunk_index = root["chunk_index"].as_uint();
            }
            
            if (root.has_field("total_chunks")) {
                msg.total_chunks = root["total_chunks"].as_uint();
            }
            
            if (root.has_field("chunk_size")) {
                msg.chunk_size = root["chunk_size"].as_uint64();
            }
            
            if (root.has_field("file_size")) {
                msg.file_size = root["file_size"].as_uint64();
            }
            
            if (root.has_field("file_name")) {
                msg.file_name = root["file_name"].as_string();
            }
            
        } catch (const std::exception& e) {
            std::cerr << "解析消息失败: " << e.what() << std::endl;
            msg.type = message_type::NORMAL;
            msg.content = msg_str;
        }
        
        return msg;
    }
    
    // 生成消息ID
    std::string generate_message_id() {
        lock_guard<mutex> guard(m_id_lock);
        return "msg_" + std::to_string(m_next_message_id++);
    }
    
    // 生成客户端ID
    std::string generate_client_id() {
        lock_guard<mutex> guard(m_id_lock);
        return "client_" + std::to_string(m_next_client_id++);
    }
    
    // 获取当前时间戳
    uint64_t get_current_timestamp() {
        auto now = std::chrono::system_clock::now();
        return std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    }
    
    // 处理订阅请求
    void handle_subscribe(connection_hdl hdl, const message& msg) {
        lock_guard<mutex> guard(m_connection_state_lock);
        
        auto it = m_connection_states.find(hdl);
        if (it != m_connection_states.end()) {
            it->second.subscribed_topics.insert(msg.topic);
            
            // 保存订阅关系
            lock_guard<mutex> topic_guard(m_topic_lock);
            m_topic_subscribers[msg.topic].insert(hdl);
            
            std::cout << "客户端 " << it->second.client_id << " 订阅主题: " << msg.topic << std::endl;
        }
    }
    
    // 处理取消订阅请求
    void handle_unsubscribe(connection_hdl hdl, const message& msg) {
        lock_guard<mutex> guard(m_connection_state_lock);
        
        auto it = m_connection_states.find(hdl);
        if (it != m_connection_states.end()) {
            it->second.subscribed_topics.erase(msg.topic);
            
            // 更新订阅关系
            lock_guard<mutex> topic_guard(m_topic_lock);
            auto topic_it = m_topic_subscribers.find(msg.topic);
            if (topic_it != m_topic_subscribers.end()) {
                topic_it->second.erase(hdl);
                if (topic_it->second.empty()) {
                    m_topic_subscribers.erase(topic_it);
                }
            }
            
            std::cout << "客户端 " << it->second.client_id << " 取消订阅主题: " << msg.topic << std::endl;
        }
    }
    
    // 处理普通消息
    void handle_message(connection_hdl hdl, const message& msg) {
        // 如果有主题，只发送给订阅该主题的客户端
        if (!msg.topic.empty()) {
            send_message_to_topic(msg.topic, msg);
        } else {
            // 否则发送给所有客户端
            send_message_to_all(msg);
        }
    }
    
    // 处理广播消息
    void handle_broadcast(const message& msg) {
        // 发送给所有客户端
        send_message_to_all(msg);
        
        // 同步到集群其他节点
        sync_message_to_cluster(msg);
    }
    
    // 处理文件传输请求
    void handle_file_transfer_request(connection_hdl hdl, const message& msg) {
        // 这里可以实现文件传输请求的处理逻辑
        // 例如，检查文件是否存在，准备文件分片等
        std::cout << "收到文件传输请求: 文件ID=" << msg.file_id << ", 文件名=" << msg.file_name << std::endl;
        
        // 假设我们有一个文件需要发送
        // 这里只是示例，实际应用中应该从文件系统或数据库获取文件
        std::string file_content = "这是一个大文件的内容示例...";
        uint64_t file_size = file_content.size();
        uint32_t total_chunks = (file_size + m_file_chunk_size - 1) / m_file_chunk_size;
        
        // 发送文件信息
        message file_info_msg;
        file_info_msg.id = generate_message_id();
        file_info_msg.type = message_type::FILE_RESPONSE;
        file_info_msg.topic = msg.topic;
        file_info_msg.file_id = msg.file_id;
        file_info_msg.file_name = msg.file_name;
        file_info_msg.file_size = file_size;
        file_info_msg.total_chunks = total_chunks;
        file_info_msg.chunk_size = m_file_chunk_size;
        
        send_message_to_client(hdl, file_info_msg);
        
        // 发送文件分片
        for (uint32_t i = 0; i < total_chunks; ++i) {
            uint64_t start = i * m_file_chunk_size;
            uint64_t end = std::min(start + m_file_chunk_size, file_size);
            uint64_t chunk_size = end - start;
            
            message chunk_msg;
            chunk_msg.id = generate_message_id();
            chunk_msg.type = message_type::FILE_CHUNK;
            chunk_msg.topic = msg.topic;
            chunk_msg.file_id = msg.file_id;
            chunk_msg.chunk_index = i;
            chunk_msg.total_chunks = total_chunks;
            chunk_msg.chunk_size = chunk_size;
            chunk_msg.file_size = file_size;
            chunk_msg.file_name = msg.file_name;
            chunk_msg.binary_data.assign(file_content.begin() + start, file_content.begin() + end);
            
            // 根据文件传输的重要性设置优先级
            chunk_msg.priority = message_priority::MEDIUM;
            
            // 添加到优先级队列
            add_message_to_priority_queue(chunk_msg);
        }
    }
    
    // 处理文件分片
    void handle_file_chunk(connection_hdl hdl, const message& msg) {
        lock_guard<mutex> guard(m_connection_state_lock);
        
        auto it = m_connection_states.find(hdl);
        if (it != m_connection_states.end()) {
            auto& file_transfers = it->second.file_transfers;
            auto transfer_it = file_transfers.find(msg.file_id);
            
            // 如果是第一个分片，初始化文件传输状态
            if (transfer_it == file_transfers.end()) {
                file_transfer_state state;
                state.file_id = msg.file_id;
                state.total_size = msg.file_size;
                state.total_chunks = msg.total_chunks;
                state.received_chunks = 0;
                state.data.reserve(msg.file_size);
                
                // 初始化缺失的分片集合
                for (uint32_t i = 0; i < msg.total_chunks; ++i) {
                    state.missing_chunks.insert(i);
                }
                
                transfer_it = file_transfers.emplace(msg.file_id, std::move(state)).first;
            }
            
            auto& state = transfer_it->second;
            
            // 如果分片索引有效且未被接收过
            if (msg.chunk_index < state.total_chunks && state.missing_chunks.count(msg.chunk_index) > 0) {
                // 保存分片数据
                uint64_t offset = msg.chunk_index * m_file_chunk_size;
                if (offset + msg.chunk_size > state.data.size()) {
                    state.data.resize(offset + msg.chunk_size);
                }
                
                std::copy(msg.binary_data.begin(), msg.binary_data.end(), state.data.begin() + offset);
                
                // 标记分片已接收
                state.missing_chunks.erase(msg.chunk_index);
                state.received_chunks++;
                
                std::cout << "客户端 " << it->second.client_id << " 收到文件 " << msg.file_id << " 的分片 " << msg.chunk_index + 1 << "/" << state.total_chunks << std::endl;
                
                // 检查是否所有分片都已接收
                if (state.missing_chunks.empty()) {
                    std::cout << "客户端 " << it->second.client_id << " 已接收完文件 " << msg.file_id << std::endl;
                    
                    // 这里可以添加文件处理逻辑
                    // 例如，保存到文件系统或进行其他处理
                    
                    // 清理文件传输状态
                    file_transfers.erase(transfer_it);
                }
            }
        }
    }
    
    // 添加消息到优先级队列
    void add_message_to_priority_queue(const message& msg) {
        lock_guard<mutex> guard(m_priority_queue_lock);
        
        // 根据优先级将消息放入不同的队列
        switch (msg.priority) {
            case message_priority::HIGH:
                m_high_priority_queue.push(msg);
                break;
            case message_priority::MEDIUM:
                m_medium_priority_queue.push(msg);
                break;
            case message_priority::LOW:
                m_low_priority_queue.push(msg);
                break;
        }
        
        m_priority_cond.notify_one();
    }
    
    // 处理优先级消息队列
    void process_priority_messages() {
        while (true) {
            unique_lock<mutex> lock(m_priority_queue_lock);
            
            // 等待队列中有消息
            while (m_high_priority_queue.empty() && m_medium_priority_queue.empty() && m_low_priority_queue.empty()) {
                m_priority_cond.wait(lock);
            }
            
            message msg;
            
            // 优先处理高优先级消息
            if (!m_high_priority_queue.empty()) {
                msg = m_high_priority_queue.front();
                m_high_priority_queue.pop();
            } 
            // 然后处理中优先级消息
            else if (!m_medium_priority_queue.empty()) {
                msg = m_medium_priority_queue.front();
                m_medium_priority_queue.pop();
            }
            // 最后处理低优先级消息
            else {
                msg = m_low_priority_queue.front();
                m_low_priority_queue.pop();
            }
            
            lock.unlock();
            
            // 发送消息
            if (!msg.topic.empty()) {
                send_message_to_topic(msg.topic, msg);
            } else {
                send_message_to_all(msg);
            }
        }
    }
    
    // 发送消息给所有客户端
    void send_message_to_all(const message& msg) {
        lock_guard<mutex> guard(m_connection_state_lock);
        
        std::string msg_str = serialize_message(msg);
        
        for (auto& pair : m_connection_states) {
            if (pair.second.is_connected) {
                try {
                    m_server.send(pair.first, msg_str, websocketpp::frame::opcode::text);
                } catch (const std::exception& e) {
                    std::cerr << "发送消息失败: " << e.what() << std::endl;
                }
            }
        }
        
        // 持久化重要消息
        if (msg.priority == message_priority::HIGH || msg.type == message_type::BROADCAST) {
            persist_message(msg);
        }
    }
    
    // 发送消息给特定主题的客户端
    void send_message_to_topic(const std::string& topic, const message& msg) {
        lock_guard<mutex> topic_guard(m_topic_lock);
        
        auto it = m_topic_subscribers.find(topic);
        if (it != m_topic_subscribers.end()) {
            std::string msg_str = serialize_message(msg);
            
            lock_guard<mutex> conn_guard(m_connection_state_lock);
            
            for (connection_hdl hdl : it->second) {
                auto conn_it = m_connection_states.find(hdl);
                if (conn_it != m_connection_states.end() && conn_it->second.is_connected) {
                    try {
                        m_server.send(hdl, msg_str, websocketpp::frame::opcode::text);
                    } catch (const std::exception& e) {
                        std::cerr << "发送消息失败: " << e.what() << std::endl;
                    }
                }
            }
        }
        
        // 持久化重要消息
        if (msg.priority == message_priority::HIGH) {
            persist_message(msg);
        }
    }
    
    // 发送消息给特定客户端
    void send_message_to_client(connection_hdl hdl, const message& msg) {
        std::string msg_str = serialize_message(msg);
        
        try {
            m_server.send(hdl, msg_str, websocketpp::frame::opcode::text);
        } catch (const std::exception& e) {
            std::cerr << "发送消息失败: " << e.what() << std::endl;
        }
    }
    
    // 序列化消息为JSON字符串
    std::string serialize_message(const message& msg) {
        value root;
        
        root["id"] = msg.id;
        
        switch (msg.type) {
            case message_type::NORMAL:
                root["type"] = "normal";
                break;
            case message_type::SUBSCRIBE:
                root["type"] = "subscribe";
                break;
            case message_type::UNSUBSCRIBE:
                root["type"] = "unsubscribe";
                break;
            case message_type::BROADCAST:
                root["type"] = "broadcast";
                break;
            case message_type::FILE_CHUNK:
                root["type"] = "file_chunk";
                break;
            case message_type::FILE_REQUEST:
                root["type"] = "file_request";
                break;
            case message_type::FILE_RESPONSE:
                root["type"] = "file_response";
                break;
        }
        
        if (!msg.topic.empty()) {
            root["topic"] = msg.topic;
        }
        
        if (!msg.content.empty()) {
            root["content"] = msg.content;
        }
        
        switch (msg.priority) {
            case message_priority::HIGH:
                root["priority"] = "high";
                break;
            case message_priority::MEDIUM:
                root["priority"] = "medium";
                break;
            case message_priority::LOW:
                root["priority"] = "low";
                break;
        }
        
        root["timestamp"] = msg.timestamp;
        
        if (!msg.sender_id.empty()) {
            root["sender_id"] = msg.sender_id;
        }
        
        // 文件传输相关字段
        if (!msg.file_id.empty()) {
            root["file_id"] = msg.file_id;
        }
        
        if (msg.chunk_index > 0) {
            root["chunk_index"] = msg.chunk_index;
        }
        
        if (msg.total_chunks > 0) {
            root["total_chunks"] = msg.total_chunks;
        }
        
        if (msg.chunk_size > 0) {
            root["chunk_size"] = msg.chunk_size;
        }
        
        if (msg.file_size > 0) {
            root["file_size"] = msg.file_size;
        }
        
        if (!msg.file_name.empty()) {
            root["file_name"] = msg.file_name;
        }
        
        return root.dump();
    }
    
    // 持久化消息
    void persist_message(const message& msg) {
        // 这里可以实现消息持久化逻辑
        // 例如，保存到数据库或文件系统
        lock_guard<mutex> guard(m_persistent_messages_lock);
        m_persistent_messages.push_back(msg);
        
        // 限制持久化消息的数量
        if (m_persistent_messages.size() > 1000) {
            m_persistent_messages.erase(m_persistent_messages.begin());
        }
    }
    
    // 重传客户端离线期间的消息
    void resend_offline_messages(connection_hdl hdl) {
        lock_guard<mutex> conn_guard(m_connection_state_lock);
        
        auto it = m_connection_states.find(hdl);
        if (it != m_connection_states.end()) {
            uint64_t last_seen = it->second.last_seen;
            
            lock_guard<mutex> msg_guard(m_persistent_messages_lock);
            
            // 查找客户端离线期间的高优先级消息和广播消息
            for (const auto& msg : m_persistent_messages) {
                if (msg.timestamp > last_seen && 
                    (msg.priority == message_priority::HIGH || msg.type == message_type::BROADCAST)) {
                    
                    // 检查客户端是否订阅了该主题
                    if (msg.topic.empty() || it->second.subscribed_topics.count(msg.topic) > 0) {
                        try {
                            m_server.send(hdl, serialize_message(msg), websocketpp::frame::opcode::text);
                        } catch (const std::exception& e) {
                            std::cerr << "重传消息失败: " << e.what() << std::endl;
                        }
                    }
                }
            }
        }
    }
    
    // 同步消息到集群其他节点
    void sync_message_to_cluster(const message& msg) {
        // 这里可以实现集群消息同步逻辑
        // 例如，通过TCP连接发送给其他节点
        std::cout << "同步消息到集群其他节点: " << msg.id << std::endl;
    }

    void process_messages() {
        while(1) {
            unique_lock<mutex> lock(m_action_lock);

            while(m_actions.empty()) {
                m_action_cond.wait(lock);
            }

            action a = m_actions.front();
            m_actions.pop();

            lock.unlock();

            if (a.type == SUBSCRIBE) {
                lock_guard<mutex> guard(m_connection_state_lock);
                
                // 检查连接是否已存在
                if (m_connection_states.find(a.hdl) == m_connection_states.end()) {
                    connection_state state;
                    state.client_id = generate_client_id();
                    state.last_seen = get_current_timestamp();
                    state.is_connected = true;
                    
                    m_connection_states[a.hdl] = state;
                    
                    std::cout << "客户端 " << state.client_id << " 连接成功" << std::endl;
                    
                    // 重传离线期间的消息
                    resend_offline_messages(a.hdl);
                } else {
                    // 连接已存在，更新状态
                    m_connection_states[a.hdl].is_connected = true;
                    m_connection_states[a.hdl].last_seen = get_current_timestamp();
                    
                    std::cout << "客户端 " << m_connection_states[a.hdl].client_id << " 重新连接" << std::endl;
                }
            } else if (a.type == UNSUBSCRIBE) {
                lock_guard<mutex> guard(m_connection_state_lock);
                
                auto it = m_connection_states.find(a.hdl);
                if (it != m_connection_states.end()) {
                    it->second.is_connected = false;
                    it->second.last_seen = get_current_timestamp();
                    
                    std::cout << "客户端 " << it->second.client_id << " 断开连接" << std::endl;
                }
            } else if (a.type == MESSAGE) {
                // 解析消息
                message msg = parse_message(a.msg->get_payload());
                
                // 设置发送者ID
                lock_guard<mutex> guard(m_connection_state_lock);
                auto it = m_connection_states.find(a.hdl);
                if (it != m_connection_states.end()) {
                    msg.sender_id = it->second.client_id;
                }
                
                // 根据消息类型处理
                switch (msg.type) {
                    case message_type::SUBSCRIBE:
                        handle_subscribe(a.hdl, msg);
                        break;
                    case message_type::UNSUBSCRIBE:
                        handle_unsubscribe(a.hdl, msg);
                        break;
                    case message_type::BROADCAST:
                        handle_broadcast(msg);
                        break;
                    case message_type::FILE_REQUEST:
                        handle_file_transfer_request(a.hdl, msg);
                        break;
                    case message_type::FILE_CHUNK:
                        handle_file_chunk(a.hdl, msg);
                        break;
                    default:
                        handle_message(a.hdl, msg);
                        break;
                }
            } else if (a.type == BROADCAST) {
                handle_broadcast(a.message);
            } else {
                // undefined.
            }
        }
    }
private:
    typedef std::set<connection_hdl,std::owner_less<connection_hdl> > con_list;

    server m_server;
    con_list m_connections;
    std::queue<action> m_actions;

    mutex m_action_lock;
    mutex m_connection_lock;
    condition_variable m_action_cond;
    
    // 主题管理
    std::map<std::string, con_list> m_topic_subscribers;
    mutex m_topic_lock;
    
    // 连接状态管理
    std::map<connection_hdl, connection_state, std::owner_less<connection_hdl>> m_connection_states;
    mutex m_connection_state_lock;
    
    // 消息优先级队列
    std::queue<message> m_high_priority_queue;
    std::queue<message> m_medium_priority_queue;
    std::queue<message> m_low_priority_queue;
    mutex m_priority_queue_lock;
    condition_variable m_priority_cond;
    thread m_priority_thread;
    
    // 持久化消息
    std::vector<message> m_persistent_messages;
    mutex m_persistent_messages_lock;
    
    // ID生成
    uint64_t m_next_message_id;
    uint64_t m_next_client_id;
    mutex m_id_lock;
    
    // 文件传输
    uint64_t m_file_chunk_size;
    
    // 线程
    thread m_message_thread;
};

int main() {
    try {
    broadcast_server server_instance;

    // Run the asio loop with the main thread
    server_instance.run(9002);

    } catch (websocketpp::exception const & e) {
        std::cout << e.what() << std::endl;
    }
}

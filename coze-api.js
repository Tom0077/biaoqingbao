// Coze API 调用模块
// 用于处理与 Coze API 的流式通信

const CozeAPI = {
    // API 配置
    config: {
        baseUrl: 'https://api.coze.cn/v3/chat',
        botId: '7639681796065935395',
        userId: '123456789',
        autoSaveHistory: true
    },

    /**
     * 从 API 返回数据中提取 content 内容
     * @param {Object} data - API 返回的数据对象
     * @returns {string} - 提取的内容字符串
     */
    extractContent(data) {
        if (!data || typeof data !== 'object') {
            return '';
        }

        // 格式1: event:conversation.message.delta 格式
        if (data.event === 'conversation.message.delta') {
            if (data.message && data.message.content) {
                if (typeof data.message.content === 'string') {
                    return data.message.content;
                } else if (data.message.content.text) {
                    return data.message.content.text;
                } else if (data.message.content.content) {
                    return data.message.content.content;
                } else if (Array.isArray(data.message.content)) {
                    // content 可能是数组形式
                    return data.message.content.map(item => 
                        item.text || item.content || JSON.stringify(item)
                    ).join('');
                }
            }
        }

        // 格式2: 直接包含 content 字段
        if (typeof data.content === 'string') {
            return data.content;
        } else if (data.content && data.content.text) {
            return data.content.text;
        } else if (data.content && data.content.content) {
            return data.content.content;
        } else if (Array.isArray(data.content)) {
            return data.content.map(item => 
                item.text || item.content || JSON.stringify(item)
            ).join('');
        }

        // 格式3: message.content 嵌套
        if (data.message && typeof data.message.content === 'string') {
            return data.message.content;
        } else if (data.message && data.message.content && data.message.content.text) {
            return data.message.content.text;
        }

        // 格式4: OpenAI 流式格式
        if (data.choices && data.choices[0] && data.choices[0].delta) {
            const delta = data.choices[0].delta;
            if (typeof delta.content === 'string') {
                return delta.content;
            } else if (delta.content && delta.content.text) {
                return delta.content.text;
            }
        }

        // 格式5: 直接 delta 字段
        if (data.delta && typeof data.delta.content === 'string') {
            return data.delta.content;
        } else if (data.delta && data.delta.content && data.delta.content.text) {
            return data.delta.content.text;
        }

        // 格式6: text 字段
        if (typeof data.text === 'string') {
            return data.text;
        }

        // 格式7: plugin 返回格式（用户提供的示例）
        if (data.plugin_name && data.arguments) {
            return JSON.stringify(data, null, 2);
        }

        return '';
    },

    /**
     * 解析 SSE 格式的数据流
     * @param {string} chunk - 原始数据块
     * @returns {Array} - 解析后的事件数组
     */
    parseSSE(chunk) {
        const events = [];
        let currentEvent = null;
        let currentData = '';

        const lines = chunk.split('\n');
        
        for (const line of lines) {
            const trimmedLine = line.trim();
            
            if (trimmedLine === '') {
                // 空行表示事件结束
                if (currentEvent) {
                    try {
                        currentEvent.data = currentData ? JSON.parse(currentData) : {};
                        events.push(currentEvent);
                    } catch (e) {
                        // 如果不是有效 JSON，直接保存原始数据
                        currentEvent.rawData = currentData;
                        events.push(currentEvent);
                    }
                    currentEvent = null;
                    currentData = '';
                }
            } else if (trimmedLine.startsWith('event:')) {
                // 新事件开始
                if (currentEvent) {
                    // 保存上一个未完成的事件
                    try {
                        currentEvent.data = currentData ? JSON.parse(currentData) : {};
                    } catch (e) {
                        currentEvent.rawData = currentData;
                    }
                    events.push(currentEvent);
                }
                currentEvent = {
                    event: trimmedLine.slice(6).trim()
                };
                currentData = '';
            } else if (trimmedLine.startsWith('data:')) {
                // 数据行
                if (currentEvent) {
                    const dataPart = trimmedLine.slice(5).trim();
                    if (dataPart && dataPart !== '[DONE]') {
                        // 如果已有数据，说明是多行数据，用换行连接
                        currentData += (currentData ? '\n' : '') + dataPart;
                    }
                }
            } else if (currentEvent) {
                // 继续收集数据（某些情况下数据可能不带 data: 前缀）
                currentData += (currentData ? '\n' : '') + trimmedLine;
            } else {
                // 独立的 JSON 数据（插件返回格式）
                try {
                    const parsed = JSON.parse(trimmedLine);
                    events.push({
                        event: 'plugin_response',
                        data: parsed
                    });
                } catch (e) {
                    // 不是有效 JSON，忽略
                }
            }
        }

        // 处理最后一个未完成的事件
        if (currentEvent) {
            try {
                currentEvent.data = currentData ? JSON.parse(currentData) : {};
            } catch (e) {
                currentEvent.rawData = currentData;
            }
            events.push(currentEvent);
        }

        return events;
    },

    /**
     * 发送消息到 Coze API 并处理流式响应
     * @param {string} content - 用户输入的内容
     * @param {string} token - 授权令牌
     * @param {Object} callbacks - 回调函数对象
     * @param {Function} callbacks.onMessage - 收到消息片段时的回调，参数为提取的内容字符串
     * @param {Function} callbacks.onComplete - 响应完成时的回调
     * @param {Function} callbacks.onError - 发生错误时的回调
     * @param {Function} callbacks.onRawData - 收到原始数据时的回调（用于调试）
     * @param {Function} callbacks.onStatusChange - 状态变化时的回调
     */
    async sendMessage(content, token, callbacks = {}) {
        const { onMessage, onComplete, onError, onRawData, onStatusChange } = callbacks;

        const requestBody = {
            bot_id: this.config.botId,
            user_id: this.config.userId,
            stream: true,
            auto_save_history: this.config.autoSaveHistory,
            additional_messages: [
                {
                    role: 'user',
                    content: content,
                    content_type: 'text'
                }
            ]
        };

        try {
            const response = await fetch(this.config.baseUrl, {
                method: 'POST',
                headers: {
                    'Authorization': `Bearer ${token}`,
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify(requestBody)
            });

            if (!response.ok) {
                throw new Error(`HTTP error! status: ${response.status}`);
            }

            const reader = response.body.getReader();
            const decoder = new TextDecoder();
            let buffer = '';

            while (true) {
                const { done, value } = await reader.read();

                if (done) {
                    // 处理缓冲区中剩余的数据
                    if (buffer.trim()) {
                        const events = this.parseSSE(buffer);
                        this.processEvents(events, onMessage, onRawData, onStatusChange);
                    }
                    if (onComplete) {
                        onComplete();
                    }
                    break;
                }

                buffer += decoder.decode(value, { stream: true });
                
                // 找到完整的事件边界（两个连续的换行表示事件结束）
                while (buffer.includes('\n\n')) {
                    const endIndex = buffer.indexOf('\n\n');
                    const eventChunk = buffer.slice(0, endIndex);
                    buffer = buffer.slice(endIndex + 2);

                    const events = this.parseSSE(eventChunk);
                    this.processEvents(events, onMessage, onRawData, onStatusChange);
                }
            }
        } catch (error) {
            if (onError) {
                onError(error);
            } else {
                console.error('Coze API Error:', error);
            }
        }
    },

    /**
     * 处理解析后的事件
     * @param {Array} events - 事件数组
     * @param {Function} onMessage - 消息回调
     * @param {Function} onRawData - 原始数据回调
     * @param {Function} onStatusChange - 状态变化回调
     */
    processEvents(events, onMessage, onRawData, onStatusChange) {
        for (const event of events) {
            // 触发原始数据回调
            if (onRawData) {
                onRawData(event);
            }

            // 状态变化通知
            if (onStatusChange && event.event) {
                onStatusChange(event.event);
            }

            // 只处理 message.delta 事件
            if (event.event === 'conversation.message.delta') {
                const content = this.extractContent(event.data);
                if (content && onMessage) {
                    onMessage(content, event);
                }
            } else if (event.event === 'plugin_response') {
                // 插件响应也提取内容
                const content = this.extractContent(event.data);
                if (content && onMessage) {
                    onMessage(content, event);
                }
            }
        }
    },

    /**
     * 简化版：发送消息并返回完整响应文本
     * @param {string} content - 用户输入的内容
     * @param {string} token - 授权令牌
     * @returns {Promise<string>} - 完整的响应文本
     */
    async sendMessageSimple(content, token) {
        let fullResponse = '';

        return new Promise((resolve, reject) => {
            this.sendMessage(content, token, {
                onMessage: (content) => {
                    fullResponse += content;
                },
                onComplete: () => {
                    resolve(fullResponse);
                },
                onError: (error) => {
                    reject(error);
                }
            });
        });
    }
};

// 导出模块（支持多种模块格式）
if (typeof module !== 'undefined' && module.exports) {
    module.exports = CozeAPI;
}

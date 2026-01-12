const WebSocket = require("ws");
const express = require("express");
const { Client } = require("ssh2");
const cors = require('cors');

// Создаем Express приложение
const app = express();

// Настраиваем CORS для HTTP запросов
app.use(cors({
    origin: '*', // Разрешаем все источники, можно настроить более строго
    methods: ['GET', 'OPTIONS'],
    allowedHeaders: ['Accept', 'Content-Type']
}));

// Запускаем HTTP сервер
const server = app.listen(8003, () => {
    console.log('HTTP сервер запущен на порту 8003');
});

// Создаем WebSocket сервер
const wss = new WebSocket.Server({ port: 3000 });

wss.on("connection", function connection(ws) {
    console.log(`[${new Date().toISOString()}] New WebSocket connection established.`);
    const conn = new Client();
    let sshStream = null; // sshStream специфичен для этого соединения 'ws'

    ws.on("message", function incoming(message) {
        // Log ALL incoming raw messages for debugging
        const messageString = message.toString(); // Работаем со строкой
        console.log(`[${new Date().toISOString()}] Raw message received: "${messageString}"`);

        // Сначала проверяем, похоже ли сообщение на наш JSON-объект подключения
        // (начинается с {, заканчивается }, содержит "type":)
        if (messageString.startsWith('{') && messageString.endsWith('}') && messageString.includes('"type":')) {
            try {
                const data = JSON.parse(messageString);
                console.log(`[${new Date().toISOString()}] Attempted JSON parse:`, data);

                // Проверяем, это ли запрос на SSH подключение
                if (data.type === 'ssh_connect' && data.host && data.username && data.password) {
                    console.log(`[${new Date().toISOString()}] Received SSH connection request for ${data.host}`);

                    // --- Логика SSH подключения ---
                    conn.on("ready", () => {
                            console.log(`[${new Date().toISOString()}] SSH connection ready for ${data.host}`);
                            conn.shell((err, stream) => {
                                if (err) {
                                    console.error(`[${new Date().toISOString()}] Shell error for ${data.host}:`, err);
                                    ws.send("Ошибка запуска shell: " + err.message);
                                    return;
                                }
                                console.log(`[${new Date().toISOString()}] Shell created for ${data.host}`);
                                sshStream = stream; // Присваиваем поток для этого соединения

                                // От SSH к WebSocket
                                stream.on("data", (dataChunk) => {
                                    console.log(`[${new Date().toISOString()}] Data FROM SSH for ${data.host}:`, dataChunk.toString());
                                    ws.send(dataChunk.toString()); // Отправляем обратно конкретному клиенту 'ws'
                                });
                                stream.stderr.on("data", (dataChunk) => {
                                    console.error(`[${new Date().toISOString()}] STDERR FROM SSH for ${data.host}:`, dataChunk.toString());
                                    ws.send("STDERR: " + dataChunk.toString());
                                });
                                stream.on("close", () => {
                                    console.log(`[${new Date().toISOString()}] SSH stream closed for ${data.host}`);
                                    conn.end(); // Закрываем SSH соединение при закрытии потока
                                });
                            });
                        })
                        .on("error", (err) => {
                             console.error(`[${new Date().toISOString()}] SSH connection error for ${data.host}:`, err);
                            ws.send("Ошибка SSH: " + err.message);
                             // Дополнительно можно закрыть WebSocket соединение
                             ws.close();
                        })
                        .connect({
                            host: data.host,
                            port: 22, // Стандартный порт SSH
                            username: data.username,
                            password: data.password,
                            // Можно раскомментировать для поддержания соединения
                            // keepaliveInterval: 60000,
                            // keepaliveCountMax: 3
                        });
                    // --- Конец логики SSH ---

                } else {
                     console.log(`[${new Date().toISOString()}] Parsed JSON, but not SSH connect type:`, data);
                     // Здесь можно добавить обработку других типов JSON сообщений, если они понадобятся
                }

            } catch (parseError) {
                // Этот catch теперь только для реальных ошибок парсинга строк типа {...}
                console.error(`[${new Date().toISOString()}] JSON parsing error for object-like message "${messageString}":`, parseError);
                // Можно отправить сообщение об ошибке клиенту
                // ws.send("Ошибка обработки запроса: неверный формат JSON.");
            }
        } else {
            // Сообщение НЕ похоже на JSON-объект => считаем его вводом для shell
            console.log(`[${new Date().toISOString()}] Not an object, treating as shell input: "${messageString}"`);

            if (sshStream) {
                // Проверяем, что поток еще активен перед записью
                if (!sshStream.writableEnded) {
                    console.log(`[${new Date().toISOString()}] Writing to SSH stream: "${messageString}"`);
                    sshStream.write(messageString); // Пишем строку в SSH
                } else {
                    console.warn(`[${new Date().toISOString()}] Attempted to write "${messageString}" to an already closed SSH stream.`);
                }
            } else {
                 console.warn(`[${new Date().toISOString()}] Received shell input "${messageString}" but sshStream is not ready yet.`);
                 // Можно добавить сообщение в очередь или уведомить пользователя
                 // ws.send("Соединение SSH еще не установлено, попробуйте позже.");
            }
        }
    });

    ws.on("close", () => {
        console.log(`[${new Date().toISOString()}] WebSocket connection closed.`);
        if (sshStream) {
             console.log(`[${new Date().toISOString()}] Closing SSH stream due to WebSocket close.`);
             sshStream.end(); // Убеждаемся, что поток закрыт
        }
        if (conn) {
             console.log(`[${new Date().toISOString()}] Ending SSH connection due to WebSocket close.`);
            conn.end(); // Завершаем SSH соединение
        }
    });

     ws.on('error', (error) => {
        console.error(`[${new Date().toISOString()}] WebSocket error:`, error);
        // Закрываем все при ошибке WebSocket
        if (sshStream) sshStream.end();
        if (conn) conn.end();
    });
});

// Добавляем маршрут для проксирования запросов к статусу
app.get('/proxy-status', async (req, res) => {
    try {
        const targetIp = req.query.ip;
        if (!targetIp) {
            return res.status(400).json({ error: 'IP не указан' });
        }
        console.log(`[${new Date().toISOString()}] Proxy request received for IP: ${targetIp}`);

        // Используем динамический import() для node-fetch (v3+)
        const fetch = (await import('node-fetch')).default; // <--- ИСПРАВЛЕННЫЙ ИМПОРТ

        const response = await fetch(`http://${targetIp}:8003/status?action=get&mode=short&src=Koss`);
        if (!response.ok) {
             throw new Error(`Proxy target returned status: ${response.status}`);
        }
        const data = await response.json();
        console.log(`[${new Date().toISOString()}] Proxy request successful for IP: ${targetIp}`);
        res.json(data);
    } catch (error) {
        console.error(`[${new Date().toISOString()}] Proxy request failed for IP: ${req.query.ip}. Error:`, error);
        // Отправляем обратно только сообщение об ошибке, без полного стека
        res.status(500).json({ error: 'Ошибка при запросе к целевому IP: ' + error.message });
    }
});

console.log('WebSocket сервер запущен на порту 3000');
// Лог запуска HTTP сервера находится внутри app.listen

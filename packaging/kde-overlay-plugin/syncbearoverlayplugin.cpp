/*
    SPDX-FileCopyrightText: 2026 SyncBear contributors
    SPDX-License-Identifier: MIT

    Dolphin overlay icons for SyncBear.

    Dolphin calls getOverlays() on the main thread for every visible item, so
    this plugin never waits on the network there. It answers from a cache and
    pushes the question to one worker thread. When the answer arrives, it
    emits overlaysChanged() and Dolphin repaints that item.
*/

#include <KOverlayIconPlugin>

#include <QDateTime>
#include <QFile>
#include <QHash>
#include <QHostAddress>
#include <QMetaObject>
#include <QSet>
#include <QStandardPaths>
#include <QStringList>
#include <QTcpSocket>
#include <QUrl>

#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>

namespace
{
// Ask again after this long, so a change in the app shows up on its own.
constexpr qint64 kFreshMs = 4000;
// The app answers at once or not at all. Never hold a request longer.
constexpr int kSocketTimeoutMs = 400;
constexpr int kMaxCacheEntries = 20000;

/// Empty for a state with no icon: outside a pair, or not seen yet.
QString iconForState(const QString &state)
{
    static const QHash<QString, QString> icons = {
        {QStringLiteral("synced"), QStringLiteral("emblem-syncbear-synced")},
        {QStringLiteral("pending"), QStringLiteral("emblem-syncbear-pending")},
        {QStringLiteral("syncing"), QStringLiteral("emblem-syncbear-syncing")},
        {QStringLiteral("conflict"), QStringLiteral("emblem-syncbear-conflict")},
        {QStringLiteral("error"), QStringLiteral("emblem-syncbear-error")},
        {QStringLiteral("ignored"), QStringLiteral("emblem-syncbear-ignored")},
    };
    return icons.value(state);
}

QString endpointFile()
{
    return QStandardPaths::writableLocation(QStandardPaths::GenericConfigLocation) + QLatin1String("/syncbear/status-endpoint");
}

/// Asks the SyncBear status service. One short line each way.
class StatusClient
{
public:
    /// Returns the state name, or an empty string when the app does not answer.
    QString ask(const QString &path)
    {
        if (m_port == 0 && !loadEndpoint()) {
            return QString();
        }
        QString state = askOnPort(path);
        if (state.isNull()) {
            // The app may have restarted on a new port.
            if (!loadEndpoint()) {
                return QString();
            }
            state = askOnPort(path);
        }
        return state.isNull() ? QString() : state;
    }

private:
    bool loadEndpoint()
    {
        QFile file(endpointFile());
        if (!file.open(QIODevice::ReadOnly)) {
            m_port = 0;
            return false;
        }
        const QList<QByteArray> parts = file.readAll().simplified().split(' ');
        if (parts.size() < 2) {
            m_port = 0;
            return false;
        }
        bool ok = false;
        const uint port = parts.at(0).toUInt(&ok);
        if (!ok || port == 0 || port > 65535) {
            m_port = 0;
            return false;
        }
        m_port = static_cast<quint16>(port);
        m_token = parts.at(1);
        return true;
    }

    QString askOnPort(const QString &path)
    {
        QTcpSocket socket;
        socket.connectToHost(QHostAddress::LocalHost, m_port);
        if (!socket.waitForConnected(kSocketTimeoutMs)) {
            return QString();
        }
        const QByteArray line = "GET " + m_token + ' ' + path.toUtf8() + '\n';
        if (socket.write(line) != line.size() || !socket.waitForBytesWritten(kSocketTimeoutMs)) {
            return QString();
        }
        QByteArray reply;
        while (!reply.endsWith('\n') && socket.waitForReadyRead(kSocketTimeoutMs)) {
            reply += socket.readAll();
        }
        const QString text = QString::fromUtf8(reply).trimmed();
        if (text.startsWith(QLatin1String("ERR"))) {
            return QString();
        }
        return reply.isEmpty() ? QString() : text;
    }

    quint16 m_port = 0;
    QByteArray m_token;
};

/// One thread, one question at a time, results handed back to the main thread.
class Worker
{
public:
    void setNotify(std::function<void()> notify)
    {
        m_notify = std::move(notify);
    }

    void start()
    {
        m_thread = std::thread([this] {
            run();
        });
    }

    void stop()
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_stop = true;
        }
        m_cv.notify_all();
        if (m_thread.joinable()) {
            m_thread.join();
        }
    }

    void enqueue(const QString &path)
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (m_queued.contains(path)) {
                return;
            }
            m_queued.insert(path);
            m_queue.push_back(path);
        }
        m_cv.notify_one();
    }

    QHash<QString, QStringList> takeReady()
    {
        std::lock_guard<std::mutex> lock(m_readyMutex);
        QHash<QString, QStringList> out;
        out.swap(m_ready);
        return out;
    }

private:
    void run()
    {
        StatusClient client;
        for (;;) {
            QString path;
            {
                std::unique_lock<std::mutex> lock(m_mutex);
                m_cv.wait(lock, [this] {
                    return m_stop || !m_queue.empty();
                });
                if (m_stop) {
                    return;
                }
                path = m_queue.front();
                m_queue.pop_front();
            }

            QStringList icons;
            const QString icon = iconForState(client.ask(path));
            if (!icon.isEmpty()) {
                icons << icon;
            }

            {
                std::lock_guard<std::mutex> lock(m_readyMutex);
                m_ready.insert(path, icons);
            }
            {
                std::lock_guard<std::mutex> lock(m_mutex);
                m_queued.remove(path);
            }
            if (m_notify) {
                m_notify();
            }
        }
    }

    std::mutex m_mutex;
    std::mutex m_readyMutex;
    std::condition_variable m_cv;
    std::deque<QString> m_queue;
    QSet<QString> m_queued;
    QHash<QString, QStringList> m_ready;
    std::thread m_thread;
    bool m_stop = false;
    std::function<void()> m_notify;
};

} // namespace

class SyncBearOverlayPlugin : public KOverlayIconPlugin
{
    Q_OBJECT
    Q_PLUGIN_METADATA(IID "org.syncbear.overlayicon" FILE "syncbearoverlayplugin.json")

public:
    SyncBearOverlayPlugin()
        : m_worker(std::make_unique<Worker>())
    {
        m_worker->setNotify([this] {
            QMetaObject::invokeMethod(
                this,
                [this] {
                    applyReady();
                },
                Qt::QueuedConnection);
        });
        m_worker->start();
    }

    ~SyncBearOverlayPlugin() override
    {
        m_worker->stop();
    }

    QStringList getOverlays(const QUrl &url) override
    {
        if (!url.isLocalFile()) {
            return QStringList();
        }
        const QString path = url.toLocalFile();
        if (path.isEmpty() || path.contains(QLatin1Char('\n'))) {
            return QStringList();
        }

        const qint64 now = QDateTime::currentMSecsSinceEpoch();
        const auto known = m_cache.constFind(path);
        if (known != m_cache.constEnd()) {
            if (now - known->askedAt < kFreshMs) {
                return known->icons;
            }
            m_worker->enqueue(path);
            return known->icons;
        }
        m_worker->enqueue(path);
        return QStringList();
    }

private:
    struct CacheEntry {
        QStringList icons;
        qint64 askedAt = 0;
    };

    /// Runs on the main thread. Moves worker answers into the cache and tells
    /// Dolphin about the items that changed.
    void applyReady()
    {
        const QHash<QString, QStringList> ready = m_worker->takeReady();
        const qint64 now = QDateTime::currentMSecsSinceEpoch();
        for (auto it = ready.constBegin(); it != ready.constEnd(); ++it) {
            CacheEntry &entry = m_cache[it.key()];
            const bool changed = entry.icons != it.value();
            entry.icons = it.value();
            entry.askedAt = now;
            if (changed) {
                Q_EMIT overlaysChanged(QUrl::fromLocalFile(it.key()), it.value());
            }
        }
        if (m_cache.size() > kMaxCacheEntries) {
            m_cache.clear();
        }
    }

    QHash<QString, CacheEntry> m_cache;
    std::unique_ptr<Worker> m_worker;
};

#include "syncbearoverlayplugin.moc"

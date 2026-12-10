/*
    SPDX-FileCopyrightText: 2026 SyncBear contributors
    SPDX-License-Identifier: MIT

    Loads the SyncBear overlay plugin the same way Dolphin does, asks it about
    the given paths, and prints the icons it returns. Used by the tests.

    Usage: overlay-probe [--plugin=/path/to/plugin.so] <path> [path...]
*/

#include <KOverlayIconPlugin>
#include <KPluginMetaData>

#include <QGuiApplication>
#include <QIcon>
#include <QPluginLoader>
#include <QTextStream>
#include <QTimer>
#include <QUrl>

int main(int argc, char **argv)
{
    QGuiApplication app(argc, argv);
    QTextStream out(stdout);

    QString pluginFile;
    QStringList paths;
    for (int i = 1; i < argc; ++i) {
        const QString arg = QString::fromLocal8Bit(argv[i]);
        if (arg.startsWith(QLatin1String("--plugin="))) {
            pluginFile = arg.mid(int(qstrlen("--plugin=")));
        } else {
            paths << arg;
        }
    }

    out << "plugin paths:\n";
    for (const QString &dir : QCoreApplication::libraryPaths()) {
        out << "  " << dir << '\n';
    }
    out << "icon theme: " << QIcon::themeName() << "\n";
    for (const QString &dir : QIcon::themeSearchPaths()) {
        out << "  icon path " << dir << '\n';
    }

    const QList<KPluginMetaData> plugins = KPluginMetaData::findPlugins(QStringLiteral("kf6/overlayicon"));
    out << "found " << plugins.size() << " overlay plugin(s)\n";
    for (const KPluginMetaData &md : plugins) {
        out << "  " << md.pluginId() << " -> " << md.fileName() << '\n';
    }

    KPluginMetaData meta;
    if (!pluginFile.isEmpty()) {
        meta = KPluginMetaData(pluginFile);
    } else if (!plugins.isEmpty()) {
        meta = plugins.constFirst();
    }
    if (!meta.isValid()) {
        out << "no plugin to test\n";
        return 1;
    }

    QPluginLoader loader(meta.fileName());
    KOverlayIconPlugin *plugin = qobject_cast<KOverlayIconPlugin *>(loader.instance());
    if (!plugin) {
        out << "load failed: " << loader.errorString() << '\n';
        return 1;
    }

    for (const QString &path : paths) {
        out << "first  " << path << " -> " << plugin->getOverlays(QUrl::fromLocalFile(path)).join(QLatin1Char(',')) << '\n';
    }

    QTimer::singleShot(1500, &app, [&] {
        for (const QString &path : paths) {
            const QStringList icons = plugin->getOverlays(QUrl::fromLocalFile(path));
            out << "second " << path << " -> " << icons.join(QLatin1Char(','));
            for (const QString &icon : icons) {
                out << " [theme " << icon << (QIcon::fromTheme(icon).isNull() ? " MISSING]" : " ok]");
            }
            out << '\n';
        }
        app.quit();
    });
    return app.exec();
}
